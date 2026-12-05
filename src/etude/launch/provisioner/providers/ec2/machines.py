"""EC2 rental ownership by session tag. A durable intent precedes the paid request."""

from __future__ import annotations

import base64
import hashlib
from datetime import UTC, datetime, timedelta
from decimal import Decimal

from etude.errors import sanitize
from etude.launch.errors import ProviderUnavailable, Refused
from etude.launch.provisioner.machines import (
    Allocation,
    JoinIssuer,
    MachineRequest,
    Machines,
    Safeguards,
    check_creation,
)
from etude.launch.provisioner.providers.ec2.api import EC2API, EC2Offer, Instance
from etude.launch.provisioner.providers.host import (
    container_boot,
    export_environment,
    fetch_boot,
    user_data,
)
from etude.launch.provisioner.providers.startup import Boot, Startup
from etude.launch.records import GPU, STOCK_IMAGE, MachineTemplate, RentalTerms
from etude.s3 import AlreadyThere, Bucket
from etude.spec import Record
from etude.storage_timeout import StorageUnavailable

# EC2's eventual-consistency guidance allows several minutes for a new resource
# to appear in Describe responses after a successful launch.
_LISTING_LAG = timedelta(minutes=5)


class Intent(Record):
    creation_deadline: datetime
    rental_deadline: datetime
    hardware: GPU
    usd_per_hour: Decimal

    def allocation(self, instance: Instance) -> Allocation:
        return Allocation(
            id=instance.id,
            address=None,
            created_at=instance.launched,
            hardware=self.hardware,
            usd_per_hour=self.usd_per_hour,
        )


class EC2Machines(Machines):
    owned = False
    safeguards = Safeguards(machine_timer=True)
    startup_seconds = RentalTerms.for_provider("ec2").startup_seconds

    def __init__(
        self,
        template: MachineTemplate,
        api: EC2API,
        zone: str | None,
        bucket: Bucket,
        prefix: str,
        *,
        issue_join: JoinIssuer | None,
    ) -> None:
        self.template, self.api, self.zone = template, api, zone
        self.bucket, self.prefix = bucket, prefix
        self._startup = Startup(bucket, prefix, issue_join=issue_join)
        self._quote: EC2Offer | None = None

    def offer(self) -> EC2Offer:
        self._quote = self.api.offer(self.template, self.zone)
        return self._quote

    def _key(self, session: str, name: str) -> str:
        return f"{self.prefix}/sessions/{session}/{name}.json"

    def _intent(self, session: str) -> Intent | None:
        raw = self.bucket.get(self._key(session, "intent"))
        return None if raw is None else Intent.model_validate_json(raw)

    def _prepare(self, request: MachineRequest) -> tuple[Intent, dict[str, str], tuple[str, ...]]:
        if request.deadline is None:
            raise Refused("EC2 needs a deadline")
        quote = self._quote or self.offer()
        self._quote = None
        gpu = quote.hardware
        if not quote.available or not isinstance(gpu, GPU) or not gpu.flavor:
            raise Refused(quote.reason or "EC2 has no matching GPU")
        assert quote.usd_per_hour is not None
        now = datetime.now(UTC)
        seconds = (request.deadline - now).total_seconds()
        cutoff = request.rental_startup_deadline
        if (
            now >= cutoff
            or quote.usd_per_hour * Decimal(str(max(60, seconds))) / 3600 > request.cap_usd
        ):
            raise Refused("EC2 deadline or reserved budget does not cover this rental")

        image = self.template.image or STOCK_IMAGE
        prepared = self._startup.prepare(request, image)
        # Only the guardian needs the bucket for size. Keep join and signed
        # storage capabilities in the provider's host user data.
        environment = prepared.env.copy()
        staged = Boot(env={"ETUDE_GUARDIAN": environment.pop("ETUDE_GUARDIAN")}, code=prepared.code)
        boot = container_boot(image.resolved, staged, inherited=tuple(environment)).encode()
        sha = hashlib.sha256(boot).hexdigest()
        key = f"{self.prefix}/sessions/{request.session}/boot/{sha}"
        if datetime.now(UTC) >= cutoff:
            raise Refused("EC2 create window expired")
        script = user_data(
            request.deadline,
            "systemctl --no-block poweroff",
            export_environment(environment)
            + "\n"
            + fetch_boot(self.bucket.get_url(key, cutoff), sha),
        ).encode()
        if len(script) > 16 * 1024:
            raise Refused("EC2 user data exceeds 16 KiB")
        self.bucket.put(key, boot)
        fields = {
            "MinCount": "1",
            "MaxCount": "1",
            "InstanceType": gpu.flavor,
            "ImageId": self.api.image(),
            "UserData": base64.b64encode(script).decode(),
            "InstanceInitiatedShutdownBehavior": "terminate",
            "MetadataOptions.HttpTokens": "required",
            "BlockDeviceMapping.1.DeviceName": "/dev/sda1",
            "BlockDeviceMapping.1.Ebs.VolumeType": "gp3",
            "BlockDeviceMapping.1.Ebs.VolumeSize": str(gpu.disk_gb),
            "BlockDeviceMapping.1.Ebs.DeleteOnTermination": "true",
            "NetworkInterface.1.DeviceIndex": "0",
            "NetworkInterface.1.AssociatePublicIpAddress": "true",
        }
        if quote.max_price is not None:
            fields.update(
                {
                    "InstanceMarketOptions.MarketType": "spot",
                    "InstanceMarketOptions.SpotOptions.SpotInstanceType": "one-time",
                    "InstanceMarketOptions.SpotOptions.InstanceInterruptionBehavior": "terminate",
                    "InstanceMarketOptions.SpotOptions.MaxPrice": format(
                        quote.max_price.normalize(), "f"
                    ),
                }
            )
        for i, resource in enumerate(("instance", "volume"), start=1):
            tag = f"TagSpecification.{i}"
            fields.update(
                {
                    f"{tag}.ResourceType": resource,
                    f"{tag}.Tag.1.Key": "etude-session",
                    f"{tag}.Tag.1.Value": request.session,
                    f"{tag}.Tag.2.Key": "Name",
                    f"{tag}.Tag.2.Value": f"etude-{request.session}",
                }
            )
        intent = Intent(
            creation_deadline=cutoff,
            rental_deadline=request.deadline,
            hardware=gpu,
            usd_per_hour=quote.usd_per_hour,
        )
        return intent, fields, quote.zones

    def _launch(self, intent: Intent, fields: dict[str, str]) -> Allocation:
        if datetime.now(UTC) >= intent.creation_deadline:
            raise ProviderUnavailable("EC2 create window ended; awaiting inventory reconciliation")
        check_creation()
        return intent.allocation(self.api.launch(fields))

    def create(self, request: MachineRequest) -> Allocation:
        self._startup.join_issuer()
        prior = self.allocation(request.session)
        if prior is not None:
            return prior
        try:
            intent, fields, zones = self._prepare(request)
        except (OSError, ProviderUnavailable, StorageUnavailable) as error:
            # No RunInstances request can have left during boot preparation.
            raise Refused(f"EC2 preparation failed: {sanitize(str(error))}") from None
        if datetime.now(UTC) >= intent.creation_deadline:
            raise Refused("EC2 create window expired")
        check_creation()
        try:
            self.bucket.put(
                self._key(request.session, "intent"),
                intent.model_dump_json().encode(),
                once=True,
            )
        except AlreadyThere:
            raise ProviderUnavailable("EC2 launch already claimed; reconciling by tag") from None
        # A region-wide request lets EC2 pick a default subnet with capacity. Each
        # zone has its own token, so a refusal in one never fences the next.
        placements = [
            {
                **fields,
                "ClientToken": f"{request.session}-{zone}",
                "Placement.AvailabilityZone": zone,
            }
            for zone in zones
        ] or [{**fields, "ClientToken": request.session}]
        for placement in placements:
            try:
                allocation = self._launch(intent, placement)
            except Refused as error:
                refusal = error
                continue
            except OSError:
                # EC2 may have accepted the request. Replay the identical token, zone,
                # and signed user data while the original placement fence still holds.
                try:
                    allocation = self._launch(intent, placement)
                except Refused:
                    raise ProviderUnavailable("EC2 launch reply lost; reconciling by tag") from None
            return self._keep(request.session, allocation)
        if len(zones) > 1:
            raise Refused(f"{refusal} (asked {', '.join(zones)})") from None
        raise refusal

    def _keep(self, session: str, allocation: Allocation) -> Allocation:
        self.bucket.put(self._key(session, "receipt"), allocation.model_dump_json().encode())
        return allocation

    def _receipt(self, session: str) -> Allocation | None:
        raw = self.bucket.get(self._key(session, "receipt"))
        return None if raw is None else Allocation.model_validate_json(raw)

    def find(self, session_id: str) -> str | None:
        allocation = self.allocation(session_id)
        return None if allocation is None else allocation.id

    def allocation(self, session_id: str) -> Allocation | None:
        # The facts come from the launch intent, so they are readable whenever
        # the instance is found.
        receipt = self._receipt(session_id)
        if receipt is not None:
            return receipt
        intent = self._intent(session_id)
        if intent is None:
            return None
        instances = self.api.instances(session_id)
        if instances:
            return self._keep(session_id, intent.allocation(instances[0]))
        raise ProviderUnavailable("EC2 launch intent exists; awaiting tagged instance")

    def _past_listing_lag(self, session_id: str) -> bool:
        receipt = self._receipt(session_id)
        return receipt is not None and datetime.now(UTC) - receipt.created_at > _LISTING_LAG

    def alive(self, session_id: str) -> bool:
        instances = self.api.instances(session_id)
        if instances:
            return any(i.state in {"running", "pending"} for i in instances)
        return not self._past_listing_lag(session_id) or self.api.volumes_remain(session_id)

    def end(self, session_id: str) -> datetime | None:
        instances = self.api.instances(session_id)
        live = [i.id for i in instances if i.state not in {"shutting-down", "terminated"}]
        if live:
            self.api.terminate(live)
            return None
        if any(i.state == "shutting-down" for i in instances):
            return None
        if not instances and not self._past_listing_lag(session_id):
            # An unconfirmed or newly created instance may still appear.
            intent = self._intent(session_id)
            if intent is None or datetime.now(UTC) < intent.rental_deadline:
                return None
        if self.api.volumes_remain(session_id):
            return None
        return datetime.now(UTC)
