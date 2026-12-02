"""Vast acquisition and ownership receipts on the existing session evidence path.

A durable offer intent precedes the single create request. Lost replies reconcile
by label; a retained intent never authorizes a second paid create.

A rental's disk holds every undelivered output, and declaring it lost destroys
that disk. Hosts drop offline and return, so one unhealthy read only opens a
durable `Outage`; the rental is lost once the outage outlasts `OUTAGE_SECONDS`.
"""

from __future__ import annotations

import base64
import json
import lzma
import shlex
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from decimal import Decimal

from etude.deadline import limit_time
from etude.launch.errors import ProviderUnavailable, Refused
from etude.launch.provisioner.machines import (
    Allocation,
    Bill,
    MachineRequest,
    Safeguards,
    check_creation,
)
from etude.launch.provisioner.providers.program import Program, boot_source
from etude.launch.provisioner.providers.vast.api import (
    BidOffer,
    Create,
    Instance,
    InstanceIdentity,
    VastAPI,
    VastOffer,
)
from etude.launch.records import STOCK_IMAGE, MachineTemplate, Offer, Session
from etude.launch.storage.s3 import Bucket
from etude.spec import Record

# Fifteen minutes of a single-GPU rental costs cents; its disk can hold days of work.
OUTAGE_SECONDS = 900
_DOWN = {"exited", "offline", "error", "stopped"}


class Outage(Record):
    """Why and since when a rental has looked unhealthy; retained after it ends."""

    status: str | None  # None: the provider reported no such instance
    first_seen: datetime


class VastMachines:
    safeguards = Safeguards(machine_timer=True)
    owned = False

    def __init__(
        self,
        template: MachineTemplate,
        api: VastAPI,
        bucket: Bucket,
        prefix: str,
        now: Callable[[], datetime] = lambda: datetime.now(UTC),
    ) -> None:
        self._template, self._api, self._bucket, self._prefix = template, api, bucket, prefix
        self._now = now
        self._offers: tuple[VastOffer, ...] | None = None
        self._program = Program(bucket, prefix)

    def offer(self) -> Offer:
        self._offers = self._api.offers(self._template)
        selected = self._offers[0] if self._offers else None
        return Offer(
            hardware=None if selected is None else selected.hardware,
            usd_per_hour=Decimal(0) if selected is None else selected.price,
            available=selected is not None,
        )

    def _key(self, session: str, name: str) -> str:
        return f"{self._prefix}/sessions/{session}/{name}.json"

    def _stored_instance(self, session: str) -> InstanceIdentity | None:
        raw = self._bucket.get(self._key(session, "receipt"))
        if raw is None:
            return None
        data = json.loads(raw)
        if data.keys() == InstanceIdentity.model_fields.keys():
            return InstanceIdentity.model_validate(data)
        return Instance.model_validate(data)

    def _keep(self, session: str, instance: InstanceIdentity) -> None:
        if instance.label != f"etude-{session}":
            raise ProviderUnavailable("Vast instance label does not match this session")
        self._bucket.put(self._key(session, "receipt"), instance.model_dump_json().encode())

    def create(self, request: MachineRequest) -> Allocation:
        if request.deadline is None or request.bootstrap is None:
            raise Refused("Vast rentals need a deadline and a storage bootstrap link")
        if self._bucket.get(self._key(request.session, "offer")) is not None:
            existing = self.allocation(request.session)
            if existing is not None:
                return existing
            raise ProviderUnavailable("Vast create already attempted; awaiting reconciliation")
        offers = self._offers
        self._offers = None  # the next acquisition needs current capacity
        if offers is None:
            offers = self._api.offers(self._template)
        if not offers:
            raise Refused("no compatible Vast offer with free upload and download")
        # Equivalent offers can have different contract expiry dates. Select one
        # covering this window without exceeding the price admitted by the scheduler.
        offer = next(
            (
                candidate
                for candidate in offers
                if candidate.price <= offers[0].price
                and (
                    candidate.end_date is None or candidate.end_date >= request.deadline.timestamp()
                )
            ),
            None,
        )
        if offer is None:
            raise Refused("no quoted Vast offer covers the requested rental deadline")
        image = self._template.image or STOCK_IMAGE
        env = self._program.prepare(request, image)
        # Vast limits the combined environment. Session-token URLs repeat most of
        # their bytes; pack the environment together, keeping the guardian offline.
        packed = base64.b64encode(lzma.compress(json.dumps(env).encode())).decode()
        boot = (
            "import base64,json,lzma,os\n"
            "os.environ.update(json.loads(lzma.decompress(base64.b64decode("
            "os.environ.pop('ETUDE_BOOT')))))\n"
            + boot_source("etude.launch.provisioner.providers.vast.instance")
        )
        creation_deadline = min(request.deadline, request.startup_deadline or request.deadline)
        now = datetime.now(UTC)
        if now >= creation_deadline:
            raise Refused("startup or rental deadline expired; no Vast instance created")
        cost = offer.price * Decimal(str((request.deadline - now).total_seconds())) / 3600
        if cost > request.cap_usd:
            raise Refused("Vast offer exceeds the reserved rental budget")
        # Receipt of intent is not a receipt of creation. Never retry the PUT,
        # even if its connection or the subsequent storage write is lost.
        self._bucket.put(
            self._key(request.session, "offer"), offer.model_dump_json().encode(), once=True
        )
        check_creation()
        with limit_time((creation_deadline - datetime.now(UTC)).total_seconds()):
            id = self._api.create(
                offer,
                Create(
                    image=image.resolved,
                    price=float(offer.min_bid) if isinstance(offer, BidOffer) else None,
                    disk=self._template.disk_gb or 40,
                    label=f"etude-{request.session}",
                    env={"ETUDE_BOOT": packed},
                    onstart="exec python3.12 -c " + shlex.quote(boot),
                ),
            )
            instance = self._api.instance(id)
        if instance is None:
            raise ProviderUnavailable("Vast accepted creation but instance is not yet visible")
        self._keep(request.session, instance)
        return self._allocation(instance)

    @staticmethod
    def _allocation(instance: Instance) -> Allocation:
        address = (
            f"ssh://root@{instance.ssh_host}:{instance.ssh_port}"
            if instance.ssh_host and instance.ssh_port
            else None
        )
        return Allocation(
            id=str(instance.id),
            address=address,
            usd_per_hour=instance.dph_total,
            created_at=instance.created_at,
            hardware=instance.hardware,
        )

    def _receipt(self, session_id: str) -> InstanceIdentity | None:
        instance = self._stored_instance(session_id)
        if instance is None:
            if self._bucket.get(self._key(session_id, "offer")) is None:
                return None
            instance = self._api.named(f"etude-{session_id}")
            if instance is None:
                # Inventory can lag creation, even beyond the local rental deadline.
                # Retain reconciliation duty until the paid outcome is known.
                raise ProviderUnavailable(
                    "Vast create already attempted; instance not yet visible; "
                    "awaiting reconciliation"
                )
            self._keep(session_id, instance)
        return instance

    def find(self, session_id: str) -> str | None:
        receipt = self._receipt(session_id)
        return None if receipt is None else str(receipt.id)

    def allocation(self, session_id: str) -> Allocation | None:
        receipt = self._receipt(session_id)
        if receipt is None:
            return None
        if isinstance(receipt, Instance):
            return self._allocation(receipt)
        instance = self._api.instance(receipt.id)
        if instance is None:
            return None
        self._keep(session_id, instance)
        return self._allocation(instance)

    def alive(self, session_id: str) -> bool:
        instance = self._stored_instance(session_id)
        if instance is None:
            return True
        try:
            current = self._api.instance(instance.id)
        except ProviderUnavailable:
            return True
        key = self._key(session_id, "outage")
        raw = self._bucket.get(key)
        if current is not None and (
            current.actual_status == "destroyed"
            or (self._template.spot and current.actual_status == "stopped")
        ):
            return False
        if current is not None and current.actual_status not in _DOWN:
            if raw is not None:
                self._bucket.delete(key)
            return True
        now = self._now()
        if raw is None:
            status = None if current is None else current.actual_status
            outage = Outage(status=status, first_seen=now)
            self._bucket.put(key, outage.model_dump_json().encode())
            return True
        first_seen = Outage.model_validate_json(raw).first_seen
        return now - first_seen < timedelta(seconds=OUTAGE_SECONDS)

    def end(self, session_id: str) -> datetime | None:
        receipt = self._receipt(session_id)
        if receipt is None:
            return None
        current = self._api.identity(receipt.id)
        if current is None:
            return datetime.now(UTC)
        if current.label != f"etude-{session_id}":
            raise ProviderUnavailable("refusing to destroy a Vast instance with a different label")
        self._api.delete_self(str(current.id))
        # DELETE success acknowledges the operation. Confirm absence before
        # declaring the rental ended and releasing its reservation.
        return datetime.now(UTC) if self._api.identity(current.id) is None else None

    def bill(self, session: Session, now: datetime) -> Bill | None:
        # Vast's daily charge totals do not establish contiguous settled
        # coverage. Keep estimates until the provider supplies that evidence;
        # even confirmed deletion cannot turn a daily date into a watermark.
        return None
