"""Lium acquisition, timer acknowledgement, SSH bootstrap and reconciliation.

Intent precedes one paid request. Every subsequent pass recovers that request;
only confirmed deletion releases ownership. No account credential leaves here.
"""

from __future__ import annotations

import math
import os
import shlex
import subprocess
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from uuid import UUID

from etude.deadline import limit_time, remaining
from etude.errors import sanitize
from etude.home import home
from etude.launch.errors import ProviderUnavailable, Refused
from etude.launch.provisioner.machines import (
    Allocation,
    Bill,
    JoinIssuer,
    MachineRequest,
    Safeguards,
    check_creation,
)
from etude.launch.provisioner.providers.lium.api import Create, LiumAPI, LiumOffer, Pod
from etude.launch.provisioner.providers.startup import Boot, RentalAdmitted, Startup
from etude.launch.records import STOCK_IMAGE, MachineTemplate, Offer, RentalTerms, Session
from etude.s3 import Bucket
from etude.spec import Record


class Intent(Record):
    request: MachineRequest
    offer: LiumOffer


class Receipt(Record):
    id: UUID
    pod: Pod | None = None


# A lost SSH reply can be retried, but never starts a second bootstrap. The
# claim lives on the pod, and the child owns a process group for its watchdog.
_START = """import json,os,pathlib,sys
payload=json.load(sys.stdin)
root=pathlib.Path('/run/etude')
root.mkdir(parents=True,exist_ok=True,mode=0o700)
try:
    (root/'boot-claim').open('x').close()
except FileExistsError:
    sys.exit(0)
if os.fork():
    sys.exit(0)
os.setsid()
with open(os.devnull,'r+b') as sink:
    for fd in (0,1,2): os.dup2(sink.fileno(),fd)
os.environ.update(payload['env'])
exec(payload['code'])
"""


def _start(session: str, pod: Pod, boot: Boot) -> None:
    address = pod.address
    if address is None:
        raise ProviderUnavailable("running Lium pod has no SSH address")
    # Lium publishes no host key. Remember the first key only for this pod.
    known_hosts = (home() / "sessions" / session / "known_hosts").absolute()
    try:
        known_hosts.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        known_hosts.touch(mode=0o600)
        # A fresh connection checks the session key without forwarding the agent.
        result = subprocess.run(
            [
                "ssh",
                "-a",
                "-S",
                "none",
                "-o",
                "BatchMode=yes",
                "-o",
                "StrictHostKeyChecking=accept-new",
                "-o",
                f'UserKnownHostsFile="{known_hosts}"',
                "--",
                address,
                "python3.12 -c " + shlex.quote(_START),
            ],
            input=boot.model_dump_json().encode(),
            stdout=subprocess.DEVNULL,
            stderr=subprocess.PIPE,
            timeout=remaining(),
        )
    except (OSError, subprocess.SubprocessError):
        raise ProviderUnavailable("Lium SSH bootstrap reply unconfirmed") from None
    if result.returncode:
        detail = " ".join(sanitize(result.stderr.decode(errors="replace")).split())
        raise ProviderUnavailable(
            f"Lium SSH bootstrap failed: {detail[:2048] or f'exit status {result.returncode}'}"
        )


class LiumMachines:
    _terms = RentalTerms.for_provider("lium")
    safeguards = Safeguards(lifetime=True, reservation_hours=_terms.reservation_hours)
    startup_seconds = _terms.startup_seconds
    owned = False

    def __init__(
        self,
        template: MachineTemplate,
        api: LiumAPI,
        bucket: Bucket,
        prefix: str,
        *,
        issue_join: JoinIssuer | None,
        public_key: str | None = None,
    ) -> None:
        self._template, self._api, self._bucket, self._prefix = template, api, bucket, prefix
        self._public_key = public_key
        self._startup = Startup(bucket, prefix, issue_join=issue_join)

    def offer(self) -> Offer:
        selected = self._api.offer(self._template)
        return Offer(
            hardware=None if selected is None else selected.hardware,
            usd_per_hour=Decimal(0) if selected is None else selected.price,
            available=selected is not None,
        )

    def _key(self, session: str, name: str) -> str:
        return f"{self._prefix}/sessions/{session}/{name}.json"

    def _read[T: Record](self, session: str, name: str, model: type[T]) -> T | None:
        raw = self._bucket.get(self._key(session, name))
        return None if raw is None else model.model_validate_json(raw)

    def _keep(self, session: str, pod: Pod) -> None:
        if pod.pod_name != f"etude-{session}":
            raise ProviderUnavailable("Lium pod name does not match this session")
        self._keep_receipt(session, Receipt(id=pod.id, pod=pod))

    def _keep_receipt(self, session: str, receipt: Receipt) -> None:
        self._bucket.put(self._key(session, "receipt"), receipt.model_dump_json().encode())

    def create(self, request: MachineRequest) -> Allocation:
        self._startup.join_issuer()  # refuse before acquisition, even when boot is deferred
        if request.deadline is None:
            raise Refused("Lium rentals need a deadline")
        if self._receipt(request.session) is not None:
            found = self.allocation(request.session)
            if found is None:
                raise ProviderUnavailable("Lium accepted creation; pod not yet visible")
            return found
        public_key = (
            self._public_key
            if self._public_key is not None
            else os.environ.get("LIUM_SSH_PUBLIC_KEY", "")
        ).strip()
        if not public_key.startswith(("ssh-ed25519 ", "ecdsa-sha2-")) or "\n" in public_key:
            raise Refused(
                "LIUM_SSH_PUBLIC_KEY must be one ssh-ed25519 or ecdsa-sha2 public key; "
                "ssh-rsa is not accepted"
            )
        offer = self._api.offer(self._template)  # revalidate current stock, resources and price
        if offer is None:
            raise Refused("no compatible Lium allocation")
        cutoff = request.rental_startup_deadline
        now = datetime.now(UTC)
        hours = math.ceil((request.deadline - now).total_seconds() / 3600)
        if now >= cutoff or not 1 <= hours <= 720:
            raise Refused("Lium rental or startup deadline is outside its supported window")
        if offer.price * hours > request.cap_usd:
            raise Refused("Lium whole-hour fallback exceeds the reserved rental budget")
        image = self._template.image or STOCK_IMAGE
        creation = Create(
            pod_name=f"etude-{request.session}",
            gpu_count=self._template.gpu_count,
            user_public_key=public_key,
            dockerfile_content=f'FROM {image.resolved}\nEXPOSE 22\nENTRYPOINT []\nCMD ["sleep", "infinity"]\n',
            termination_hours=hours,
            expected_price_per_gpu_hour=offer.node.price_per_gpu_hour,
        )
        intent = Intent(request=request, offer=offer)
        check_creation()
        self._bucket.put(
            self._key(request.session, "intent"), intent.model_dump_json().encode(), once=True
        )
        check_creation()
        with limit_time((cutoff - datetime.now(UTC)).total_seconds()):
            id = self._api.create(offer, creation, request.session)
            self._keep_receipt(request.session, Receipt(id=id))
            pod = self._api.pod(id)
            if pod is None:
                raise ProviderUnavailable("Lium accepted creation; pod not yet visible")
            self._keep(request.session, pod)
            return self._resume(intent, pod)

    def _resume(self, intent: Intent, pod: Pod) -> Allocation:
        request = intent.request
        assert request.deadline is not None
        if pod.executor_id != intent.offer.node.id or pod.gpu_count != intent.offer.quote.gpu_count:
            self._api.delete(pod.id)
            raise ProviderUnavailable("Lium allocated a different node or GPU count")
        cutoff = request.rental_startup_deadline
        if datetime.now(UTC) < cutoff:
            if pod.removal_scheduled_at is None or pod.removal_scheduled_at > request.deadline:
                pod = self._api.schedule(pod.id, request.deadline)
                self._keep(request.session, pod)
            if (
                pod.status == "RUNNING"
                and datetime.now(UTC) < cutoff
                and self._bucket.get(self._key(request.session, "booted")) is None
            ):
                if pod.price > intent.offer.price:
                    self._api.delete(pod.id)
                    raise ProviderUnavailable("Lium allocated above the admitted hourly price")
                try:
                    with limit_time((cutoff - datetime.now(UTC)).total_seconds()):
                        boot = self._startup.prepare(request, self._template.image or STOCK_IMAGE)
                        _start(request.session, pod, boot)
                except RentalAdmitted:
                    pass  # Web confirmed the boot even though the SSH reply was lost.
                except Refused as error:
                    raise ProviderUnavailable(str(error)) from error  # The pod already exists.
                self._bucket.put(self._key(request.session, "booted"), b"true")
        return self._allocation(intent, pod)

    @staticmethod
    def _allocation(intent: Intent, pod: Pod) -> Allocation:
        readiness = None
        if pod.status in {"PENDING", "REBOOT_PENDING"}:
            readiness = f"Lium pod {pod.status}"
            if pod.phase is not None:
                readiness += f": {pod.phase}"
        # Retain the admitted tolerance until billing supplies actual charges.
        # Lowering the rate here would also lower downstream budget reservations.
        return Allocation(
            id=str(pod.id),
            address=pod.address,
            usd_per_hour=intent.offer.price,
            created_at=pod.created_at,
            hardware=intent.offer.hardware,
            readiness=readiness,
        )

    def _receipt(self, session_id: str) -> Receipt | None:
        receipt = self._read(session_id, "receipt", Receipt)
        if receipt is not None:
            return receipt
        intent = self._read(session_id, "intent", Intent)
        if intent is None:
            return None
        id = self._api.named(f"etude-{session_id}")
        if id is None:
            assert intent.request.deadline is not None
            # The whole-hour fallback may outlive the absolute rental deadline.
            settles = intent.request.deadline + timedelta(hours=self.safeguards.reservation_hours)
            if datetime.now(UTC) >= settles:
                return None
            raise ProviderUnavailable(
                "Lium create has no pod yet; settles as nothing rented after "
                f"{settles:%Y-%m-%d %H:%M} UTC"
            )
        receipt = Receipt(id=id)
        self._keep_receipt(session_id, receipt)
        return receipt

    def find(self, session_id: str) -> str | None:
        receipt = self._receipt(session_id)
        return None if receipt is None else str(receipt.id)

    def allocation(self, session_id: str) -> Allocation | None:
        receipt = self._receipt(session_id)
        if receipt is None:
            return None
        intent = self._read(session_id, "intent", Intent)
        assert intent is not None
        pod = self._api.pod(receipt.id)
        if pod is None:
            return None if receipt.pod is None else self._allocation(intent, receipt.pod)
        self._keep(session_id, pod)
        return self._resume(intent, pod)

    def alive(self, session_id: str) -> bool:
        receipt = self._read(session_id, "receipt", Receipt)
        if receipt is None:
            return True
        try:
            status = self._api.status(receipt.id)
        except ProviderUnavailable:
            return True
        return status is not None and status not in {
            "CREATION_FAILED",
            "BROKEN",
            "STOPPED",
            "DELETING",
            "FAILED",
            "REBOOT_FAILED",
        }

    def end(self, session_id: str) -> datetime | None:
        receipt = self._receipt(session_id)
        if receipt is None:
            return None
        self._api.delete(receipt.id)
        return datetime.now(UTC) if self._api.status(receipt.id) is None else None

    def bill(self, session: Session, now: datetime) -> Bill | None:
        receipt = self._read(session.id, "receipt", Receipt)
        if receipt is None or receipt.pod is None:
            return None
        statement = self._api.statement(receipt.id)
        if statement is None or statement.billed_until is None:
            return None
        watermarks = [row.billed_until for row in statement.days]
        if (
            statement.created_at != receipt.pod.created_at
            or not receipt.pod.created_at <= statement.billed_until <= now
            or not watermarks
            or watermarks != sorted(set(watermarks))
            or watermarks[0] < receipt.pod.created_at
            or watermarks[-1] != statement.billed_until
            or sum(row.amount for row in statement.days) != statement.total
            or (statement.removed and statement.removed_at != statement.billed_until)
        ):
            raise ProviderUnavailable("Lium statement does not establish settled coverage")
        # This endpoint promises the entire ledger, including paused/free time;
        # billed_until is its explicit contiguous settlement watermark.
        self._bucket.put(self._key(session.id, "statement"), statement.model_dump_json().encode())
        # A final settled removal proves zero compute charges after removal,
        # including the gap before the server observed absence.
        through = now if statement.removed else statement.billed_until
        return Bill(usd=statement.total, through=through)
