"""Layer 1 RunPod machines: pricing, stock-image boot, bills and deletion.

A template naming a GPU rents a GPU pod; one naming none rents the cheapest
CPU pod with its vCPUs and memory. Both share create, receipts, bills and deletion.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from decimal import Decimal

from etude.deadline import limit_time
from etude.errors import LauncherError
from etude.launch.errors import ProviderUnavailable, Refused
from etude.launch.provisioner.machines import (
    Allocation,
    Bill,
    MachineRequest,
    Safeguards,
    check_creation,
)
from etude.launch.provisioner.providers.program import Program
from etude.launch.provisioner.providers.runpod.api import PodFact, PodIdentity, RunPodAPI
from etude.launch.records import GPU, Hardware, MachineTemplate, Offer, Provider, Session
from etude.launch.records import STOCK_IMAGE as DEFAULT_IMAGE
from etude.launch.storage.s3 import Bucket, Denied

_LEDGER_LAG = timedelta(hours=6)


class RunPodMachines:
    safeguards = Safeguards(machine_timer=True)
    startup_seconds = 900
    owned = False

    def __init__(
        self,
        provider: Provider,
        template: MachineTemplate,
        api: RunPodAPI,
        bucket: Bucket,
        prefix: str,
    ) -> None:
        self._provider, self._template, self._api = provider, template, api
        self._bucket, self._prefix = bucket, prefix
        self._program = Program(bucket, prefix, guardian="runpod.pod")

    def offer(self) -> Offer:
        template = self._template
        if template.spot:
            return Offer.unavailable("Etude rents no spot machines from RunPod")
        return self._api.quote(
            gpu=template.gpu,
            gpu_count=template.gpu_count,
            vcpus=template.vcpus or 4,
            memory_gb=template.memory_gb or 16,
            data_center=template.data_center,
        )

    def _key(self, session_id: str) -> str:
        return f"{self._prefix}/sessions/{session_id}/receipt.json"

    def _keep(self, session_id: str, pod: PodIdentity) -> None:
        self._bucket.put(self._key(session_id), pod.model_dump_json().encode())

    def _stored_pod(self, session_id: str) -> PodIdentity | None:
        raw = self._bucket.get(self._key(session_id))
        if raw is None:
            return None
        data = json.loads(raw)
        if data.keys() == PodIdentity.model_fields.keys():
            return PodIdentity.model_validate(data)
        return PodFact.model_validate(data)

    def _receipt(self, session_id: str) -> PodIdentity | None:
        pod = self._stored_pod(session_id)
        if pod is None:
            pod = self._api.named(f"etude-{session_id}")
            if pod is not None:
                self._keep(session_id, pod)
        return pod

    def create(self, request: MachineRequest) -> Allocation:
        assert request.deadline is not None
        template = self._template
        offer = self.offer()
        hardware = offer.hardware
        if not offer.available:
            raise Refused(
                offer.reason
                or f"no {template.gpu or 'CPU pod'} available in"
                f" {template.data_center or 'any data center'}"
            )
        assert hardware is not None  # RunPod prices only hardware it names
        if request.bootstrap is None:
            raise LauncherError("a rented machine needs a storage bootstrap link")
        image = template.image or DEFAULT_IMAGE
        try:
            env = self._program.prepare(request, image)
        except Denied as error:
            raise Refused(f"RunPod package preparation refused: {error}") from error
        creation_deadline = min(request.deadline, request.startup_deadline or request.deadline)
        if datetime.now(UTC) >= creation_deadline:
            raise Refused(
                "startup or rental deadline expired during preparation; no machine created"
            )
        check_creation()
        seconds = (creation_deadline - datetime.now(UTC)).total_seconds()
        with limit_time(seconds):
            pod = self._api.create(
                name=f"etude-{request.session}",
                hardware=hardware,
                image=image.resolved,
                registry=self._provider.registry if image.resolved != STOCK_IMAGE else "",
                env=env,
                entrypoint=(
                    "python3.12",
                    "-c",
                    self._program.boot_source(),
                ),
                disk_gb=template.disk_gb or _disk_gb(hardware),
                data_center=template.data_center,
            )
        self._keep(request.session, pod)
        return self._allocation(pod)

    @staticmethod
    def _allocation(pod: PodFact) -> Allocation:
        return Allocation(
            id=pod.id,
            address=pod.address,
            usd_per_hour=pod.usd_per_hour,
            created_at=pod.created_at,
            hardware=pod.hardware,
        )

    def find(self, session_id: str) -> str | None:
        pod = self._receipt(session_id)
        return None if pod is None else pod.id

    def allocation(self, session_id: str) -> Allocation | None:
        receipt = self._receipt(session_id)
        if receipt is None:
            return None
        if isinstance(receipt, PodFact):
            return self._allocation(receipt)
        pod = self._api.pod(receipt.id)
        if pod is None:
            return None
        if pod.id != receipt.id or pod.name != receipt.name:
            raise ProviderUnavailable("the pod id now names a different pod")
        self._keep(session_id, pod)
        return self._allocation(pod)

    def alive(self, session_id: str) -> bool:
        pod = self._stored_pod(session_id)
        if pod is None:
            return True
        try:
            current = self._api.pod(pod.id)
            return current is not None and current.status not in {"EXITED", "TERMINATED", "ERROR"}
        except ProviderUnavailable:
            return True

    def end(self, session_id: str) -> datetime | None:
        pod = self._receipt(session_id)
        if pod is None:
            return None
        return self._api.delete(pod)

    def bill(self, session: Session, now: datetime) -> Bill | None:
        if session.provider_id is None or session.claimed_at is None:
            return None
        rows = self._api.bills(session.provider_id, session.claimed_at, now)
        if session.ended_at is not None:
            # The worker can end hours before the pod stops accruing charges.
            last_hour_end = rows[-1].hour + timedelta(hours=1) if rows else session.ended_at
            if now >= max(session.ended_at, last_hour_end) + _LEDGER_LAG:
                return Bill(usd=sum((row.usd for row in rows), Decimal(0)), through=now)
        if not rows:
            return None
        # Image pulls can span a clock boundary before RunPod charges for the pod.
        through = rows[0].hour
        usd = Decimal(0)
        for row in rows:
            if row.hour != through:
                break  # never estimate across a missing hour as if it had been billed
            usd += row.usd
            through += timedelta(hours=1)
        return Bill(usd=usd, through=through)


def _disk_gb(hardware: Hardware) -> int:
    # RunPod caps a CPU pod's container disk at 10 GB per vCPU on its smallest flavors.
    if isinstance(hardware, GPU):
        return 40
    assert hardware.vcpus is not None
    return min(40, 10 * hardware.vcpus)


# Published import retained; the domain record owns the default and its provenance.
STOCK_IMAGE = DEFAULT_IMAGE.resolved
