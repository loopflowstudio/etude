"""Lium nodes, allocation quotes, pods and ledger statements.

Validate provider facts here; never retain arbitrary replies, SSH options or
credentials. Quotes use the rent path's allocation, not whole-node resources.
"""

from __future__ import annotations

import ipaddress
import shlex
from datetime import UTC, datetime
from decimal import Decimal
from typing import Annotated, Literal
from uuid import UUID

from pydantic import (
    AfterValidator,
    Field,
    TypeAdapter,
    ValidationError,
    ValidationInfo,
    field_validator,
    model_validator,
)

from etude.errors import sanitize
from etude.launch.errors import ProviderUnavailable
from etude.launch.provisioner.providers.lium.http import LiumHTTP
from etude.launch.records import GPU, MachineTemplate
from etude.spec import Record


def _utc(value: datetime) -> datetime:
    # Lium's timezone-naive wire timestamps describe UTC, never launcher local time.
    return value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)


_Timestamp = Annotated[datetime, AfterValidator(_utc)]


class _Identity(Record):
    id: UUID
    pod_name: str


class _Status(Record):
    status: str


class Node(Record):
    id: UUID
    gpu_model: str
    gpu_count: int = Field(gt=0)
    available_gpu_count: int = Field(ge=0)
    available_now: bool
    min_rentable_gpu_count: int = Field(gt=0)
    price_per_gpu_hour: Decimal = Field(gt=0, allow_inf_nan=False)
    tier: Literal["secure", "spot"]
    country_code: str
    disk_free_gb: int | None = Field(default=None, ge=0)


class _Nodes(Record):
    count: int = Field(ge=0)
    nodes: tuple[Node, ...]


class Resources(Record):
    cpu_count: int = Field(gt=0)
    ram_gb: Decimal = Field(gt=0, allow_inf_nan=False)
    local_volume_gb: int | None = Field(gt=0)
    storage_gb: int | None = Field(gt=0)
    share: Decimal | None = Field(
        default=None, gt=0, le=1, allow_inf_nan=False, validate_default=True
    )

    @field_validator("share")
    @classmethod
    def _require_uncapped_share(cls, share: Decimal | None, info: ValidationInfo) -> Decimal | None:
        # Both caps must have validated before their absence can require a share.
        if share is None and all(
            name in info.data and info.data[name] is None
            for name in ("local_volume_gb", "storage_gb")
        ):
            raise ValueError("an uncapped allocation needs a share")
        return share

    @property
    def disk_gb(self) -> int | None:
        caps = (self.local_volume_gb, self.storage_gb)
        return min((cap for cap in caps if cap is not None), default=None)


class Line(Record):
    item: Literal["compute", "volume", "backup", "egress"]
    quantity: Decimal = Field(ge=0, allow_inf_nan=False)
    amount_usd: Decimal | None = Field(ge=0, allow_inf_nan=False)


class _LiumQuote(Record):
    executor_id: UUID
    gpu_count: int = Field(gt=0)
    hours: Decimal = Field(gt=0, allow_inf_nan=False)
    price_per_hour: Decimal = Field(gt=0, allow_inf_nan=False)
    total_usd: Decimal = Field(gt=0, allow_inf_nan=False)
    allocation: Resources
    lines: tuple[Line, ...]


class LiumOffer(Record):
    node: Node
    quote: _LiumQuote

    @property
    def price(self) -> Decimal:
        # Direct-node rent accepts a one-cent increase per GPU. Admit that
        # tolerance in the quote rather than quietly exceeding the ceiling.
        return self.quote.total_usd + Decimal("0.01") * self.quote.gpu_count

    @property
    def hardware(self) -> GPU:
        return GPU(
            id=self.node.gpu_model,
            count=self.quote.gpu_count,
            min_vcpus=self.quote.allocation.cpu_count,
            min_memory_gb=int(self.quote.allocation.ram_gb),
            disk_gb=self.quote.allocation.disk_gb,
        )


class Create(Record):
    pod_name: str
    gpu_count: int
    user_public_key: str
    dockerfile_content: str
    termination_hours: int = Field(ge=1, le=720)
    expected_price_per_gpu_hour: Decimal
    enable_backups: Literal[False] = False
    enable_jupyter: Literal[False] = False
    initial_port_count: Literal[1] = 1


class _Created(Record):
    pod_id: UUID


class Pod(Record):
    id: UUID
    executor_id: UUID
    pod_name: str
    status: str
    created_at: _Timestamp
    price: Decimal = Field(ge=0, allow_inf_nan=False)
    gpu_count: int = Field(gt=0)
    ssh_connect_cmd: str
    removal_scheduled_at: _Timestamp | None
    phase: str | None = None
    estimated_ready_seconds: int | None = Field(default=None, ge=0)

    @field_validator("phase")
    @classmethod
    def _sanitize_phase(cls, phase: str | None) -> str | None:
        if phase is None:
            return None
        return "".join(c for c in sanitize(phase) if c.isprintable())[:80] or None

    @model_validator(mode="after")
    def _validate_address(self) -> Pod:
        self.address  # validate before a provider-supplied command can be retained
        return self

    @property
    def address(self) -> str | None:
        if not self.ssh_connect_cmd:
            return None
        # Provider strings are data, never shell commands. Accept only the
        # documented root/IP/port shape, with either ordering of -p.
        try:
            parts = shlex.split(self.ssh_connect_cmd)
            if len(parts) != 4 or parts.pop(0) != "ssh":
                raise ValueError()
            index = parts.index("-p")
            port = int(parts[index + 1])
            del parts[index : index + 2]
            host = parts[0].removeprefix("root@")
            if parts[0] != f"root@{host}" or not 0 < port < 65536:
                raise ValueError()
            ip = ipaddress.ip_address(host)
        except (ValueError, IndexError):
            raise ProviderUnavailable("Lium returned an unsupported SSH address") from None
        return f"ssh://root@{'[' + str(ip) + ']' if ip.version == 6 else ip}:{port}"


class _Removal(Record):
    removal_scheduled_at: datetime


class Charge(Record):
    amount: Decimal = Field(ge=0, allow_inf_nan=False)
    billed_until: _Timestamp


class Statement(Record):
    pod_id: UUID
    created_at: _Timestamp | None
    removed_at: _Timestamp | None
    removed: bool
    billed_until: _Timestamp | None
    total: Decimal = Field(ge=0, allow_inf_nan=False)
    days: tuple[Charge, ...]


def _invalid_reply(message: str, error: ValidationError) -> ProviderUnavailable:
    paths = dict.fromkeys(
        ".".join(map(str, item["loc"])) or item["type"]
        for item in error.errors(include_url=False, include_context=False, include_input=False)
    )
    return ProviderUnavailable(f"{message}: {', '.join(list(paths)[:5])}")


def _read[T: Record](model: type[T], raw: bytes | None) -> T:
    message = "Lium reply is missing valid required fields"
    if raw is None:
        raise ProviderUnavailable(message)
    try:
        return model.model_validate_json(raw)
    except ValidationError as error:
        raise _invalid_reply(message, error) from None


class LiumAPI(LiumHTTP):
    def offer(self, template: MachineTemplate) -> LiumOffer | None:
        if template.gpu is None:
            raise ValueError("Lium rentals need a GPU model")
        feed = _read(_Nodes, self.ask("GET", "public/v1/nodes"))
        if feed.count != len(feed.nodes):
            raise ProviderUnavailable("Lium inventory count does not match its nodes")
        # The quote verifies this price for the requested GPU count, so the
        # first fitting quote is the cheapest.
        for node in sorted(feed.nodes, key=lambda node: (node.price_per_gpu_hour, node.id)):
            if (
                node.gpu_model != template.gpu
                or node.tier != ("spot" if template.spot else "secure")
                or not node.available_now
                or not node.min_rentable_gpu_count <= template.gpu_count <= node.available_gpu_count
                or (template.data_center and node.country_code != template.data_center)
            ):
                continue
            quote = _read(
                _LiumQuote,
                self.ask(
                    "GET",
                    f"executors/{node.id}/quote",
                    params={
                        "hours": "1",
                        "gpu_count": str(template.gpu_count),
                        "volume_gb": "0",
                        "backup_gb": "0",
                    },
                ),
            )
            if (
                quote.executor_id != node.id
                or quote.gpu_count != template.gpu_count
                or quote.hours != 1
                or quote.price_per_hour != node.price_per_gpu_hour * template.gpu_count
                or quote.total_usd != quote.price_per_hour
                or sum(line.amount_usd or Decimal(0) for line in quote.lines) != quote.total_usd
                or len(quote.lines) != 4
                or {line.item for line in quote.lines} != {"compute", "volume", "backup", "egress"}
                or any(line.quantity != 0 for line in quote.lines if line.item != "compute")
                or any(line.amount_usd is None for line in quote.lines if line.item != "egress")
            ):
                raise ProviderUnavailable(
                    "Lium quote does not establish a complete compute-only price"
                )
            allocation = quote.allocation
            disk_gb = allocation.disk_gb
            if disk_gb is None:
                assert allocation.share is not None  # validated for uncapped disk
                disk_gb = int((node.disk_free_gb or 0) * allocation.share)
            if (
                allocation.cpu_count < (template.vcpus or 4)
                or allocation.ram_gb < (template.memory_gb or 16)
                or disk_gb < (template.disk_gb or 40)
            ):
                continue
            return LiumOffer(node=node, quote=quote)
        return None

    def create(self, offer: LiumOffer, request: Create, session: str) -> UUID:
        return _read(
            _Created,
            self.ask(
                "POST",
                f"executors/{offer.node.id}/rent",
                body=request.model_dump_json(),
                idempotency_key=session,
            ),
        ).pod_id

    def pod(self, id: UUID) -> Pod | None:
        raw = self.ask("GET", f"pods/{id}", absent_ok=True)
        if raw is None:
            return None
        pod = _read(Pod, raw)
        if pod.id != id:
            raise ProviderUnavailable("Lium returned a different pod id")
        return pod

    def status(self, id: UUID) -> str | None:
        raw = self.ask("GET", f"pods/{id}", absent_ok=True)
        return None if raw is None else _read(_Status, raw).status

    def named(self, name: str) -> UUID | None:
        raw = self.ask("GET", "pods")
        message = "Lium pod inventory is unreadable"
        if raw is None:
            raise ProviderUnavailable(message)
        try:
            pods = TypeAdapter(tuple[_Identity, ...]).validate_json(raw)
        except ValidationError as error:
            raise _invalid_reply(message, error) from None
        found = [pod for pod in pods if pod.pod_name == name]
        if len(found) > 1:
            raise ProviderUnavailable("multiple Lium pods have the session name")
        return found[0].id if found else None

    def schedule(self, id: UUID, deadline: datetime) -> Pod:
        self.ask(
            "POST",
            f"pods/{id}/schedule-removal",
            body=_Removal(removal_scheduled_at=deadline).model_dump_json(),
        )
        pod = self.pod(id)
        if pod is None or pod.removal_scheduled_at is None or pod.removal_scheduled_at > deadline:
            raise ProviderUnavailable("Lium did not acknowledge the rental deadline")
        return pod

    def delete(self, id: UUID) -> None:
        self.ask("DELETE", f"pods/{id}", absent_ok=True)

    def statement(self, id: UUID) -> Statement | None:
        raw = self.ask("GET", f"pods/{id}/statement", absent_ok=True)
        if raw is None:
            return None
        statement = _read(Statement, raw)
        if statement.pod_id != id:
            raise ProviderUnavailable("Lium returned a different statement id")
        return statement
