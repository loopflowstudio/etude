"""Size machines and resolve requests before recording a placement."""

from collections.abc import Iterable, Iterator
from dataclasses import dataclass, replace
from decimal import Decimal
from math import floor

from etude.launch.records import CPU, GPU, Capacity, Hardware, PlacementWait
from etude.push import MachineHardware
from etude.spec import Resources

_VRAM_HEADROOM = 0.05
_RAM_HEADROOM = 0.10
_EPS = 1e-6
_MIN_WEIGHT = Decimal("0.000001")


def _observed_vram(hw: MachineHardware) -> float | None:
    if hw.accelerator == "cpu":
        return 0.0
    sizes = [g.count * g.memory_gb for g in hw.gpus if g.memory_gb is not None]
    return sum(sizes) if sizes and len(sizes) == len(hw.gpus) else None


def _usable_memory(
    explicit: float | None,
    observed: float | None,
    offered: float | None,
    headroom: float,
) -> float | None:
    if explicit is not None:
        return min(explicit, observed) if observed is not None else explicit
    raw = observed if observed is not None else offered
    if raw is None:
        return None
    usable = raw * (1 - headroom)
    return round(usable, 3) or usable


def effective_capacity(
    explicit: Capacity | None,
    *,
    observed: MachineHardware | None = None,
    offer: Hardware | None = None,
) -> Capacity:
    """Use overrides, observed hardware, then a provider offer, per dimension."""
    configured = explicit or Capacity()
    actual_cpus = observed.cpus if observed is not None else None
    if isinstance(offer, GPU):
        offered_cpus = offer.min_vcpus or None
        offered_ram = offer.min_memory_gb or None
        offered_vram = offer.count * offer.vram_gb if offer.vram_gb is not None else None
    else:
        offered_cpus = offer.vcpus if isinstance(offer, CPU) else None
        offered_ram = None
        offered_vram = 0 if isinstance(offer, CPU) else None
    cpus = actual_cpus or offered_cpus
    if configured.vcpus is not None:
        cpus = min(configured.vcpus, actual_cpus or configured.vcpus)
    return Capacity(
        vram_gb=_usable_memory(
            configured.vram_gb,
            _observed_vram(observed) if observed is not None else None,
            offered_vram,
            _VRAM_HEADROOM,
        ),
        ram_gb=_usable_memory(
            configured.ram_gb,
            observed.memory_gb if observed is not None else None,
            offered_ram,
            _RAM_HEADROOM,
        ),
        vcpus=cpus,
    )


@dataclass(frozen=True)
class ResolvedAllocation:
    resources: Resources
    cost_weight: Decimal


def _fractions(vram: float, ram: float, vcpus: int, cap: Capacity) -> Iterator[Decimal]:
    for used, total in ((vram, cap.vram_gb), (ram, cap.ram_gb), (vcpus, cap.vcpus)):
        if used and total:
            yield Decimal(str(used)) / Decimal(str(total))


def resolve_allocation(
    request: Resources | None, cap: Capacity, *, supply_name: str = ""
) -> ResolvedAllocation | PlacementWait:
    """Freeze the reservation and billing weight against the capacity known now."""
    unknown = False
    if request is not None:
        for needed, usable, unit in (
            (request.vram_gb, cap.vram_gb, "GiB VRAM"),
            (request.ram_gb, cap.ram_gb, "GiB RAM"),
            (request.vcpus, cap.vcpus, "vCPUs"),
        ):
            if not needed:
                continue
            if usable is None:
                unknown = True
            elif usable == 0 or needed > usable + _EPS:
                label = supply_name or "the machine"
                return PlacementWait(
                    message=f"job requests {needed:g} {unit}, but {label} has {usable:g} usable {unit}",
                    blocked=True,
                )

    # An unknown requested dimension is safe only without neighbors. Keep that
    # reservation whole even if a later heartbeat makes the capacity known.
    if request is None or request.exclusive or unknown:
        whole = Resources(vram_gb=cap.vram_gb, ram_gb=cap.ram_gb, vcpus=cap.vcpus, exclusive=True)
        return ResolvedAllocation(resources=whole, cost_weight=Decimal(1))

    vcpus = request.vcpus
    if vcpus is None and cap.vcpus is not None:
        if request.vram_gb and cap.vram_gb:
            ratio = request.vram_gb / cap.vram_gb
        elif request.ram_gb and cap.ram_gb:
            ratio = request.ram_gb / cap.ram_gb
        else:
            ratio = 0.0
        vcpus = min(cap.vcpus, max(1, floor(cap.vcpus * ratio + _EPS)))
    reserved = Resources(
        vram_gb=request.vram_gb or None, ram_gb=request.ram_gb or None, vcpus=vcpus
    )
    weight = max(_fractions(reserved.vram_gb or 0, reserved.ram_gb or 0, vcpus or 0, cap))
    return ResolvedAllocation(
        resources=reserved,
        cost_weight=min(Decimal(1), max(_MIN_WEIGHT, weight.quantize(_MIN_WEIGHT))),
    )


@dataclass(frozen=True)
class UsageVector:
    vram_gb: float = 0
    ram_gb: float = 0
    vcpus: int = 0
    has_exclusive: bool = False
    open_count: int = 0

    @classmethod
    def from_attempts(cls, attempts: Iterable[Resources | None]) -> "UsageVector":
        used = cls()
        for resources in attempts:
            used = used.reserve(resources)
        return used

    def reserve(self, resources: Resources | None) -> "UsageVector":
        if resources is None:
            return replace(self, open_count=self.open_count + 1, has_exclusive=True)
        return UsageVector(
            vram_gb=self.vram_gb + (resources.vram_gb or 0),
            ram_gb=self.ram_gb + (resources.ram_gb or 0),
            vcpus=self.vcpus + (resources.vcpus or 0),
            has_exclusive=self.has_exclusive or resources.exclusive,
            open_count=self.open_count + 1,
        )

    def can_fit(self, resources: Resources | None, cap: Capacity) -> bool:
        if resources is None or resources.exclusive:
            return self.open_count == 0
        if self.has_exclusive:
            return False
        combined = self.reserve(resources)
        return all(
            not used or (total is not None and total > 0 and used <= total + _EPS)
            for used, total in (
                (combined.vram_gb, cap.vram_gb),
                (combined.ram_gb, cap.ram_gb),
                (combined.vcpus, cap.vcpus),
            )
        )

    def dominant_utilization(self, cap: Capacity) -> Decimal:
        if self.has_exclusive:
            return Decimal(1)
        return max(_fractions(self.vram_gb, self.ram_gb, self.vcpus, cap), default=Decimal(0))
