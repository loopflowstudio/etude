"""Placement values selected before attempts and machines are claimed."""

from collections.abc import Callable, Collection, Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from math import ceil, inf, isinf

from etude.errors import LauncherError
from etude.launch.records import (
    Capacity,
    Hardware,
    HourlyRate,
    Limit,
    Machine,
    Offer,
    OnDemand,
    PlacementWait,
    Quote,
    QuotedMachine,
    Session,
    Supply,
    affordable_seconds,
)
from etude.launch.scheduler.costs import (
    Budget,
    Place,
    group_shares,
    rental_cost,
    shared_limits,
)
from etude.launch.scheduler.resources import (
    ResolvedAllocation,
    UsageVector,
    effective_capacity,
    resolve_allocation,
)
from etude.records import RunRecord, RunSubmission
from etude.spec import Job, Record, Resources, RunRequest


class WaitingRun(Record):
    """A placement candidate and its remaining budget on this machine."""

    run: RunRecord
    budget: Budget

    def funding_refusal(self, price: Decimal, reservation_hours: int) -> str:
        budget, max_usd = self.budget, self.run.launch.spec.max_usd
        rate = f"${price}/hour"
        dollars = (
            f"${budget.usd:f} left of max_usd"
            if max_usd is not None and budget.usd < max_usd
            else f"max_usd {budget.usd:f}"
        )
        minimum = ""
        if reservation_hours:
            hours = "one hour" if reservation_hours == 1 else f"{reservation_hours} hours"
            if isinf(budget.seconds) and budget.usd < price * reservation_hours:
                return f"{dollars} does not cover {hours} at {rate} (rental reserves whole hours)"
            minimum = f" (reservation increment: {hours})"
        return f"{dollars} does not cover the requested rental at {rate}{minimum}"


class PlannedRun(Record):
    """One placement's run and budget, before any attempt or machine is claimed."""

    run: RunRecord
    usd: Decimal
    seconds: int
    limit: Limit
    resources: Resources
    cost_weight: Decimal

    def occupied_seconds(self, startup_reserve: float) -> float:
        return self.seconds + (0 if self.run.launch.spec.max_hours is None else startup_reserve)


class Placement(Record):
    """A machine selected under its supplies' locks and the runs it takes at once.

    None machine means a new rented machine.
    """

    runs: tuple[PlannedRun, ...]
    seconds: float | None  # paid window for a new rental
    supply: str  # the pool or on-demand the machine belongs to, or would be rented from
    session: Session | None
    machine: Machine | None
    rate: HourlyRate
    capacity: Capacity
    waiting_usd: Decimal = Decimal(0)  # extension funded by waiting runs
    hardware: Hardware | None = None  # what a new rental would ask for

    def extend(
        self, target_seconds: float, waiting_usd: Decimal, reservation_hours: int
    ) -> "Placement":
        """Reserve extra rental time only as far as the waiting runs pay for it."""
        assert self.seconds is not None
        price = self.rate.usd_per_hour
        if price is None:
            return self.model_copy(update={"seconds": max(self.seconds, target_seconds)})
        base = rental_cost(price, self.seconds, reservation_hours)
        affordable = affordable_seconds(price, base + waiting_usd, reservation_hours)
        seconds = max(self.seconds, min(target_seconds, affordable))
        extra = rental_cost(price, seconds, reservation_hours) - base
        return self.model_copy(update={"seconds": seconds, "waiting_usd": extra})


def funded_group(
    candidates: Iterable[WaitingRun],
    capacity: Capacity,
    used: UsageVector,
    price: Decimal,
    now: datetime,
    *,
    supply_name: str,
    peers: Collection[Place] = (),
    startup_reserve: float = 0,
    reservation_hours: int = 0,
    window: float = inf,
    full_rate_for_timed: bool = False,
) -> tuple[PlannedRun, ...] | PlacementWait:
    """Pack in queue order, reconsidering skipped runs when a reservation is dropped."""
    type Candidate = tuple[WaitingRun, ResolvedAllocation, tuple[int, Limit] | None]
    eligible: dict[str, Candidate] = {}
    oversize: PlacementWait | None = None
    unfunded_run: WaitingRun | None = None
    work_window = window - startup_reserve

    def qualifying() -> Iterator[Candidate]:
        nonlocal oversize, unfunded_run
        for candidate in candidates:
            allocation = resolve_allocation(
                candidate.run.launch.spec.resources, capacity, supply_name=supply_name
            )
            if isinstance(allocation, PlacementWait):
                oversize = oversize or allocation
                continue
            budget = candidate.budget
            if min(budget.seconds, window) < 1:
                continue
            limit = None
            if isinf(budget.seconds):
                if budget.usd <= 0:
                    unfunded_run = unfunded_run or candidate
                    continue
            else:
                if not full_rate_for_timed and budget.seconds > work_window:
                    continue
                limit = (
                    budget.timed_limit(
                        price, reservation_hours=reservation_hours, startup_reserve=startup_reserve
                    )
                    if full_rate_for_timed
                    else (int(budget.seconds), "out_of_time")
                )
                if limit is None or limit[0] > work_window:
                    unfunded_run = unfunded_run or candidate
                    continue
            yield candidate, allocation, limit

    waiting = qualifying()

    def choices() -> Iterator[Candidate]:
        yield from tuple(eligible.values())
        for item in waiting:
            eligible[item[0].run.id] = item
            yield item

    while True:
        usage = used
        group: dict[str, WaitingRun] = {}
        weights: dict[str, Decimal] = {}
        limits: dict[str, tuple[int, Limit]] = {}
        available = choices()
        # Every share reserves a vCPU when the machine can size them. Once that
        # axis fills, defer the rest of the queue and its budget reads.
        while not usage.has_exclusive and (capacity.vcpus is None or usage.vcpus < capacity.vcpus):
            choice = next(available, None)
            if choice is None:
                break
            candidate, allocation, limit = choice
            if not usage.can_fit(allocation.resources, capacity):
                continue
            key = candidate.run.id
            usage = usage.reserve(allocation.resources)
            group[key] = candidate
            weights[key] = allocation.cost_weight
            if limit is not None:
                limits[key] = limit
        if not group:
            if used.open_count and (
                eligible
                or used.has_exclusive
                or (capacity.vcpus is not None and used.vcpus >= capacity.vcpus)
            ):
                held = ", ".join(
                    f"{held:g}/{total:g} {unit}"
                    for held, total, unit in (
                        (used.vram_gb, capacity.vram_gb, "GiB VRAM"),
                        (used.ram_gb, capacity.ram_gb, "GiB RAM"),
                        (used.vcpus, capacity.vcpus, "vCPUs"),
                    )
                    if total is not None
                )
                reserved = (
                    "the whole machine is reserved" if used.has_exclusive else f"{held} reserved"
                )
                return PlacementWait(
                    message=f"{supply_name} has insufficient free capacity ({reserved})"
                )
            break

        occupied = {key: seconds + startup_reserve for key, (seconds, _) in limits.items()}
        dollars = {key: c.budget.usd for key, c in group.items() if key not in limits}
        if dollars:
            shared = shared_limits(
                occupied,
                dollars,
                price,
                now,
                peers,
                window=window,
                reservation_hours=reservation_hours,
                weights=weights,
            )
            occupied.update(shared)
            for key, seconds in shared.items():
                limits[key] = seconds, "over_budget" if seconds + 1 <= window else "out_of_time"
        unfunded = [key for key in group if limits[key][0] == 0]
        if unfunded:
            worst = min(unfunded, key=lambda key: dollars[key] / weights[key])
        else:
            shares = group_shares(
                occupied, price, now, peers, reservation_hours=reservation_hours, weights=weights
            )
            worst = max(group, key=lambda key: shares[key] - group[key].budget.usd)
            if shares[worst] <= group[worst].budget.usd:
                return tuple(
                    PlannedRun(
                        run=candidate.run,
                        usd=shares[key],
                        seconds=limits[key][0],
                        limit=limits[key][1],
                        resources=eligible[key][1].resources,
                        cost_weight=weights[key],
                    )
                    for key, candidate in group.items()
                )
        unfunded_run = unfunded_run or group[worst]
        del eligible[worst]
    if unfunded_run is not None:
        return PlacementWait(
            message=unfunded_run.funding_refusal(price, reservation_hours), blocked=True
        )
    return oversize or PlacementWait(message="rented machine has too little time remaining")


@dataclass(frozen=True)
class RentalWave:
    placements: list[Placement]
    wait: PlacementWait | None


def rental_wave(
    ondemand: OnDemand,
    candidates: Mapping[str, WaitingRun],
    now: datetime,
    *,
    startup_reserve: float,
    offer: Callable[[int], Offer | None],
    in_use: Callable[[], int],
    longest: float,
    reservation_hours: int,
    full_rate_for_timed: bool = False,
) -> RentalWave:
    """Place the first wave, funding extensions from those still waiting."""
    pending = dict(candidates)
    placed: list[Placement] = []
    wait = None
    while pending:
        offered = offer(len(placed))
        if offered is None:
            break
        capacity = effective_capacity(ondemand.capacity, offer=offered.hardware)
        planned = funded_group(
            pending.values(),
            capacity,
            UsageVector(),
            offered.usd_per_hour or Decimal(0),
            now,
            supply_name=ondemand.name,
            startup_reserve=startup_reserve,
            reservation_hours=reservation_hours,
            window=longest,
            full_rate_for_timed=full_rate_for_timed,
        )
        if isinstance(planned, PlacementWait):
            wait = planned
            break
        placed.append(
            Placement(
                runs=planned,
                seconds=max(p.occupied_seconds(startup_reserve) for p in planned),
                supply=ondemand.name,
                session=None,
                machine=None,
                rate=offered,
                capacity=capacity,
                hardware=offered.hardware,
            )
        )
        for run in planned:
            del pending[run.run.id]
    if placed and pending:
        runs = [p for placement in placed for p in placement.runs]
        pending_load = {}
        for key, candidate in pending.items():
            allocation = resolve_allocation(
                candidate.run.launch.spec.resources, placed[-1].capacity
            )
            if isinstance(allocation, ResolvedAllocation):
                pending_load[key] = allocation.cost_weight
        requested = ceil(sum(p.cost_weight for p in runs) + sum(pending_load.values()))
        machines = max(len(placed), min(requested, ondemand.max_machines - in_use()))
        work = sum(float(p.cost_weight) * p.seconds for p in runs) + sum(
            float(weight) * pending[key].budget.seconds for key, weight in pending_load.items()
        )
        cap = sum((pending[key].budget.usd for key in pending_load), Decimal(0)) / machines
        seconds = min(longest, startup_reserve + work / machines)
        placed = [placement.extend(seconds, cap, reservation_hours) for placement in placed]
    return RentalWave(placed, wait)


def quote_placements(
    placements: Sequence[Placement],
    labels: Mapping[str, str],
    supply_for: Callable[[str], Supply],
    limit_usd: Decimal | None,
) -> Quote:
    quoted: list[QuotedMachine] = []
    for placement in placements:
        supply = supply_for(placement.supply)
        for planned in placement.runs:
            quoted.append(
                QuotedMachine(
                    run=labels[planned.run.id],
                    machine=placement.machine.name if placement.machine else None,
                    hardware=placement.hardware,
                    usd_per_hour=placement.rate.usd_per_hour,
                    unit=placement.rate.unit,
                    units_per_hour=placement.rate.units_per_hour,
                    usd_per_unit=placement.rate.usd_per_unit,
                    max_usd=None if placement.rate.usd_per_hour is None else planned.usd,
                    funded_seconds=(
                        planned.seconds
                        if planned.run.launch.spec.max_hours is None
                        and placement.rate.usd_per_hour is not None
                        else None
                    ),
                    resources=planned.resources,
                    capacity=placement.capacity,
                    spot=isinstance(supply, OnDemand) and supply.template.spot,
                    alongside=tuple(
                        labels[p.run.id] for p in placement.runs if p.run.id != planned.run.id
                    ),
                )
            )
    return Quote(
        machines=tuple(quoted),
        waiting_usd=sum((placement.waiting_usd for placement in placements), Decimal(0)),
        limit_usd=limit_usd,
    )


def quote_record(
    run: RunRequest,
    identity: str,
    now: datetime,
    *,
    pool: str | None = None,
    rent: str | None = None,
    resume_after: int = 0,
) -> RunRecord:
    return RunRecord(
        id=identity,
        experiment=run.job.experiment or "",
        job="",
        submission=RunSubmission(
            spec=run.job,
            pool=pool,
            rent=rent,
            resume_after=resume_after,
            created_at=now,
        ),
        seed=run.seed,
    )


def validate_rental_job(
    job: Job,
    ondemand: OnDemand,
    longest: float,
    startup_reserve: float,
) -> None:
    hours = job.max_hours
    if hours is not None and hours * 3600 + startup_reserve > longest:
        raise LauncherError(
            f"a job on on-demand {ondemand.name!r} may ask for at most "
            f"{(longest - startup_reserve) / 3600:g} hours: its storage's "
            f"grants last {longest / 3600:g} hours, including "
            f"{startup_reserve:g} startup seconds"
        )
    if job.max_usd is None:
        raise LauncherError(
            f"on-demand {ondemand.name!r} can spend money, so the job needs max_usd"
        )


def quote_new_rental(
    runs: Sequence[RunRequest],
    ondemand: OnDemand,
    offer: Offer,
    now: datetime,
    *,
    longest: float,
    startup_reserve: float,
    reservation_hours: int,
) -> Quote:
    """Quote an unstored on-demand through the same rental planner used by admission."""
    candidates: dict[str, WaitingRun] = {}
    for run in runs:
        validate_rental_job(run.job, ondemand, longest, startup_reserve)
        assert run.id is not None and run.job.max_usd is not None
        candidates[run.id] = WaitingRun(
            run=quote_record(run, run.id, now, rent=ondemand.name), budget=Budget.from_job(run.job)
        )
    wave = rental_wave(
        ondemand,
        candidates,
        now,
        startup_reserve=startup_reserve,
        offer=lambda additional: offer if additional < ondemand.max_machines else None,
        in_use=lambda: 0,
        longest=longest,
        reservation_hours=reservation_hours,
    )
    if not wave.placements:
        reason = wave.wait.message if wave.wait is not None else "no free machine"
        raise LauncherError(f"cannot rent a GPU: {reason}")
    return quote_placements(
        wave.placements,
        {key: key for key in candidates},
        lambda _: ondemand,
        sum((c.budget.usd for c in candidates.values()), Decimal(0)),
    )
