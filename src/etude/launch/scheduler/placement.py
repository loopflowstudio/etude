"""Placement values selected before attempts and machines are claimed."""

from collections.abc import Callable, Collection, Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from itertools import chain
from math import ceil, inf, isinf
from typing import Literal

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
    PlaceBudget,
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


@dataclass(frozen=True)
class _Candidate:
    waiting: WaitingRun
    allocation: ResolvedAllocation


@dataclass(frozen=True)
class _RejectedPlace:
    run: str
    reason: Literal["unfunded", "too_long"]


def _price_group(
    group: Mapping[str, _Candidate],
    price: Decimal,
    now: datetime,
    peers: Collection[Place],
    startup_reserve: float,
    reservation_hours: int,
    window: float,
    *,
    shorten_timed: bool,
) -> tuple[PlannedRun, ...] | _RejectedPlace:
    """Return the funded group or the one candidate to drop before repacking."""
    work_window = window - startup_reserve
    budgets: dict[str, PlaceBudget] = {}
    for key, candidate in group.items():
        budget = candidate.waiting.budget
        usd = budget.usd
        if isinf(budget.seconds):
            seconds = window
        else:
            cap = int(budget.seconds)
            if not shorten_timed:
                usd = Decimal("Infinity")  # A quote requires this full timed place.
            elif not isinf(window):
                # Price far enough to distinguish a time limit from a budget limit.
                cap = min(cap, int(work_window) + 1)
            seconds = cap + startup_reserve
        budgets[key] = PlaceBudget(
            seconds=seconds, usd=usd, weight=candidate.allocation.cost_weight
        )

    settled = shared_limits(budgets, price, now, peers, reservation_hours=reservation_hours)
    limits: dict[str, tuple[int, Limit]] = {}
    occupied: dict[str, float] = {}
    for key, duration in settled.items():
        requested = group[key].waiting.budget.seconds
        if isinf(requested):
            work = int(duration)
            limits[key] = work, "over_budget" if work + 1 <= window else "out_of_time"
            occupied[key] = work
        else:
            requested_work = int(requested)
            work = (
                requested_work
                if duration == requested_work + startup_reserve
                else max(0, int(duration - startup_reserve))
            )
            limits[key] = work, "over_budget" if work < requested_work else "out_of_time"
            occupied[key] = work + startup_reserve

    if unfunded := [key for key, (work, _) in limits.items() if work == 0]:
        worst = min(unfunded, key=lambda key: group[key].waiting.budget.usd / budgets[key].weight)
        return _RejectedPlace(worst, "unfunded")

    shares = group_shares(
        occupied,
        price,
        now,
        peers,
        reservation_hours=reservation_hours,
        weights={key: budget.weight for key, budget in budgets.items()},
    )
    worst = max(group, key=lambda key: shares[key] - group[key].waiting.budget.usd)
    if shares[worst] > group[worst].waiting.budget.usd:
        return _RejectedPlace(worst, "unfunded")
    for key, (work, _) in limits.items():
        if not isinf(group[key].waiting.budget.seconds) and work > work_window:
            return _RejectedPlace(key, "too_long")
    return tuple(
        PlannedRun(
            run=c.waiting.run,
            usd=shares[key],
            seconds=limits[key][0],
            limit=limits[key][1],
            resources=c.allocation.resources,
            cost_weight=c.allocation.cost_weight,
        )
        for key, c in group.items()
    )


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
    shorten_timed: bool = False,
) -> tuple[PlannedRun, ...] | PlacementWait:
    """Pack in queue order, reconsidering skipped runs when a reservation is dropped."""
    oversize: PlacementWait | None = None
    unfunded_run: WaitingRun | None = None
    work_window = window - startup_reserve

    def qualifying() -> Iterator[_Candidate]:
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
            if budget.usd <= 0:
                unfunded_run = unfunded_run or candidate
                continue
            if not shorten_timed and not isinf(budget.seconds) and budget.seconds > work_window:
                continue
            yield _Candidate(candidate, allocation)

    waiting = qualifying()
    eligible: dict[str, _Candidate] = {}
    while True:
        usage = used
        group: dict[str, _Candidate] = {}
        # Replay already sized runs before reading more budgets from the queue.
        available = chain(tuple(eligible.values()), waiting)
        while not usage.is_full(capacity) and (item := next(available, None)) is not None:
            key = item.waiting.run.id
            eligible[key] = item
            reserved = usage.try_reserve(item.allocation.resources, capacity)
            if reserved is not None:
                group[key] = item
                usage = reserved
        if not group:
            if used.occupied and (eligible or used.is_full(capacity)):
                return PlacementWait(
                    message=f"{supply_name} has insufficient free capacity ({used.describe(capacity)})"
                )
            break
        priced = _price_group(
            group,
            price,
            now,
            peers,
            startup_reserve,
            reservation_hours,
            window,
            shorten_timed=shorten_timed,
        )
        if not isinstance(priced, _RejectedPlace):
            return priced
        rejected = eligible.pop(priced.run)
        if priced.reason == "unfunded":
            unfunded_run = unfunded_run or rejected.waiting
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
    shorten_timed: bool = False,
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
            shorten_timed=shorten_timed,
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
