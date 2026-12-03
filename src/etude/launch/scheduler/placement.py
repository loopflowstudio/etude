"""Placement values selected before attempts and machines are claimed."""

from collections.abc import Callable, Collection, Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from itertools import chain, islice
from math import isinf

from etude.errors import LauncherError
from etude.launch.records import (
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
from etude.records import RunRecord, RunSubmission
from etude.spec import Job, Record, RunRequest


class PlannedRun(Record):
    """One placement's run and budget, before any attempt or machine is claimed."""

    run: RunRecord
    usd: Decimal
    seconds: int
    limit: Limit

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
    candidates: Iterable[RunRecord],
    free: int,
    budgets: Mapping[str, Budget],
    price: Decimal,
    now: datetime,
    peers: Collection[Place] | None,
    *,
    startup_reserve: float,
    reservation_hours: int,
    window: float,
    full_rate: bool = False,
) -> tuple[PlannedRun, ...]:
    """Keep queue order, replacing the least funded place until every member fits.

    Peers are None for a new rental, which can size its window for the cohort.
    """
    share_dollars = peers is None and free > 1 and price > 0

    def eligible() -> Iterator[PlannedRun]:
        for run in candidates:
            budget = budgets[run.id]
            reserve = 0 if isinf(budget.seconds) else startup_reserve
            limit: tuple[int, Limit] | None = None
            if share_dollars and isinf(budget.seconds) and budget.usd > 0:
                # The duration depends on who else is placed on the new rental.
                limit = 1, "out_of_time"
            elif full_rate or isinf(budget.seconds):
                limit = budget.funded_limit(
                    price,
                    window=window,
                    reservation_hours=reservation_hours,
                    startup_reserve=reserve,
                )
            elif 1 <= int(budget.seconds) <= window - reserve:
                limit = int(budget.seconds), "out_of_time"
            if limit is not None:
                yield PlannedRun(run=run, seconds=limit[0], limit=limit[1], usd=Decimal(0))

    waiting = eligible()
    group = list(islice(waiting, free))
    while group:
        occupied = {p.run.id: p.occupied_seconds(startup_reserve) for p in group}
        limits: dict[str, int] = {}
        if share_dollars:
            dollars = {
                p.run.id: budgets[p.run.id].usd for p in group if isinf(budgets[p.run.id].seconds)
            }
            if dollars:
                limits = shared_limits(
                    {run: seconds for run, seconds in occupied.items() if run not in dollars},
                    dollars,
                    price,
                    now,
                    window=window,
                    reservation_hours=reservation_hours,
                )
                occupied.update(limits)
        unfunded = [p for p in group if limits.get(p.run.id) == 0]
        if unfunded:
            worst = min(unfunded, key=lambda p: budgets[p.run.id].usd)
        else:
            shares = group_shares(
                occupied, price, now, peers or (), reservation_hours=reservation_hours
            )
            worst = max(group, key=lambda p: shares[p.run.id] - budgets[p.run.id].usd)
            if shares[worst.run.id] <= budgets[worst.run.id].usd:
                return tuple(
                    p.model_copy(
                        update={"usd": shares[p.run.id], "seconds": limits.get(p.run.id, p.seconds)}
                    )
                    for p in group
                )
        group.remove(worst)
        group.extend(islice(waiting, 1))
    return ()


@dataclass(frozen=True)
class RentalWave:
    placements: list[Placement]
    wait: PlacementWait | None


def rental_wave(
    ondemand: OnDemand,
    pending: dict[str, RunRecord],
    budgets: Mapping[str, Budget],
    now: datetime,
    *,
    startup_reserve: float,
    offer: Callable[[int], Offer | None],
    in_use: Callable[[], int],
    longest: float,
    reservation_hours: int,
    full_rate: bool = False,
) -> RentalWave:
    """Place and remove pending runs, funding extensions from those still waiting."""
    placed: list[Placement] = []
    wait = None
    while pending:
        offered = offer(len(placed))
        if offered is None:
            break
        eligible = (r for r in pending.values() if budgets[r.id].seconds >= 1)
        first = next(eligible, None)
        if first is None:
            wait = PlacementWait("rented machine has too little time remaining")
            break
        price = offered.usd_per_hour or Decimal(0)
        planned = funded_group(
            chain((first,), eligible),
            ondemand.slots,
            budgets,
            price,
            now,
            None,
            startup_reserve=startup_reserve,
            reservation_hours=reservation_hours,
            window=longest,
            full_rate=full_rate,
        )
        if not planned:
            reason = funding_refusal(
                budgets[first.id], price, reservation_hours, max_usd=first.launch.spec.max_usd
            )
            wait = PlacementWait(reason, blocked=True)
            break
        placed.append(
            Placement(
                runs=planned,
                seconds=max(p.occupied_seconds(startup_reserve) for p in planned),
                supply=ondemand.name,
                session=None,
                machine=None,
                rate=offered,
                hardware=offered.hardware,
            )
        )
        for run in planned:
            del pending[run.run.id]
    if placed and pending:
        runs = [p for placement in placed for p in placement.runs]
        requested = (len(runs) + len(pending) + ondemand.slots - 1) // ondemand.slots
        machines = max(len(placed), min(requested, ondemand.max_machines - in_use()))
        work = sum(p.seconds for p in runs) + sum(budgets[key].seconds for key in pending)
        cap = sum((budgets[key].usd for key in pending), Decimal(0)) / machines
        seconds = min(longest, startup_reserve + work / (machines * ondemand.slots))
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
                        placement.seconds
                        if planned.run.launch.spec.max_hours is None
                        and placement.rate.usd_per_hour is not None
                        else None
                    ),
                    slots=supply.slots,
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


def funding_refusal(
    budget: Budget, price: Decimal, reservation_hours: int, *, max_usd: Decimal | None
) -> str:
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
    records: dict[str, RunRecord] = {}
    budgets: dict[str, Budget] = {}
    for run in runs:
        validate_rental_job(run.job, ondemand, longest, startup_reserve)
        assert run.id is not None and run.job.max_usd is not None
        records[run.id] = quote_record(run, run.id, now, rent=ondemand.name)
        budgets[run.id] = Budget.from_job(run.job)
    wave = rental_wave(
        ondemand,
        records,
        budgets,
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
        {key: key for key in budgets},
        lambda _: ondemand,
        sum((budget.usd for budget in budgets.values()), Decimal(0)),
    )
