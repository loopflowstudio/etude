"""Placement values selected before attempts and machines are claimed."""

from collections.abc import Callable, Collection, Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from itertools import chain, islice
from math import isinf
from typing import Literal

from etude.errors import LauncherError
from etude.launch.records import (
    Hardware,
    HourlyRate,
    Limit,
    Machine,
    Offer,
    OnDemand,
    Quote,
    QuotedMachine,
    Session,
    Supply,
    affordable_seconds,
)
from etude.launch.scheduler.costs import (
    Budget,
    Place,
    attempt_limit,
    group_shares,
    rental_cost,
)
from etude.records import RunRecord, RunSubmission
from etude.spec import Job, Record, RunRequest


class PlannedRun(Record):
    """One placement's run and budget, before any attempt or machine is claimed."""

    run: RunRecord
    usd: Decimal
    seconds: int
    limit: Limit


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
    peers: Collection[Place],
    *,
    startup_reserve: float,
    reservation_hours: int,
    window: float,
) -> tuple[PlannedRun, ...]:
    """Keep queue order, replacing the least funded place until every member fits."""
    limits: dict[str, tuple[int, Limit]] = {}

    def eligible() -> Iterator[RunRecord]:
        for run in candidates:
            budget = budgets[run.id]
            # With no requested duration, the run can use what it funds on its own.
            limit = (
                attempt_limit(window, budget.usd, price)
                if isinf(budget.seconds)
                else (int(budget.seconds), "out_of_time")
            )
            if limit is not None:
                limits[run.id] = limit
                yield run

    waiting = eligible()
    group = list(islice(waiting, free))
    while group:
        durations = {r.id: limits[r.id][0] for r in group}
        shares = group_shares(
            durations,
            price,
            now,
            peers,
            startup_reserve=startup_reserve,
            reservation_hours=reservation_hours,
        )
        worst = max(group, key=lambda r: shares[r.id] - budgets[r.id].usd)
        if shares[worst.id] <= budgets[worst.id].usd:
            return tuple(
                PlannedRun(run=r, seconds=durations[r.id], usd=shares[r.id], limit=limits[r.id][1])
                for r in group
            )
        group.remove(worst)
        group.extend(islice(waiting, 1))
    return ()


@dataclass(frozen=True)
class RentalWave:
    placements: list[Placement]
    failure: Literal["unfunded", "unavailable", "out of time"] | None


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
) -> RentalWave:
    """Place and remove pending runs, funding extensions from those still waiting."""
    placed: list[Placement] = []
    failure: Literal["unfunded", "unavailable", "out of time"] | None = None
    while pending:
        offered = offer(len(placed))
        if offered is None:
            failure = "unavailable"
            break
        eligible = (r for r in pending.values() if budgets[r.id].seconds >= 1)
        first = next(eligible, None)
        if first is None:
            failure = "out of time"
            break
        planned = funded_group(
            chain((first,), eligible),
            ondemand.slots,
            budgets,
            offered.usd_per_hour or Decimal(0),
            now,
            (),
            startup_reserve=startup_reserve,
            reservation_hours=reservation_hours,
            window=longest,
        )
        if not planned:
            failure = "unfunded"
            break
        placed.append(
            Placement(
                runs=planned,
                seconds=min(longest, startup_reserve + max(p.seconds for p in planned)),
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
        runs = [p.run for placement in placed for p in placement.runs]
        requested = (len(runs) + len(pending) + ondemand.slots - 1) // ondemand.slots
        machines = max(len(placed), min(requested, ondemand.max_machines - in_use()))
        work = sum(budgets[r.id].seconds for r in runs) + sum(
            budgets[key].seconds for key in pending
        )
        cap = sum((budgets[key].usd for key in pending), Decimal(0)) / machines
        seconds = min(longest, startup_reserve + work / (machines * ondemand.slots))
        placed = [placement.extend(seconds, cap, reservation_hours) for placement in placed]
    return RentalWave(placed, failure)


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
    *,
    provider_kind: str,
) -> None:
    hours = job.max_hours if provider_kind == "colab" else job.require_hours()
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
    provider_kind: str,
    longest: float,
    startup_reserve: float,
    reservation_hours: int,
) -> Quote:
    """Quote an unstored on-demand through the same rental planner used by admission."""
    records: dict[str, RunRecord] = {}
    budgets: dict[str, Budget] = {}
    for run in runs:
        validate_rental_job(
            run.job, ondemand, longest, startup_reserve, provider_kind=provider_kind
        )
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
        reason = (
            "job dollars do not cover the hours"
            if wave.failure == "unfunded"
            else "no free machine"
        )
        raise LauncherError(f"cannot rent a GPU: {reason}")
    return quote_placements(
        wave.placements,
        {key: key for key in budgets},
        lambda _: ondemand,
        sum((budget.usd for budget in budgets.values()), Decimal(0)),
    )
