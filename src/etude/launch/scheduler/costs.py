"""Price held places for run accounting and size proposed places to their shared budgets."""

from bisect import bisect_left
from collections import Counter, defaultdict
from collections.abc import Collection, Iterator, Mapping
from datetime import datetime, timedelta
from decimal import ROUND_CEILING, Decimal
from math import inf, isinf

from pydantic import Field

from etude.launch.records import (
    Machine,
    Rental,
    RentalCost,
    RunAttempt,
    Session,
    Spend,
    affordable_seconds,
)
from etude.spec import Job, Record

_SECOND = 1_000_000  # datetime precision


class Budget(Record):
    """What a run has left across all its attempts."""

    seconds: float = Field(allow_inf_nan=True)  # unlimited without max_hours
    usd: Decimal = Field(allow_inf_nan=True)  # attributed dollars; unlimited without max_usd

    @classmethod
    def from_job(cls, job: Job, *, elapsed: float = 0, spent: Decimal = Decimal(0)) -> "Budget":
        hours, dollars = job.max_hours, job.max_usd
        return cls(
            seconds=inf if hours is None else max(0, hours * 3600 - elapsed),
            usd=Decimal("Infinity") if dollars is None else max(Decimal(0), dollars - spent),
        )


class Place(Record):
    """One attempt's occupancy and the time through which it shares the bill."""

    run: str
    start: datetime
    active_until: datetime
    held_until: datetime
    weight: Decimal = Field(default=Decimal(1), gt=0, allow_inf_nan=False)

    @classmethod
    def from_attempt(
        cls,
        attempt: RunAttempt,
        session: Session,
        end: datetime,
        *,
        projected_from: datetime | None = None,
    ) -> "Place":
        assert session.claimed_at is not None
        start = max(session.claimed_at, attempt.planned_at or session.claimed_at)
        if projected_from is not None and attempt.finished_at is None:
            projected_limit = (attempt.started_at or projected_from) + timedelta(
                seconds=attempt.limit_seconds
            )
            end = min(end, max(projected_from, projected_limit))
        active = max(start, min(end, attempt.finished_at or end))
        held = active
        origin = attempt.started_at
        if origin is None and attempt.finished_at is not None:
            # A pre-start cancellation still holds a place beside peers that start later.
            origin = max(attempt.finished_at, session.started_at or attempt.finished_at)
        if origin is not None:
            limit = origin + timedelta(seconds=attempt.limit_seconds)
            held = max(active, min(end, limit))
        return cls(
            run=attempt.run,
            start=start,
            active_until=active,
            held_until=held,
            weight=attempt.cost_weight,
        )


class PlaceBudget(Record):
    """One candidate's work cap and startup reserve, in seconds, plus its share budget."""

    seconds: float = Field(allow_inf_nan=True)
    usd: Decimal = Field(allow_inf_nan=True)
    weight: Decimal = Field(gt=0, allow_inf_nan=False)
    startup: float = 0

    def project(self, run: str, start: datetime, occupied_seconds: float) -> Place:
        end = start + timedelta(seconds=occupied_seconds)
        return Place(run=run, start=start, active_until=end, held_until=end, weight=self.weight)

    def stop_at(self, window: int) -> int:
        """Occupied microseconds at the last whole work second inside both caps."""
        if self.seconds + self.startup < window / _SECOND:
            window = round((self.seconds + self.startup) * _SECOND)
        startup = round(self.startup * _SECOND)
        work = (window - startup) // _SECOND
        return startup + work * _SECOND if work > 0 else 0


def occupied_intervals(
    places: Collection[Place],
) -> Iterator[tuple[datetime, datetime, dict[str, Decimal]]]:
    """Yield each interval with its held weights. Empty machines release every place."""
    starts: dict[datetime, list[Place]] = defaultdict(list)
    finishes: Counter[datetime] = Counter()
    expiries: dict[datetime, list[Place]] = defaultdict(list)
    for place in places:
        if place.held_until > place.start:
            starts[place.start].append(place)
            if place.active_until > place.start:
                finishes[place.active_until] += 1
            expiries[place.held_until].append(place)

    active = 0
    empty_at: datetime | None = None
    held: dict[str, Counter[Decimal]] = defaultdict(Counter)
    previous: datetime | None = None
    for moment in sorted(starts.keys() | finishes.keys() | expiries.keys()):
        if previous is not None and held:
            # A retry still holds one share, at the largest weight it holds.
            yield previous, moment, {run: max(weights) for run, weights in held.items()}
        previous = moment
        active -= finishes[moment]
        if active == 0:
            empty_at = moment
            held.clear()
        else:
            for place in expiries.get(moment, ()):
                if empty_at is None or place.start >= empty_at:
                    weights = held[place.run]
                    weights[place.weight] -= 1
                    if not weights[place.weight]:
                        del weights[place.weight]
                    if not weights:
                        del held[place.run]
        arriving = starts.get(moment, [])
        active += sum(place.active_until > moment for place in arriving)
        if active:
            for place in arriving:
                held[place.run][place.weight] += 1


def run_share(run: str, places: Collection[Place], rental: Rental, machine: Machine) -> Spend:
    rate = rental.units_per_hour if rental.unit != "usd" else None
    dollars = units = Decimal(0)
    for start, end, weights in occupied_intervals(places):
        if run in weights:
            total = sum(weights.values())
            dollars += cost_between(rental, machine, start, end) * weights[run] / total
            if rate is not None:
                units += _metered(rate, start, end) * weights[run] / total
    return Spend(usd=dollars, unit=rental.unit, units=units if rate is not None else None)


def group_shares(
    group: Collection[Place],
    price: Decimal,
    now: datetime,
    peers: Collection[Place],
    *,
    reservation_hours: int,
    reservation_window: float | None = None,
) -> dict[str, Decimal]:
    """Price the overlapping places, prorating any fixed reservation over its window."""
    window = reservation_window
    if window is None:
        window = (max(place.held_until for place in group) - now).total_seconds()
    billed = rental_cost(price, window, reservation_hours)
    shares = {place.run: Decimal(0) for place in group}
    for start, end, held in occupied_intervals([*peers, *group]):
        if end <= now:
            continue
        duration_seconds = Decimal(str((end - max(start, now)).total_seconds()))
        cost = (
            billed * duration_seconds / Decimal(str(window))
            if reservation_hours
            else price * duration_seconds / 3600
        )
        total = sum(held.values())
        for run in shares.keys() & held.keys():
            shares[run] += cost * held[run] / total
    return shares


def shared_limits(
    budgets: Mapping[str, PlaceBudget],
    price: Decimal,
    now: datetime,
    peers: Collection[Place],
    *,
    reservation_hours: int,
) -> dict[str, int]:
    """Return whole funded work seconds, charging each place for its startup too."""
    timed_end = max(
        (b.seconds + b.startup for b in budgets.values() if not isinf(b.seconds)), default=0
    )
    peer_end = max(((p.held_until - now).total_seconds() for p in peers), default=0)
    # Beyond every finite place, the remaining dollars must pay the whole bill.
    usd = sum((b.usd for b in budgets.values() if b.usd.is_finite()), Decimal(0))
    bound = max(timed_end, peer_end) + affordable_seconds(price, usd)
    horizon = min(bound, max(b.seconds + b.startup for b in budgets.values()))
    if isinf(horizon):
        return dict.fromkeys(budgets, 0)

    horizon_us = round(horizon * _SECOND)
    limits = _funded_stops(budgets, price, now, peers, horizon_us, reservation_hours=0)
    end = max(limits.values())
    increment = reservation_hours * 3600 * _SECOND
    if increment and end % increment:
        # A funded time cap can anchor a partial increment. Otherwise try the
        # last whole-work-second stops inside the paid increment.
        lower = end - end % increment
        caps = (budget.stop_at(horizon_us) for budget in budgets.values())
        windows = {cap for cap in caps if lower < cap <= end}
        windows.update(budget.stop_at(lower) for budget in budgets.values())
        for window in sorted(windows - {0}, reverse=True):
            limits = _funded_stops(budgets, price, now, peers, window, reservation_hours)
            if max(limits.values()) == window:
                break
        else:
            return dict.fromkeys(budgets, 0)
    return {
        run: max(0, (stop - round(budgets[run].startup * _SECOND)) // _SECOND)
        for run, stop in limits.items()
    }


def _funded_stops(
    budgets: Mapping[str, PlaceBudget],
    price: Decimal,
    now: datetime,
    peers: Collection[Place],
    window: int,
    reservation_hours: int,
) -> dict[str, int]:
    """Settle the earliest time or dollar cap first, with a fixed billing window in microseconds."""
    caps = {run: budget.stop_at(window) for run, budget in budgets.items()}
    settled = {run: 0 for run, cap in caps.items() if cap == 0}
    pending = {run: cap for run, cap in caps.items() if cap > 0}

    def unfunded(at: int, runs: list[str]) -> list[str]:
        stops = settled | {run: min(cap, at) for run, cap in pending.items()}
        shares = group_shares(
            [budgets[run].project(run, now, stop / _SECOND) for run, stop in stops.items()],
            price,
            now,
            peers,
            reservation_hours=reservation_hours,
            reservation_window=window / _SECOND,
        )
        return [run for run in runs if shares[run] > budgets[run].usd]

    previous = 0
    while pending:
        stop = min(pending.values())
        ending = [run for run, cap in pending.items() if cap == stop]
        offsets: dict[int, list[str]] = defaultdict(list)
        for run, cap in pending.items():
            offsets[cap % _SECOND].append(run)

        # A fractional startup shifts the whole-work-second stops for that
        # place. Its first unaffordable stop can fall just beyond the next cap.
        for offset, runs in offsets.items():
            last = stop + (offset - stop) % _SECOND
            if over := unfunded(last, runs):
                first = previous + (offset - previous) % _SECOND
                probes = range(first, last, _SECOND)
                index = bisect_left(probes, True, key=lambda at: bool(unfunded(at, runs)))
                at = first + index * _SECOND
                ending = over if at == last else unfunded(at, runs)
                stop = max(0, at - _SECOND)
        for run in ending:
            settled[run] = stop
            del pending[run]
        previous = stop
    return settled


def rental_cost(price: Decimal, seconds: float | Decimal, reservation_hours: int) -> Decimal:
    duration = Decimal(str(seconds))
    if not reservation_hours:
        return price * duration / 3600
    hours = duration / 3600
    hours = (hours / reservation_hours).to_integral_value(
        rounding=ROUND_CEILING
    ) * reservation_hours
    return price * hours


def has_unbilled_time(rental: Rental, machine: Machine, now: datetime) -> bool:
    return (
        (
            rental.usd_per_hour > 0
            or (
                rental.unit != "usd"
                and (rental.units_per_hour is not None or rental.usd_per_unit > 0)
            )
        )
        and machine.claimed_at is not None
        and machine.refused_at is None
        and (
            rental.billed_through is None
            or rental.billed_through < (machine.deleted_at or min(now, rental.deadline))
        )
    )


def price_rental(rental: Rental, machine: Machine, now: datetime) -> RentalCost:
    """Combine retained bills and uncovered time through deletion or the paid deadline."""
    usd = Decimal(0)
    units = None
    if machine.claimed_at is not None and machine.refused_at is None:
        end = machine.deleted_at or min(now, rental.deadline)
        usd = cost_between(rental, machine, machine.claimed_at, end)
        if rental.unit != "usd" and rental.units_per_hour is not None:
            units = _metered(rental.units_per_hour, machine.claimed_at, end)
    return RentalCost(
        rental=rental,
        units=units,
        usd=usd,
        estimated=has_unbilled_time(rental, machine, now),
        unbilled_usd=usd - rental.billed_usd,
        over_cap=rental.billed_usd > rental.cap_usd,
    )


def cost_between(r: Rental, machine: Machine, start: datetime, end: datetime) -> Decimal:
    """Allocate billed coverage by occupied time; estimate uncovered seconds."""
    origin = machine.claimed_at or start
    through = r.billed_through
    if through is None:
        return _metered(r.usd_per_hour, start, end)
    covered_end = min(through, machine.deleted_at or through)
    seconds = max(0.0, (covered_end - origin).total_seconds())
    overlap = max(0.0, (min(end, covered_end) - max(start, origin)).total_seconds())
    paid = r.billed_usd * Decimal(overlap) / Decimal(seconds) if seconds else Decimal(0)
    return paid + _metered(r.usd_per_hour, max(start, through), end)


def _metered(rate: Decimal, start: datetime, end: datetime) -> Decimal:
    seconds = Decimal(max((end - start).total_seconds(), 0))
    return rate * seconds / 3600
