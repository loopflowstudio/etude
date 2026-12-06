"""Dollar attribution and the remaining execution budget; no lifecycle state."""

from bisect import bisect_left
from collections import Counter, defaultdict
from collections.abc import Collection, Iterator, Mapping
from datetime import datetime, timedelta
from decimal import ROUND_CEILING, Decimal
from math import inf, isinf

from pydantic import Field

from etude.launch.records import (
    Limit,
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

    def timed_limit(
        self,
        price: Decimal,
        *,
        reservation_hours: int = 0,
        startup_reserve: float = 0,
    ) -> tuple[int, Limit] | None:
        """Shorten a finite attempt to what its dollars buy at the given rate."""
        if self.usd <= 0:
            return None
        requested = int(self.seconds)
        paid = affordable_seconds(price, self.usd, reservation_hours) - startup_reserve
        seconds = int(min(requested, paid))
        if seconds < 1:
            return None
        return seconds, "over_budget" if seconds < requested else "out_of_time"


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
    seconds: Mapping[str, float],
    price: Decimal,
    now: datetime,
    peers: Collection[Place],
    *,
    reservation_hours: int,
    reservation_window: float | None = None,
    weights: Mapping[str, Decimal],
) -> dict[str, Decimal]:
    """Price the overlapping places, prorating any fixed reservation over its window."""
    places = list(peers)
    for run, duration in seconds.items():
        end = now + timedelta(seconds=duration)
        places.append(
            Place(
                run=run,
                start=now,
                active_until=end,
                held_until=end,
                weight=weights[run],
            )
        )
    window = reservation_window if reservation_window is not None else max(seconds.values())
    billed = rental_cost(price, window, reservation_hours)
    shares = dict.fromkeys(seconds, Decimal(0))
    for start, end, held in occupied_intervals(places):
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
    occupied_caps = {run: min(b.seconds + b.startup, bound) for run, b in budgets.items()}
    if isinf(max(occupied_caps.values())):
        return dict.fromkeys(budgets, 0)
    startup = {run: round(b.startup * _SECOND) for run, b in budgets.items()}
    weights = {run: b.weight for run, b in budgets.items()}

    def stop_at(run: str, end: int) -> int:
        work = (end - startup[run]) // _SECOND
        return startup[run] + work * _SECOND if work >= 1 else 0

    run_caps = {run: stop_at(run, round(cap * _SECOND)) for run, cap in occupied_caps.items()}

    def fit(end: int, rounding: int = 0) -> dict[str, int]:
        caps = {run: stop_at(run, min(cap, end)) for run, cap in run_caps.items()}
        settled = {run: 0 for run, cap in caps.items() if cap == 0}
        pending = {run: cap for run, cap in caps.items() if cap > 0}
        previous = 0
        while pending:
            stop = min(pending.values())
            ending = [run for run, cap in pending.items() if cap == stop]
            offsets: dict[int, list[str]] = defaultdict(list)
            for run in pending:
                offsets[startup[run] % _SECOND].append(run)

            def over_budget_at(tick: int, offset: int, runs: list[str]) -> list[str]:
                candidate = tick * _SECOND + offset
                shares = group_shares(
                    {run: duration / _SECOND for run, duration in settled.items()}
                    | {run: min(cap, candidate) / _SECOND for run, cap in pending.items()},
                    price,
                    now,
                    peers,
                    reservation_hours=rounding,
                    reservation_window=end / _SECOND,
                    weights=weights,
                )
                return [run for run in runs if shares[run] > budgets[run].usd]

            # Each offset has its own whole-work-second stops. Price through its
            # first stop at or beyond the next cap to catch earlier dollar stops.
            for offset, runs in offsets.items():
                at_cap = (stop - offset + _SECOND - 1) // _SECOND
                unfunded = over_budget_at(at_cap, offset, runs)
                if not unfunded:
                    continue
                probes = range((previous - offset + _SECOND - 1) // _SECOND, at_cap)
                first_unfunded = probes.start + bisect_left(
                    probes, True, key=lambda tick: bool(over_budget_at(tick, offset, runs))
                )
                ending = (
                    unfunded
                    if first_unfunded == at_cap
                    else over_budget_at(first_unfunded, offset, runs)
                )
                stop = max(0, (first_unfunded - 1) * _SECOND + offset)
            for run in ending:
                settled[run] = stop
                del pending[run]
            previous = stop
        return settled

    limits = fit(max(run_caps.values()))
    if reservation_hours:
        end = max(limits.values())
        increment = reservation_hours * 3600 * _SECOND
        lower = (end // increment) * increment
        if lower != end:
            # A funded time cap can anchor a partial increment. Without one,
            # shorten to the last whole increment rather than pricing a moving window.
            windows = {cap for cap in run_caps.values() if lower < cap <= end}
            windows.update(stop_at(run, min(cap, lower)) for run, cap in run_caps.items())
            windows.discard(0)
            for window in sorted(windows, reverse=True):
                rounded = fit(window, reservation_hours)
                if max(rounded.values()) == window:
                    limits = rounded
                    break
            else:
                return dict.fromkeys(budgets, 0)
    return {run: max(0, (duration - startup[run]) // _SECOND) for run, duration in limits.items()}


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
