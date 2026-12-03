"""Dollar attribution and the remaining execution budget; no lifecycle state."""

from bisect import bisect_left
from collections import Counter, defaultdict
from collections.abc import Collection, Iterator, Mapping
from datetime import datetime, timedelta
from decimal import ROUND_CEILING, Decimal
from itertools import groupby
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

    def requested_seconds(self, window: float) -> float:
        """A run without its own duration can use the remaining rental window."""
        return window if isinf(self.seconds) else self.seconds

    def funded_limit(
        self,
        price: Decimal,
        *,
        window: float = inf,
        reservation_hours: int = 0,
        startup_reserve: float = 0,
    ) -> tuple[int, Limit] | None:
        """A funded attempt has at least one second after the startup reserve."""
        if self.usd <= 0:
            return None
        window -= startup_reserve
        requested = self.requested_seconds(window)
        paid = affordable_seconds(price, self.usd, reservation_hours) - startup_reserve
        chosen = min(requested, paid)
        if chosen < 1 or isinf(chosen):
            return None
        seconds = int(chosen)
        if seconds > window:
            return None
        kind: Limit = "over_budget" if isinf(requested) or paid < int(requested) else "out_of_time"
        return seconds, kind


class Place(Record):
    """One attempt's occupancy and the time through which it shares the bill."""

    run: str
    start: datetime
    active_until: datetime
    held_until: datetime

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
        return cls(run=attempt.run, start=start, active_until=active, held_until=held)


def _occupied_intervals(
    places: Collection[Place],
) -> Iterator[tuple[datetime, datetime, Counter[str]]]:
    """Yield each interval with its live share counts. Empty machines release every place."""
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
    counts: Counter[str] = Counter()
    previous: datetime | None = None
    for moment in sorted(starts.keys() | finishes.keys() | expiries.keys()):
        if previous is not None and counts:
            yield previous, moment, counts
        previous = moment
        active -= finishes[moment]
        if active == 0:
            empty_at = moment
            counts.clear()
        else:
            for place in expiries.get(moment, ()):
                if empty_at is None or place.start >= empty_at:
                    counts[place.run] -= 1
                    if not counts[place.run]:
                        del counts[place.run]
        arriving = starts.get(moment, [])
        active += sum(place.active_until > moment for place in arriving)
        if active:
            counts.update(place.run for place in arriving)


def run_share(run: str, places: Collection[Place], rental: Rental, machine: Machine) -> Spend:
    rate = rental.units_per_hour if rental.unit != "usd" else None
    dollars = units = Decimal(0)
    for start, end, counts in _occupied_intervals(places):
        if run in counts:
            dollars += cost_between(rental, machine, start, end) / len(counts)
            if rate is not None:
                units += _metered(rate, start, end) / len(counts)
    return Spend(usd=dollars, unit=rental.unit, units=units if rate is not None else None)


def group_shares(
    seconds: Mapping[str, float],
    price: Decimal,
    now: datetime,
    peers: Collection[Place],
    *,
    reservation_hours: int,
    reservation_window: float | None = None,
) -> dict[str, Decimal]:
    """Price the overlapping places, prorating any fixed reservation over its window."""
    places = list(peers)
    for run, duration in seconds.items():
        end = now + timedelta(seconds=duration)
        places.append(Place(run=run, start=now, active_until=end, held_until=end))
    window = reservation_window if reservation_window is not None else max(seconds.values())
    billed = rental_cost(price, window, reservation_hours)
    shares = dict.fromkeys(seconds, Decimal(0))
    for start, end, counts in _occupied_intervals(places):
        if end <= now:
            continue
        duration_seconds = Decimal(str((end - max(start, now)).total_seconds()))
        cost = (
            billed * duration_seconds / Decimal(str(window))
            if reservation_hours
            else price * duration_seconds / 3600
        )
        share = cost / len(counts)
        for run in shares.keys() & counts.keys():
            shares[run] += share
    return shares


def shared_limits(
    timed: Mapping[str, float],
    dollars: Mapping[str, Decimal],
    price: Decimal,
    now: datetime,
    peers: Collection[Place],
    *,
    window: float,
    reservation_hours: int,
) -> dict[str, int]:
    """Size dollar-only attempts by what they can afford alongside other places."""
    timed_end = max(timed.values(), default=0)
    peer_end = max(((p.held_until - now).total_seconds() for p in peers), default=0)
    # Beyond other places, only the new dollar-only caps can fund more time.
    bound = max(timed_end, peer_end) + affordable_seconds(price, sum(dollars.values(), Decimal(0)))

    def fit(end: float, rounding: int = 0) -> dict[str, int]:
        seconds = dict(timed)
        pending = set(dollars)
        limits: dict[str, int] = {}
        horizon = int(end)
        previous = 0
        for cap, runs in groupby(sorted(dollars, key=dollars.__getitem__), dollars.__getitem__):
            same_cap = tuple(runs)

            def exceeds_cap(candidate: int) -> bool:
                # Larger caps stay beside this run through the candidate limit.
                occupied = seconds | dict.fromkeys(pending, candidate)
                shares = group_shares(
                    occupied, price, now, peers, reservation_hours=rounding, reservation_window=end
                )
                return any(shares[run] > cap for run in same_cap)

            candidates = range(previous + 1, horizon + 1)
            previous += bisect_left(candidates, True, key=exceeds_cap)
            limits.update(dict.fromkeys(same_cap, previous))
            seconds.update(dict.fromkeys(same_cap, previous))
            pending.difference_update(same_cap)
        return limits

    horizon = min(window, bound)
    if isinf(horizon):
        return dict.fromkeys(dollars, 0)
    limits = fit(horizon)
    if reservation_hours:
        end = max(timed_end, max(limits.values()))
        increment = reservation_hours * 3600
        reserved = max(timed_end, (end // increment) * increment)
        if reserved == 0:
            return dict.fromkeys(dollars, 0)
        if reserved < end or reserved % increment:
            # A timed place can still require a partial increment. Spread its
            # rounded cost across that window, just as admission pricing does.
            limits = fit(reserved, reservation_hours)
    return limits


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
