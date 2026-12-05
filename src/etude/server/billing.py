"""Hourly attribution of rental costs to the runs sharing a machine."""

from collections import Counter
from collections.abc import Iterator, Sequence
from datetime import UTC, datetime, timedelta
from decimal import Decimal

from etude.launch.records import Machine, Rental
from etude.launch.scheduler.costs import Place, cost_between, occupied_intervals
from etude.records import Record

HOUR = timedelta(hours=1)


class BillingHour(Record):
    hour_start: datetime
    run: str
    usd: Decimal
    units: Decimal | None
    estimated: bool


def _charged_intervals(
    start: datetime, end: datetime, places: Sequence[Place]
) -> Iterator[tuple[datetime, datetime, Counter[str]]]:
    # Charge startup and idle time to the adjacent work. Keep charging the
    # last occupants while the machine delivers its files and is deleted.
    first = min(place.start for place in places)
    owners = Counter(p.run for p in places if p.start == first)
    cursor = start
    for arrived, left, counts in occupied_intervals(places):
        if cursor < arrived:
            yield cursor, arrived, owners
        # The occupancy iterator updates its counter in place.
        owners = counts.copy()
        yield arrived, left, owners
        cursor = left
    if cursor < end:
        yield cursor, end, owners


def billing_hours(
    rental: Rental,
    machine: Machine,
    places: Sequence[Place],
    at: datetime,
) -> tuple[BillingHour, ...]:
    start = machine.claimed_at
    end = machine.deleted_at or min(at, rental.deadline)
    if start is None or end <= start or machine.refused_at is not None or not places:
        return ()
    totals: dict[tuple[datetime, str], BillingHour] = {}
    rate = rental.units_per_hour if rental.unit != "usd" else None
    for left, right, owners in _charged_intervals(start, end, places):
        shares = sum(owners.values())
        cursor = left
        while cursor < right:
            hour = cursor.astimezone(UTC).replace(minute=0, second=0, microsecond=0)
            until = min(right, hour + HOUR)
            usd = cost_between(rental, machine, cursor, until)
            seconds = Decimal(str((until - cursor).total_seconds()))
            estimated = rental.billed_through is None or until > rental.billed_through
            for run, count in owners.items():
                prior = totals.get((hour, run))
                units = None
                if rate is not None:
                    units = rate * seconds * count / (3600 * shares)
                    if prior is not None and prior.units is not None:
                        units += prior.units
                totals[hour, run] = BillingHour(
                    hour_start=hour,
                    run=run,
                    usd=usd * count / shares + (prior.usd if prior is not None else Decimal(0)),
                    units=units,
                    estimated=estimated or (prior is not None and prior.estimated),
                )
            cursor = until
    return tuple(totals.values())
