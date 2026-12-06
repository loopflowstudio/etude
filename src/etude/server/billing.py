"""Hourly attribution of rental costs to the runs sharing a machine."""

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
    estimated: bool


def _charged_intervals(
    start: datetime, end: datetime, places: Sequence[Place]
) -> Iterator[tuple[datetime, datetime, dict[str, Decimal]]]:
    # Charge startup and idle time to the adjacent work. Keep charging the
    # last occupants while the machine delivers its files and is deleted.
    first = min(place.start for place in places)
    owners: dict[str, Decimal] = {}
    for place in places:
        if place.start == first:
            owners[place.run] = max(owners.get(place.run, Decimal(0)), place.weight)
    cursor = start
    for arrived, left, weights in occupied_intervals(places):
        if cursor < arrived:
            yield cursor, arrived, owners
        owners = weights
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
    for left, right, owners in _charged_intervals(start, end, places):
        shares = sum(owners.values())
        cursor = left
        while cursor < right:
            hour = cursor.astimezone(UTC).replace(minute=0, second=0, microsecond=0)
            until = min(right, hour + HOUR)
            usd = cost_between(rental, machine, cursor, until)
            estimated = rental.billed_through is None or until > rental.billed_through
            for run, weight in owners.items():
                prior = totals.get((hour, run))
                totals[hour, run] = BillingHour(
                    hour_start=hour,
                    run=run,
                    usd=usd * weight / shares + (prior.usd if prior is not None else Decimal(0)),
                    estimated=estimated or (prior is not None and prior.estimated),
                )
            cursor = until
    return tuple(totals.values())
