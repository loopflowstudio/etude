"""Print runs the way every command and the controller lists them."""

import os
from collections.abc import Mapping, Sequence
from decimal import Decimal

from etude.identity import run_address
from etude.launch.records import (
    Availability,
    HourlyRate,
    Machine,
    MachineStatus,
    OnDemand,
    Pool,
    Quote,
    Spend,
    Status,
    Target,
)
from etude.launch.remote_controller import PythonClient
from etude.launch.scheduler.loop import Scheduler
from etude.launch.source import line
from etude.push import print_server
from etude.records import RunRecord


def _launcher_facts(status: Status, max_attempts: int) -> list[str]:
    facts = status.facts()
    if status.machine:
        facts.append(f"machine {status.machine}")
        if status.hardware:
            facts[-1] += f" ({status.hardware})"
    elif status.hardware:
        facts.append(str(status.hardware))
    if status.attempts:
        facts.append(f"{status.attempts} of {max_attempts} attempts used")
    return facts


def describe_status(status: Status, record: RunRecord) -> str:
    return ", ".join(
        [status.phase_and_clock(), *_launcher_facts(status, record.launch.spec.max_attempts)]
    )


def show_runs(
    scheduler: Scheduler | PythonClient, ids: Sequence[str], *, origin: str | None = None
) -> None:
    linked: list[RunRecord] = []
    for run in ids:
        status = scheduler.read(run)
        record = scheduler.record(run)
        print(run, record.name, describe_status(status, record), sep="  ")
        if record.launch.spec.repo is not None:
            print("  source: " + line(record.launch.source, record.launch.spec.revision or "HEAD"))
        if record.launch.smoke.outcome != "not_smoked":
            print(f"  smoke: {record.launch.smoke}")
        if origin:
            linked.append(record)
    for record in linked:
        print_server(record.uid, origin=origin)


def resolve_runs(
    scheduler: Scheduler,
    names: Sequence[str],
    *,
    experiment: str | None = None,
    job: str | None = None,
) -> list[str]:
    """Resolve addresses or select runs by their experiment and job labels."""
    if names:
        return [run_address(name, experiment) for name in names]
    return [
        r.id
        for r in scheduler.runs(
            done=experiment is not None or job is not None, experiment=experiment, job=job
        )
    ]


def _here() -> str:
    """What to call the machine that holds the database, as its owner would read it."""
    return "the controller" if os.environ.get("ETUDE_CONTROLLER_LOCAL") else "this computer"


def _machine_name(machine: Machine) -> str:
    return _here() if machine.kind == "local" else machine.name


def _marks(chosen: Target, name: str) -> str:
    return " (default)" if name in (chosen.pool, chosen.rent) else ""


def show_pools(pools: Sequence[Pool], machines: Sequence[MachineStatus], chosen: Target) -> None:
    """One line per pool: the machines you own in it."""
    for each in pools:
        owned = ", ".join(_machine_name(m.machine) for m in machines if m.machine.pool == each.name)
        marks = _marks(chosen, each.name) + (" (off)" if each.off else "")
        slots = f"; {each.slots} runs at once on each" if each.slots > 1 else ""
        print(each.name, (owned or "no machines") + slots + marks, sep="  ")


def show_ondemands(
    ondemands: Sequence[OnDemand],
    machines: Sequence[MachineStatus],
    chosen: Target,
    safeguards: Mapping[str, Sequence[str]],
) -> None:
    """One line per on-demand: what it rents, its budget and the machines it holds now.

    `safeguards` names what ends each on-demand's machines; an on-demand absent from it
    prints none, since only the process holding its provider driver knows them.
    """
    for each in ondemands:
        template = each.template
        kind = template.gpu or "CPU"
        if template.vcpus or template.memory_gb:
            kind += f" {template.vcpus or 'any'} vCPUs, {template.memory_gb or 'any'} GB"
        source = template.provider + (f" in {template.data_center}" if template.data_center else "")
        if template.spot:
            source += ", spot"
        ceiling = (
            f" under ${each.max_usd_per_hour}/hour" if each.max_usd_per_hour is not None else ""
        )
        parts = [f"{kind} on {source}", f"up to {each.max_machines} at once{ceiling}"]
        if each.slots > 1:
            parts.append(f"{each.slots} runs at once on each")
        rented = [
            m.machine.name for m in machines if m.machine.ondemand == each.name and m.machine.held
        ]
        if rented:
            parts.append("rented: " + ", ".join(rented))
        if each.name in safeguards:
            parts.append("safeguards: " + ", ".join(safeguards[each.name]))
        if each.storage:
            parts.append(f"records in {each.storage}")
        print(each.name, "; ".join(parts) + _marks(chosen, each.name), sep="  ")


def _describe_machine(status: MachineStatus) -> str:
    """Acquisition state, rental or owned window, and cost for a machine listing."""
    machine = status.machine
    if machine.kind != "rented":
        where = f" ({_here()})" if machine.kind == "local" else ""
        expiry = "never expires"
        if machine.expires_at is not None:
            verb = "expired" if machine.expired(status.observed_at) else "expires"
            expiry = f"{verb} {machine.expires_at:%Y-%m-%d %H:%M} UTC"
        return f"{status.state}, owned{where}, ${machine.cost_usd:.2f} committed, {expiry}"
    if machine.refused_at is not None:
        return f"unavailable, nothing rented {machine.refused_at:%Y-%m-%d %H:%M} UTC"
    spent = status.cost
    assert spent is not None  # A listed rental has either a refusal or a paid window.
    rental = spent.rental
    if rental.billed_through is not None:
        cost = f"${rental.billed_usd:.4f} billed" + (
            f" + ~${spent.unbilled_usd:.4f}" if spent.estimated else ""
        )
    else:
        cost = Spend(usd=spent.usd, unit=rental.unit, units=spent.units).format_cost(
            estimated=spent.estimated
        )
    window = (
        f"rented, ended {machine.deleted_at:%Y-%m-%d %H:%M} UTC"
        if machine.deleted_at
        else f"rented until {rental.deadline:%Y-%m-%d %H:%M} UTC"
    )
    if status.spot:
        window += ", spot"
    hardware = f"{machine.hardware}, " if machine.hardware else ""
    return f"{status.state}, {hardware}{window}, {cost}"


def _machine_warning(status: MachineStatus) -> str | None:
    spent = status.cost
    if spent and spent.over_cap:
        return f"warning: {status.machine.name} bill exceeds its ${spent.rental.cap_usd:.4f} cap"
    return None


def show_machines(statuses: Sequence[MachineStatus]) -> None:
    for status in statuses:
        print(status.machine.name, status.machine.supply, _describe_machine(status), sep="  ")
        if warning := _machine_warning(status):
            print(warning)


def _rate(rate: HourlyRate) -> str:
    if rate.unit == "usd":
        assert rate.usd_per_hour is not None
        return f"at {_per_hour(rate.usd_per_hour)}"
    label = rate.unit.upper()
    if rate.usd_per_unit is None:
        if rate.units_per_hour is None:
            return f"in {label} (rate observed on assign)"
        return f"at {_amount(rate.units_per_hour)} {label}/hour"
    conversion = f"{_amount(rate.usd_per_unit)}/{label}"
    if rate.units_per_hour is None:
        return f"in {label} at ${conversion} (rate observed on assign)"
    native = f"{_amount(rate.units_per_hour)} {label}/hour"
    hourly = (
        rate.units_per_hour * rate.usd_per_unit if rate.usd_per_hour is None else rate.usd_per_hour
    )
    return f"at {native} ({_per_hour(hourly)} at ${conversion})"


def show_quote(quote: Quote) -> None:
    """First-wave placements and planned rental costs under the quoted windows."""
    for each in quote.machines:
        rate = _rate(each)
        if each.machine is not None:
            where = f"machine {each.machine}" + (
                f" {rate}" if (each.usd_per_hour or each.unit != "usd") else ""
            )
        else:
            where = f"rent {each.hardware or 'a machine'} {rate}"
        if each.spot:
            where += ", spot"
        if each.slots > 1:
            where += f", {each.slots} slots"
            if each.alongside:
                where += " with " + ", ".join(each.alongside)
        planned = (
            "planned rental cost unknown until assign"
            if each.max_usd is None
            else f"planned rental cost ${each.max_usd:.2f}"
        )
        if each.funded_seconds is not None:
            planned += f", up to {each.funded_seconds / 3600:.3g} hours"
        print(each.run, where, planned, sep="  ")
    total = "unknown until assign" if quote.max_usd is None else f"${quote.max_usd:.2f}"
    print(f"planned first-wave rental cost: {total}; nothing rented")
    if quote.limit_usd is not None:
        print(f"job rental budget: ${quote.limit_usd:.2f}")
    print(
        "Rental costs assume deletion on time. Provider delays can exceed the budget; "
        "external storage charges are excluded."
    )


def _amount(value: Decimal) -> str:
    return f"{value.quantize(Decimal('0.0001')).normalize():f}"


def _per_hour(usd: Decimal) -> str:
    """A provider's hourly price to four decimal places: Vast's float sums carry binary noise."""
    return f"${_amount(usd)}/hour"


def show_availability(answer: Availability) -> None:
    offer = answer.offer
    if answer.max_usd_per_hour is None:
        ceiling = "no ceiling"
    elif offer.usd_per_hour is None:
        ceiling = f"ceiling ${answer.max_usd_per_hour} checked on assign"
    else:
        ceiling = f"ceiling ${answer.max_usd_per_hour}"
    market = ", spot" if answer.spot else ""
    if offer.available:
        rate = _rate(offer)
        extras: list[str] = []
        if offer.balance is not None:
            extras.append(f"{offer.balance:.2f} {offer.unit.upper()} balance")
        if offer.active is not None:
            extras.append(f"{offer.active} active")
        meta = f" [{', '.join(extras)}]" if extras else ""
        description = f"{offer.hardware or 'a machine'} {rate}{market}{meta} ({ceiling})  available"
    else:
        description = f"none available: {offer.reason}" if offer.reason else "none available"
    print(
        answer.ondemand,
        description,
        f"{answer.in_use} of {answer.max_machines} in use",
        "rentable now" if answer.rentable else "not rentable now",
        f"asked {answer.observed_at:%Y-%m-%d %H:%M:%S} UTC",
        sep="  ",
    )
