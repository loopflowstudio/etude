"""The launcher's commands; `etude.cli` runs them as the `etude` command."""

from __future__ import annotations

import sys
from collections.abc import Sequence
from datetime import UTC, datetime
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import TYPE_CHECKING, Annotated, Literal

import typer

from etude.launch.commands import Kind, ProviderKind, kind

if TYPE_CHECKING:
    from etude.launch.client import ServerClient

# Entry points import only the command being run (AGENTS.md): help must not load
# the scheduler, worker or tracking stack. Imports below these entries stay at top.


def _server() -> ServerClient:
    """Etude Server at ETUDE_SERVER_URL, or guidance to configure one."""
    from etude.launch.client import server

    return server()


def _print_read_time(at: datetime) -> None:
    print(f"read at {at.astimezone(UTC):%Y-%m-%d %H:%M:%S} UTC")


def _app(*, help: str | None = None, invoke_without_command: bool = False) -> typer.Typer:
    return typer.Typer(
        rich_markup_mode=None,
        pretty_exceptions_enable=False,
        add_completion=False,
        help=help,
        invoke_without_command=invoke_without_command,
    )


app = _app(help="Launch runs on your own or rented machines, and track what they record.")
pool_app = _app(help="Add a pool of machines you own, or change whether it takes runs.")
ondemand_app = _app(help="Add an on-demand to rent from: a machine template and a budget.")
limit_app = _app(help="Set or remove a stored spending limit for an experiment label.")
machine_app = _app(help="Join a machine you own to Etude Server, or turn it off or on.")
provider_app = _app(help="Record an account that supplies machines.")
storage_app = _app(help="Add a place in a bucket for records.")
for name, sub in (
    ("pool", pool_app),
    ("ondemand", ondemand_app),
    ("limit", limit_app),
    ("machine", machine_app),
    ("provider", provider_app),
    ("storage", storage_app),
):
    app.add_typer(sub, name=name)


@app.command()
@kind(Kind.wait)
def worker(directory: Annotated[Path, typer.Argument()]) -> None:
    """Run a working session on this machine."""
    from etude.launch.worker.attempts import run

    raise typer.Exit(run(directory))


def _selected(runs: Sequence[str], experiment: str | None, job: str | None) -> list[str]:
    """Addresses of the named runs, or of the selected ones (finished too with a label)."""
    from etude.identity import run_address

    if runs:
        return [run_address(name, experiment) for name in runs]
    done = experiment is not None or job is not None
    return [item.record.id for item in _server().standing(experiment, job=job, done=done)]


def _show(
    runs: Sequence[str],
    *,
    experiment: str | None = None,
    job: str | None = None,
    done: bool = True,
    linked: bool = False,
) -> None:
    """Print the named runs, or the selected ones, from one read and say how fresh it is."""
    from etude.identity import run_address
    from etude.launch.listing import show_runs

    server = _server()
    named = [run_address(name, experiment) for name in runs]
    found = server.runs(experiment, job=job, runs=named, done=done)
    show_runs(found.runs, origin=server.signer.origin if linked else None)
    _print_read_time(found.observed_at)


@app.command()
@kind(Kind.read)
def status(
    runs: Annotated[
        list[str] | None,
        typer.Argument(help="run addresses; none means all unfinished"),
    ] = None,
    experiment: Annotated[
        str | None, typer.Option(help="select this experiment; names may be unqualified")
    ] = None,
    job: Annotated[str | None, typer.Option(help="select a job")] = None,
) -> None:
    """Show where runs stand, as of the scheduler's last pass."""
    done = experiment is not None or job is not None
    _show(runs or [], experiment=experiment, job=job, done=done, linked=bool(runs))


@app.command("runs")
@kind(Kind.read)
def history(
    job: Annotated[
        str | None, typer.Option(help="only runs of this job, by digest or name")
    ] = None,
    experiment: Annotated[str | None, typer.Option(help="only runs of this experiment")] = None,
) -> None:
    """List every launched run, finished ones included."""
    _show([], experiment=experiment, job=job)


@app.command()
@kind(Kind.wait)
def source(
    run: str,
    directory: Annotated[
        Path | None, typer.Argument(help="where to put it; a new directory named for the run")
    ] = None,
) -> None:
    """Fetch the exact source a run used from git and check it out."""
    from etude.launch.source import checkout

    (found,) = _server().standing(runs=(run,))
    print(checkout(found.record, directory or Path(f"etude-source-{found.record.id}")))


@app.command()
@kind(Kind.wait)
def wait(
    runs: Annotated[
        list[str] | None,
        typer.Argument(help="run addresses; none means all unfinished"),
    ] = None,
    experiment: Annotated[str | None, typer.Option(help="select an experiment")] = None,
    job: Annotated[str | None, typer.Option(help="select a job")] = None,
    timeout: Annotated[float | None, typer.Option(help="total seconds to wait")] = None,
) -> None:
    """Wait for runs to finish and requested machine shutdowns to settle."""
    from etude.deadline import limit_time
    from etude.launch.client import wait as wait_for

    with limit_time(timeout):
        if not runs and experiment is None and job is None:
            wait_for()
            return
        ids = _selected(runs or [], experiment, job)
        if ids:
            wait_for(*ids)
            _show(ids)


@app.command()
@kind(Kind.ask)
def cancel(
    runs: Annotated[list[str] | None, typer.Argument(help="run addresses")] = None,
    experiment: Annotated[str | None, typer.Option(help="select an experiment")] = None,
    job: Annotated[str | None, typer.Option(help="select a job")] = None,
) -> None:
    """Ask runs to stop."""
    from etude.launch.client import cancel as ask_cancel

    if not runs and experiment is None and job is None:
        raise typer.BadParameter("name run addresses, --experiment or --job")
    ids = _selected(runs or [], experiment, job)
    for run in ids:
        ask_cancel(run)
    if ids:
        _show(ids)


@app.command()
@kind(Kind.read)
def logs(
    run: Annotated[
        str | None, typer.Option(help="requested run ID, including failed admission")
    ] = None,
    machine: Annotated[str | None, typer.Option(help="machine operational logs")] = None,
    experiment: Annotated[str | None, typer.Option(help="select an experiment")] = None,
    job: Annotated[str | None, typer.Option(help="select a job")] = None,
    job_only: Annotated[bool, typer.Option(help="only job stdout/stderr")] = False,
    follow: Annotated[
        bool,
        typer.Option(help="reread the evidence Etude Server retains until it is complete"),
    ] = False,
    timeout: Annotated[
        float, typer.Option(min=0, help="total seconds to --follow; 0 means no timeout")
    ] = 0,
) -> None:
    """Read retained preparation, startup, execution and cleanup evidence."""
    import time

    from etude.deadline import limit_time, remaining
    from etude.identity import run_address
    from etude.launch.logs import LogCursor, render
    from etude.launch.records import LogSnapshot

    if machine is not None and any(value is not None for value in (run, experiment, job)):
        raise typer.BadParameter("select a machine or runs")
    if all(value is None for value in (run, machine, experiment, job)):
        raise typer.BadParameter("name --run, --machine, --experiment or --job")
    if timeout and not follow:
        raise typer.BadParameter("--timeout bounds --follow")
    if run is not None and job is not None:
        raise typer.BadParameter("select --run or --job")
    if run is not None:
        run = run_address(run, experiment)
        experiment = None
    server = _server()

    def read() -> LogSnapshot:
        snapshot = server.logs(run=run, machine=machine, experiment=experiment, job=job)
        if not job_only:
            return snapshot
        return snapshot.model_copy(
            update={
                "launches": (),
                "diagnostics": (),
                "streams": tuple(s for s in snapshot.streams if s.producer == "job"),
            }
        )

    if not follow:
        snapshot = read()
        sys.stdout.write(render(snapshot))
        if not snapshot.complete:
            print("retained evidence only; --follow waits for the rest")
        return
    # Workers and the provisioner publish independently of this poll.
    cursor = LogCursor()
    last_read = None
    try:
        with limit_time(timeout or None):
            while True:
                snapshot = read()
                last_read = snapshot.observed_at
                sys.stdout.write(cursor.render(snapshot))
                sys.stdout.flush()
                if snapshot.complete:
                    break
                time.sleep(remaining(1) or 0)
    except TimeoutError:
        if not timeout:
            raise
        print("log time limit reached; incomplete")
    if last_read is not None:
        _print_read_time(last_read)


@app.command()
@kind(Kind.wait)
def fetch(
    run: str,
    name: Annotated[str, typer.Argument(help="the output file's name, as the run wrote it")],
    directory: Annotated[Path, typer.Argument(help="where to copy it")] = Path("."),
) -> None:
    """Copy one of a run's output files here and check it against its digest."""
    from etude.launch.client import fetch as fetch_output

    print(fetch_output(run, name, directory))


@app.command()
@kind(Kind.ask)
def rent(
    ondemand: Annotated[str, typer.Argument(help="the on-demand to rent from")],
    hours: Annotated[float, typer.Option(help="how long to hold the machine")],
    max_usd: Annotated[
        str | None, typer.Option(help="end the window sooner if it would cost more than this")
    ] = None,
) -> None:
    """Rent a machine for a window of time. It takes queued runs. This costs money."""
    limit = Decimal(max_usd) if max_usd else None
    asked = _server().rent(ondemand, hours, limit)
    print(
        f"asked to rent from {ondemand} for {hours:g} hours: {asked.id}\n"
        "the provisioner rents it on its next pass; etude ondemands shows if it cannot"
    )


@app.command()
@kind(Kind.ask)
def terminate(
    machine: Annotated[str, typer.Argument(help="rented machine to delete")],
) -> None:
    """Request termination of a rented machine and cancellation of its unfinished runs."""
    _server().terminate(machine)
    machines()


@app.command()
@kind(Kind.read)
def pools() -> None:
    """List pools: the machines you own in each, and the default."""
    from etude.launch.listing import show_pools

    overview = _server().overview()
    show_pools(overview.pools, overview.machines, overview.default_target)
    _print_read_time(overview.observed_at)


@app.command()
@kind(Kind.read)
def ondemands() -> None:
    """List on-demands: what each rents, its budget and its machines now."""
    from etude.launch.listing import show_ondemands

    # Web holds no provider driver, so it cannot say what ends a rental.
    overview = _server().overview()
    show_ondemands(
        overview.ondemands,
        overview.machines,
        overview.default_target,
        {},
        overview.rental_requests,
    )
    _print_read_time(overview.observed_at)


@app.command()
@kind(Kind.read)
def limits() -> None:
    """List experiment spending limits and committed totals from the database."""
    snapshot = _server().limits()
    for limit in snapshot.limits:
        print(f"{limit.experiment}  {limit.format_committed(show_limit=True)}")
    _print_read_time(snapshot.observed_at)


@limit_app.command("set")
@kind(Kind.ask)
def limit_set(
    experiment: Annotated[str, typer.Argument(help="the experiment label")],
    max_usd: Annotated[str, typer.Option(help="the total dollar ceiling; zero freezes paid spend")],
) -> None:
    """Store or change the ceiling for future launches under an experiment label."""
    from etude.errors import LauncherError

    try:
        amount = Decimal(max_usd)
    except InvalidOperation:
        raise LauncherError("--max-usd must be a dollar amount") from None
    limit = _server().set_limit(experiment, amount)
    print(f"{experiment}  limited to {limit.format_usd(limit.max_usd)}; {limit.format_committed()}")


@limit_app.command("unset")
@kind(Kind.ask)
def limit_unset(experiment: Annotated[str, typer.Argument(help="the experiment label")]) -> None:
    """Remove the stored spending limit for an experiment label."""
    _server().unset_limit(experiment)
    print(f"{experiment}  no spending limit")


@app.command()
@kind(Kind.read)
def availability(
    ondemand: Annotated[str, typer.Argument(help="the on-demand to ask about")],
) -> None:
    """Say what an on-demand would rent now, and at what price, from the provisioner's last offer.

    Rents nothing.
    """
    from etude.launch.listing import show_availability

    show_availability(_server().availability(ondemand))


@app.command("default")
@kind(Kind.ask)
def choose_default(
    pool: Annotated[str | None, typer.Option(help="the pool runs use when none is named")] = None,
    rent: Annotated[
        str | None, typer.Option(help="the on-demand runs rent from when none is named")
    ] = None,
) -> None:
    """Choose where runs go when a launch names neither --pool nor --rent."""
    from etude.errors import LauncherError
    from etude.launch.records import Target

    if pool is None and rent is None:
        raise LauncherError("a default needs a pool, an on-demand or both")
    server = _server()
    server.set_default(Target(pool=pool, rent=rent))
    chosen = server.overview().default_target
    print("default:", f"pool {chosen.pool or 'none'},", f"rent {chosen.rent or 'none'}")


@app.command()
@kind(Kind.read)
def machines(
    all: Annotated[
        bool, typer.Option(help="include rented machines whose window has ended")
    ] = False,
) -> None:
    """List machines: added ones, and rented ones with their window and cost."""
    from etude.launch.listing import show_machines

    snapshot = _server().machines(ended=all)
    show_machines(snapshot.machines)
    _print_read_time(snapshot.observed_at)


@app.command()
@kind(Kind.read)
def providers() -> None:
    """List the accounts that supply machines."""
    overview = _server().overview()
    for known in overview.providers:
        parts = [known.name, known.kind, f"storage {known.storage}"]
        if known.unit != "usd":
            rate = Decimal(0) if known.usd_per_unit is None else known.usd_per_unit
            parts.append(f"${rate}/{known.unit.upper()}")
        print(*parts, sep="  ")
    _print_read_time(overview.observed_at)


@provider_app.command("set")
@kind(Kind.ask)
def provider_set(
    name: str,
    kind: Annotated[ProviderKind, typer.Option(help="which provider this is")],
    storage: Annotated[str, typer.Option(help="the storage new pools on this provider use")],
    registry: Annotated[
        str, typer.Option(help="the provider's id for the credential that pulls private images")
    ] = "",
    usd_per_unit: Annotated[
        str | None,
        typer.Option(
            help="USD per provider billing unit (for credit-metered providers like colab)"
        ),
    ] = None,
) -> None:
    """Record or replace an account that supplies machines. No secret is stored."""
    from pydantic import ValidationError

    from etude.launch.records import Provider

    try:
        account = Provider.model_validate(
            {
                "name": name,
                "kind": kind,
                "registry": registry,
                "storage": storage,
                "usd_per_unit": usd_per_unit,
            }
        )
    except ValidationError as error:
        raise typer.BadParameter(error.errors()[0]["msg"].removeprefix("Value error, ")) from None
    _server().set_provider(account)
    providers()


@app.command()
@kind(Kind.read)
def storages() -> None:
    """List the places in buckets where records are kept."""
    overview = _server().overview()
    for place in overview.storages:
        print(place.name, place.uri, place.region or "-", sep="  ")
    _print_read_time(overview.observed_at)


@storage_app.command("add")
@kind(Kind.ask)
def storage_add(
    name: str,
    bucket: Annotated[str, typer.Option(help="the bucket's name")],
    prefix: Annotated[str, typer.Option(help="the folder in that bucket to use")],
    provider: Annotated[
        Literal["s3", "r2"],
        typer.Option(help="s3, your AWS login; or r2, account and keys from R2_*"),
    ],
    region: Annotated[str | None, typer.Option(help="an S3 bucket's region")] = None,
) -> None:
    """Add a place in a bucket for records. It cannot be changed afterwards."""
    from pydantic import ValidationError

    from etude.launch.records import Storage

    try:
        place = Storage(name=name, bucket=bucket, prefix=prefix, provider=provider, region=region)
    except ValidationError as error:
        raise typer.BadParameter(error.errors()[0]["msg"].removeprefix("Value error, ")) from None
    _server().add_storage(place)
    storages()


StartupSeconds = Annotated[float, typer.Option(min=0, help="startup allowance; 0 disables it")]
RentalStartupSeconds = Annotated[
    float,
    typer.Option(
        min=0,
        help="paid startup reserve and cutoff for an unstarted machine; 0 reserves the "
        "provider's usual boot time and ends an unstarted machine only at its rental deadline",
    ),
]
DeliverySeconds = Annotated[
    float, typer.Option(min=0, help="final delivery allowance; 0 disables it")
]
LogSeconds = Annotated[float, typer.Option(min=0, help="log publication allowance; 0 disables it")]
UsableVRAM = Annotated[float | None, typer.Option(min=0, help="usable GPU memory in GiB")]
UsableRAM = Annotated[float | None, typer.Option(min=0, help="usable host memory in GiB")]
UsableCPUs = Annotated[int | None, typer.Option(min=1, help="usable virtual CPUs")]


@pool_app.command("add")
@kind(Kind.ask)
def pool_add(
    name: str,
    startup_seconds: StartupSeconds = 0,
    delivery_seconds: DeliverySeconds = 0,
    log_seconds: LogSeconds = 0,
    usable_vram_gb: UsableVRAM = None,
    usable_ram_gb: UsableRAM = None,
    usable_vcpus: UsableCPUs = None,
    storage: Annotated[
        str | None, typer.Option(help="the storage its runs keep checkpoints and outputs in")
    ] = None,
) -> None:
    """Add a pool: a named set of machines you own that runs are sent to."""
    from etude.launch.records import Capacity, Pool

    _server().add_pool(
        Pool(
            name=name,
            storage=storage,
            startup_seconds=startup_seconds or None,
            delivery_seconds=delivery_seconds or None,
            log_seconds=log_seconds or None,
            capacity=(
                Capacity(vram_gb=usable_vram_gb, ram_gb=usable_ram_gb, vcpus=usable_vcpus)
                if any(n is not None for n in (usable_vram_gb, usable_ram_gb, usable_vcpus))
                else None
            ),
        )
    )
    pools()


@pool_app.command("startup")
@kind(Kind.ask)
def pool_startup(name: str, seconds: StartupSeconds = 0) -> None:
    """Change the startup allowance for a pool's future sessions."""
    _server().set_startup(name, seconds or None)
    pools()


@ondemand_app.command("add")
@kind(Kind.ask)
def ondemand_add(
    name: str,
    provider: Annotated[str, typer.Option(help="the account that rents its machines")],
    max: Annotated[int, typer.Option(help="how many machines it may rent at once")] = 1,
    max_usd_per_hour: Annotated[
        str | None, typer.Option(help="rent no machine that costs more than this per hour")
    ] = None,
    gpu: Annotated[
        str | None, typer.Option(help="the provider's name for the GPU; omit for CPU machines")
    ] = None,
    spot: Annotated[
        bool, typer.Option(help="rent interruptible machines at the spot price")
    ] = False,
    gpu_count: Annotated[int, typer.Option(help="GPUs per machine", min=1)] = 1,
    vcpus: Annotated[int | None, typer.Option(help="minimum virtual CPUs")] = None,
    memory_gb: Annotated[int | None, typer.Option(help="minimum memory")] = None,
    disk_gb: Annotated[int | None, typer.Option(help="disk size")] = None,
    image: Annotated[
        str | None, typer.Option(help="the image its machines boot, pinned by digest")
    ] = None,
    data_center: Annotated[
        str | None, typer.Option(help="the provider's name for the place; anywhere when omitted")
    ] = None,
    storage: Annotated[
        str | None,
        typer.Option(help="where its records go; the provider's storage when omitted"),
    ] = None,
    startup_seconds: RentalStartupSeconds = 0,
    delivery_seconds: DeliverySeconds = 0,
    log_seconds: LogSeconds = 0,
    usable_vram_gb: UsableVRAM = None,
    usable_ram_gb: UsableRAM = None,
    usable_vcpus: UsableCPUs = None,
) -> None:
    """Add an on-demand: a machine template to rent and a budget for renting it."""
    from etude.launch.records import Capacity, Image, MachineTemplate, OnDemand

    _server().add_ondemand(
        OnDemand(
            name=name,
            template=MachineTemplate(
                provider=provider,
                gpu=gpu,
                gpu_count=gpu_count,
                spot=spot,
                vcpus=vcpus,
                memory_gb=memory_gb,
                disk_gb=disk_gb,
                image=Image(requested=image, resolved=image) if image else None,
                data_center=data_center,
            ),
            max_machines=max,
            max_usd_per_hour=Decimal(max_usd_per_hour) if max_usd_per_hour else None,
            startup_seconds=startup_seconds or None,
            delivery_seconds=delivery_seconds or None,
            log_seconds=log_seconds or None,
            storage=storage,
            capacity=(
                Capacity(vram_gb=usable_vram_gb, ram_gb=usable_ram_gb, vcpus=usable_vcpus)
                if any(n is not None for n in (usable_vram_gb, usable_ram_gb, usable_vcpus))
                else None
            ),
        )
    )
    ondemands()


@ondemand_app.command("max")
@kind(Kind.ask)
def ondemand_max(name: str, maximum: int) -> None:
    """Change how many machines an on-demand may rent at once. Zero means only by hand."""
    _server().set_ondemand_max(name, maximum)
    ondemands()


@ondemand_app.command("startup")
@kind(Kind.ask)
def ondemand_startup(name: str, seconds: RentalStartupSeconds = 0) -> None:
    """Change the startup reserve and cutoff for an on-demand's future machines."""
    _server().set_startup(name, seconds or None)
    ondemands()


@ondemand_app.command("image")
@kind(Kind.wait)
def ondemand_image(
    name: str,
    image: str,
    timeout: Annotated[
        float, typer.Option(min=0, help="total seconds; 0 disables the timeout")
    ] = 0,
) -> None:
    """Resolve an image within timeout, then select it for future machines."""
    from etude.launch.provisioner.images import resolve_image
    from etude.launch.records import Image

    selected = (
        Image(requested=image, resolved=image)
        if "@sha256:" in image
        else resolve_image(image, timeout=timeout or None)
    )
    _server().set_ondemand_image(name, selected)
    print(selected.model_dump_json())


@pool_app.command("off")
@kind(Kind.ask)
def pool_off(name: str) -> None:
    """Stop sending new runs to a pool. What it holds finishes."""
    _server().turn_pool(name, off=True)
    pools()


@pool_app.command("on")
@kind(Kind.ask)
def pool_on(name: str) -> None:
    """Send new runs to a pool again."""
    _server().turn_pool(name, off=False)
    pools()


@machine_app.command("off")
@kind(Kind.ask)
def machine_off(name: str) -> None:
    """Send a joined machine no new work. What it holds finishes."""
    _server().turn_machine(name, off=True)


@machine_app.command("on")
@kind(Kind.ask)
def machine_on(name: str) -> None:
    """Send a joined machine new work again."""
    _server().turn_machine(name, off=False)


@machine_app.command("join")
@kind(Kind.wait)
def machine_join(
    name: Annotated[
        str | None,
        typer.Argument(
            help="Defaults to ETUDE_MACHINE or the hostname. A token pin takes precedence."
        ),
    ] = None,
    label: Annotated[list[str] | None, typer.Option(help="Machine label. May be repeated.")] = None,
    token: Annotated[
        str | None,
        typer.Option(envvar="ETUDE_JOIN_TOKEN", help="A one-time join token from the server."),
    ] = None,
    ephemeral: Annotated[
        bool, typer.Option(help="Join for one rental session without saving the machine key.")
    ] = False,
) -> None:
    """Join Etude Server and pull work over outbound heartbeats."""
    from etude.join import join_machine

    join_machine(name=name, labels=tuple(label or ()), token=token, ephemeral=ephemeral)


@app.command()
@kind(Kind.read)
def usage(
    run: str | None = typer.Option(None, help="Run, including its shared session traffic."),
    machine: str | None = typer.Option(None, help="Machine name."),
) -> None:
    """Read the transfer usage Etude Server retains; does not refresh remote evidence."""
    from etude.launch.client import usage as read_usage

    report = read_usage(run=run, machine=machine)
    print(report.model_dump_json())
    print(
        f"received_bytes={report.received_bytes} supplied_bytes={report.supplied_bytes} "
        f"reused_bytes={report.reused_bytes} retransferred_bytes={report.retransferred_bytes} "
        f"requests={report.requests}"
    )
    # One line per purpose, so what was reused reads apart from what was received.
    for purpose in sorted({event.purpose for event in report.events}):
        these = [event for event in report.events if event.purpose == purpose]
        received = sum(event.received_bytes for event in these)
        reused = sum(event.reused_bytes for event in these)
        print(f"{purpose}: received {received} bytes, reused {reused} bytes")
    if report.observed_at is None:
        print("no retained transfer observations")
    else:
        print(
            f"last transfer observed at {report.observed_at.astimezone(UTC):%Y-%m-%d %H:%M:%S} UTC"
        )
