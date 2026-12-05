"""The launcher's commands; `etude.cli` runs them as the `etude` command."""

from __future__ import annotations

import os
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
    from etude.launch.scheduler.loop import Scheduler

# Entry points import only the command being run (AGENTS.md): help must not load
# the scheduler, worker or tracking stack. Imports below these entries stay at top.


def default() -> Scheduler:
    from etude.launch.client import default as open_scheduler

    return open_scheduler()


def _writable() -> Scheduler:
    from etude.launch.client import writable

    return writable()


def _launcher(*, write: bool = False) -> ServerClient | Scheduler:
    """Etude Server when configured, else the launcher under ETUDE_HOME until it goes."""
    from etude.launch.client import ServerClient

    return ServerClient.configured() or (_writable() if write else default())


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
machine_app = _app(help="Add a machine you own or join it to the Etude Server.")
controller_app = _app(
    help="Show or choose the machine that holds the database, or run its loop.",
    invoke_without_command=True,
)
provider_app = _app(help="Record an account that supplies machines.")
storage_app = _app(help="Add a place in a bucket for records.")
for name, sub in (
    ("pool", pool_app),
    ("ondemand", ondemand_app),
    ("limit", limit_app),
    ("machine", machine_app),
    ("controller", controller_app),
    ("provider", provider_app),
    ("storage", storage_app),
):
    app.add_typer(sub, name=name)


@app.command()
@kind(Kind.wait)
def worker(
    directory: Annotated[Path | None, typer.Argument()] = None,
    bootstrap: str | None = None,
    root: Path = Path("/run/etude/sessions"),
    cleanup: Annotated[str | None, typer.Option(hidden=True)] = None,
) -> None:
    """Run a working session on this machine."""
    from etude.launch.worker.main import work

    if bool(directory) == bool(bootstrap):
        raise typer.BadParameter("worker needs DIRECTORY or --bootstrap URL")
    raise typer.Exit(work(directory, bootstrap, root, cleanup))


def _selected(runs: Sequence[str], experiment: str | None, job: str | None) -> list[str]:
    """Addresses of the named runs, or of the selected ones (finished too with a label)."""
    from etude.identity import run_address
    from etude.launch.client import standing

    if runs:
        return [run_address(name, experiment) for name in runs]
    done = experiment is not None or job is not None
    return [item.record.id for item in standing(experiment, job=job, done=done)]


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
    from etude.launch import remote_controller
    from etude.launch.client import ServerClient, standing
    from etude.launch.listing import show_runs

    named = [run_address(name, experiment) for name in runs]
    if server := ServerClient.configured():
        found = server.runs(experiment, job=job, runs=named, done=done)
        show_runs(found.runs, origin=server.signer.origin if linked else None)
        print(f"read at {found.observed_at.astimezone(UTC):%Y-%m-%d %H:%M:%S} UTC")
        return
    origin = remote_controller.server_url() if linked else None
    show_runs(standing(experiment, job=job, runs=named, done=done), origin=origin)
    remote_controller.show_freshness(default())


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
    from etude.launch import remote_controller

    if address := remote_controller.selected():
        args = ["status", *(runs or [])]
        if experiment is not None:
            args += ["--experiment", experiment]
        if job is not None:
            args += ["--job", job]
        raise typer.Exit(remote_controller.forward(address, args))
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
    from etude.launch.client import standing
    from etude.launch.source import checkout

    (found,) = standing(runs=_selected([run], None, None))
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
) -> None:
    """Wait until these runs finish."""
    from etude.launch.client import wait as wait_for

    ids = _selected(runs or [], experiment, job)
    wait_for(*ids)
    if ids:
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
        typer.Option(
            help="wait on machines and buckets for new evidence until complete, without scheduling"
        ),
    ] = False,
    timeout: Annotated[
        float, typer.Option(min=0, help="total seconds to --follow; 0 means no timeout")
    ] = 0,
) -> None:
    """Read retained preparation, startup, execution and cleanup evidence."""
    import time

    from etude.identity import run_address
    from etude.launch.client import ServerClient, standing
    from etude.launch.client import logs as read_logs
    from etude.launch.logs import LogCursor, render

    if machine is not None and any(value is not None for value in (run, experiment, job)):
        raise typer.BadParameter("select a machine or runs")
    if all(value is None for value in (run, machine, experiment, job)):
        raise typer.BadParameter("name --run, --machine, --experiment or --job")
    if timeout and not follow:
        raise typer.BadParameter("--timeout bounds --follow")
    runs: list[str | None] = (
        [run_address(run, experiment) if run is not None else None]
        if run is not None or machine is not None
        else [r.record.id for r in standing(experiment, job=job)]
    )
    if not follow:
        snapshots = [read_logs(run=identity, machine=machine) for identity in runs]
        sys.stdout.write("".join(render(snapshot, job_only=job_only) for snapshot in snapshots))
        if not all(snapshot.complete for snapshot in snapshots):
            print("retained evidence only; --follow collects new evidence from machines")
        return
    # Etude Server's provisioner collects evidence; following it rereads what it retained.
    collect = ServerClient.configured() is None
    cursors = {identity: LogCursor() for identity in runs}
    deadline = time.monotonic() + timeout if timeout else None
    while True:
        complete = True
        for identity in runs:
            left = None if deadline is None else deadline - time.monotonic()
            if left is not None and left <= 0:
                print("log time limit reached; incomplete")
                return
            snapshot = (
                read_logs(run=identity, machine=machine, refresh=True, timeout=left)
                if collect
                else read_logs(run=identity, machine=machine)
            )
            complete = complete and snapshot.complete
            sys.stdout.write(cursors[identity].render(snapshot, job_only=job_only))
        sys.stdout.flush()
        if complete:
            return
        if deadline is not None and time.monotonic() >= deadline:
            print("log time limit reached; incomplete")
            return
        time.sleep(1 if deadline is None else min(1, max(0, deadline - time.monotonic())))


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
    from etude.launch.client import ServerClient
    from etude.launch.listing import show_machines

    launcher = _launcher()
    limit = Decimal(max_usd) if max_usd else None
    if isinstance(launcher, ServerClient):
        asked = launcher.rent(ondemand, hours, limit)
        print(
            f"asked to rent from {ondemand} for {hours:g} hours: {asked.id}\n"
            "the provisioner rents it on its next pass; etude ondemands shows if it cannot"
        )
        return
    launcher.rent(ondemand, hours, limit)
    show_machines(launcher.machine_statuses())


@app.command()
@kind(Kind.ask)
def terminate(
    machine: Annotated[str, typer.Argument(help="rented machine to delete")],
) -> None:
    """End a rented machine's window now. Refused while a run is on it."""
    _launcher().terminate(machine)
    machines()


@app.command()
@kind(Kind.read)
def pools() -> None:
    """List pools: the machines you own in each, and the default."""
    from etude.launch.client import ServerClient
    from etude.launch.listing import show_pools

    launcher = _launcher()
    if isinstance(launcher, ServerClient):
        overview = launcher.overview()
        show_pools(overview.pools, overview.machines, overview.default_target)
    else:
        show_pools(launcher.pools(), launcher.machine_statuses(), launcher.default_target())


@app.command()
@kind(Kind.read)
def ondemands() -> None:
    """List on-demands: what each rents, its budget and its machines now."""
    from etude.launch.client import ServerClient
    from etude.launch.listing import show_ondemands

    launcher = _launcher()
    if isinstance(launcher, ServerClient):
        # Web holds no provider driver, so it cannot say what ends a rental.
        overview = launcher.overview()
        show_ondemands(
            overview.ondemands,
            overview.machines,
            overview.default_target,
            {},
            overview.rental_requests,
        )
    else:
        demands = launcher.ondemands()
        show_ondemands(
            demands,
            launcher.machine_statuses(),
            launcher.default_target(),
            {each.name: launcher.safeguards(each.name) for each in demands},
            (),
        )


@app.command()
@kind(Kind.read)
def limits() -> None:
    """List experiment spending limits and committed totals from the database."""
    from etude.launch import remote_controller
    from etude.launch.client import ServerClient

    launcher = _launcher()
    for limit in launcher.limits():
        print(f"{limit.experiment}  {limit.format_committed(show_limit=True)}")
    if not isinstance(launcher, ServerClient):
        remote_controller.show_freshness(launcher)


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
    limit = _launcher(write=True).set_limit(experiment, amount)
    print(f"{experiment}  limited to {limit.format_usd(limit.max_usd)}; {limit.format_committed()}")


@limit_app.command("unset")
@kind(Kind.ask)
def limit_unset(experiment: Annotated[str, typer.Argument(help="the experiment label")]) -> None:
    """Remove the stored spending limit for an experiment label."""
    _launcher().unset_limit(experiment)
    print(f"{experiment}  no spending limit")


@app.command()
@kind(Kind.wait)
def availability(
    ondemand: Annotated[str, typer.Argument(help="the on-demand to ask about")],
    timeout: Annotated[
        float, typer.Option(min=0, help="total seconds; 0 disables the timeout")
    ] = 0,
) -> None:
    """Say what an on-demand would rent now, and at what price. Rents nothing.

    Etude Server answers from its provisioner's last offer; without one this asks the provider.
    """
    from etude.launch.client import ServerClient
    from etude.launch.listing import show_availability

    if server := ServerClient.configured():
        show_availability(server.availability(ondemand))
    else:
        show_availability(default().availability(ondemand, timeout=timeout or None))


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
    from etude.launch.client import ServerClient
    from etude.launch.records import Target

    if pool is None and rent is None:
        raise LauncherError("a default needs a pool, an on-demand or both")
    launcher = _launcher()
    if isinstance(launcher, ServerClient):
        launcher.set_default(Target(pool=pool, rent=rent))
        chosen = launcher.overview().default_target
    else:
        launcher.set_default(pool, rent=rent)
        chosen = launcher.default_target()
    print("default:", f"pool {chosen.pool or 'none'},", f"rent {chosen.rent or 'none'}")


@app.command()
@kind(Kind.read)
def machines(
    all: Annotated[
        bool, typer.Option(help="include rented machines whose window has ended")
    ] = False,
) -> None:
    """List machines: added ones, and rented ones with their window and cost."""
    from etude.launch.client import ServerClient
    from etude.launch.listing import show_machines

    launcher = _launcher()
    if isinstance(launcher, ServerClient):
        show_machines(launcher.machines(ended=all).machines)
    else:
        show_machines(launcher.machine_statuses(ended=all))


@app.command()
@kind(Kind.read)
def providers() -> None:
    """List the accounts that supply machines."""
    from etude.launch.client import ServerClient

    launcher = _launcher()
    known_providers = (
        launcher.overview().providers
        if isinstance(launcher, ServerClient)
        else launcher.providers()
    )
    for known in known_providers:
        parts = [known.name, known.kind, f"storage {known.storage}"]
        if known.unit != "usd":
            rate = Decimal(0) if known.usd_per_unit is None else known.usd_per_unit
            parts.append(f"${rate}/{known.unit.upper()}")
        print(*parts, sep="  ")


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
    _launcher(write=True).set_provider(account)
    providers()


@app.command()
@kind(Kind.read)
def storages() -> None:
    """List the places in buckets where records are kept."""
    from etude.launch.client import ServerClient

    launcher = _launcher()
    places = (
        launcher.overview().storages if isinstance(launcher, ServerClient) else launcher.storages()
    )
    for place in places:
        print(place.name, place.uri, place.region or "-", sep="  ")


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
    _launcher(write=True).add_storage(place)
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
Slots = Annotated[
    int, typer.Option(min=1, help="runs at once on each machine, sharing its GPUs and CPUs")
]


@pool_app.command("add")
@kind(Kind.ask)
def pool_add(
    name: str,
    startup_seconds: StartupSeconds = 0,
    delivery_seconds: DeliverySeconds = 0,
    log_seconds: LogSeconds = 0,
    slots: Slots = 1,
    storage: Annotated[
        str | None, typer.Option(help="the storage its runs keep checkpoints and outputs in")
    ] = None,
) -> None:
    """Add a pool: a named set of machines you own that runs are sent to."""
    from etude.launch.records import Pool

    _launcher(write=True).add_pool(
        Pool(
            name=name,
            storage=storage,
            startup_seconds=startup_seconds or None,
            delivery_seconds=delivery_seconds or None,
            log_seconds=log_seconds or None,
            slots=slots,
        )
    )
    pools()


@pool_app.command("startup")
@kind(Kind.ask)
def pool_startup(name: str, seconds: StartupSeconds = 0) -> None:
    """Change the startup allowance for a pool's future sessions."""
    _launcher().set_startup(name, seconds or None)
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
    slots: Slots = 1,
) -> None:
    """Add an on-demand: a machine template to rent and a budget for renting it."""
    from etude.launch.records import Image, MachineTemplate, OnDemand

    _launcher(write=True).add_ondemand(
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
            slots=slots,
        )
    )
    ondemands()


@ondemand_app.command("max")
@kind(Kind.ask)
def ondemand_max(name: str, maximum: int) -> None:
    """Change how many machines an on-demand may rent at once. Zero means only by hand."""
    _launcher().set_ondemand_max(name, maximum)
    ondemands()


@ondemand_app.command("startup")
@kind(Kind.ask)
def ondemand_startup(name: str, seconds: RentalStartupSeconds = 0) -> None:
    """Change the startup reserve and cutoff for an on-demand's future machines."""
    _launcher().set_startup(name, seconds or None)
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
    _launcher().set_ondemand_image(name, selected)
    print(selected.model_dump_json())


@pool_app.command("off")
@kind(Kind.ask)
def pool_off(name: str) -> None:
    """Stop sending new runs to a pool. What it holds finishes."""
    _launcher().turn_pool(name, off=True)
    pools()


@pool_app.command("on")
@kind(Kind.ask)
def pool_on(name: str) -> None:
    """Send new runs to a pool again."""
    _launcher().turn_pool(name, off=False)
    pools()


@machine_app.command("add")
@kind(Kind.ask)
def machine_add(
    name: str,
    address: Annotated[str, typer.Argument(help="anything your ssh accepts, such as user@host")],
    storage: Annotated[
        str | None, typer.Option(help="keep its records in this storage, not on its disk")
    ] = None,
    pool: Annotated[
        str | None,
        typer.Option(help="an existing pool to add it to; a pool of its own when omitted"),
    ] = None,
    cost_usd: Annotated[str, typer.Option(help="what it cost you, already committed")] = "0",
    expires_at: Annotated[
        datetime | None,
        typer.Option(help="when it stops being yours, in UTC; never when omitted"),
    ] = None,
) -> None:
    """Add a machine you own, reached by SSH."""
    _writable().add_machine(
        name,
        address,
        pool=pool,
        storage=storage,
        cost_usd=Decimal(cost_usd),
        expires_at=None if expires_at is None else expires_at.replace(tzinfo=UTC),
    )
    pools()


@machine_app.command("off")
@kind(Kind.ask)
def machine_off(name: str) -> None:
    """Send a joined machine no new work. What it holds finishes."""
    from etude.launch.client import server

    server().turn_machine(name, off=True)


@machine_app.command("on")
@kind(Kind.ask)
def machine_on(name: str) -> None:
    """Send a joined machine new work again."""
    from etude.launch.client import server

    server().turn_machine(name, off=False)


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
        str | None, typer.Option(help="A one-time join token from the server.")
    ] = None,
) -> None:
    """Join the Etude Server from a machine you own and send heartbeats."""
    from etude.join import join_machine

    join_machine(name=name, labels=tuple(label or ()), token=token)


@controller_app.callback()
@kind(Kind.read)
def controller_show(ctx: typer.Context) -> None:
    """Show which machine holds the database, its schema and its last loop time."""
    if ctx.invoked_subcommand is not None:
        return
    from etude.home import home
    from etude.launch.database import inspect
    from etude.launch.remote_controller import retained_scheduler, show_freshness

    if not os.environ.get("ETUDE_CONTROLLER_LOCAL"):
        print("controller: this machine")
    state = inspect(home())
    if state.pending or state.problem:
        show_freshness()
    else:
        with retained_scheduler() as scheduler:
            show_freshness(scheduler)
    print(f"database {state.path}")
    print("applied: " + (", ".join(state.applied) or "none"))
    print("pending: " + (", ".join(state.pending) or "none"))
    if state.problem:
        print(state.problem)
    elif state.pending:
        print("run etude controller upgrade")
    else:
        print("compatible")


@controller_app.command("set")
@kind(Kind.ask)
def controller_set(
    address: str,
    startup_seconds: Annotated[
        float, typer.Option(min=0, help="install allowance; 0 disables it")
    ] = 0,
) -> None:
    """Select another machine as the controller over SSH."""
    from etude.launch import remote_controller

    remote_controller.set_address(address, startup_seconds=startup_seconds or None)
    print("controller: " + address)


@controller_app.command("unset")
@kind(Kind.ask)
def controller_unset() -> None:
    """Use this machine's own database again."""
    from etude.launch.remote_controller import unset

    unset()
    print("controller: this machine")


@controller_app.command("run")
@kind(Kind.wait)
def controller_run() -> None:
    """Keep matching waiting runs to machines on the controller until stopped."""
    from etude.launch.remote_controller import loop

    loop(_writable())


@app.command()
@kind(Kind.read)
def usage(
    run: str | None = typer.Option(None, help="Run, including its shared session traffic."),
    machine: str | None = typer.Option(None, help="Machine name."),
) -> None:
    """Read retained transfer usage offline; does not refresh remote evidence."""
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


@controller_app.command("upgrade")
@kind(Kind.wait)
def controller_upgrade(
    timeout: Annotated[
        float | None, typer.Option(help="total upgrade allowance in seconds")
    ] = None,
    development: Annotated[
        bool, typer.Option(help="unmerged SQL in an empty fixture home only")
    ] = False,
) -> None:
    """Explicitly initialize or upgrade the controller's database."""
    from etude.home import home
    from etude.launch.database import upgrade

    result = upgrade(home(), timeout=timeout, development=development)
    print(f"database {result.path}")
    print("applied: " + (", ".join(result.applied) or "none"))
    for backup in result.backups:
        print(f"recovery snapshot: {backup}")
    for exported in result.exports:
        print(f"retired facts: {exported}")
    if result.required:
        print("requires build containing: " + ", ".join(result.required))
    if result.floor:
        print(f"reader floor: etude >= {result.floor}")
