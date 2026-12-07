"""Register Etude's command groups and route commands to their Python operations.

Remote commands use Etude Server. Expected failures print one line on stderr.
"""

from __future__ import annotations

import os
import sys
from collections.abc import Iterator, Sequence
from inspect import getdoc
from pathlib import Path
from typing import Annotated, Literal

import typer
from typer.core import TyperGroup
from typer.exceptions import TyperException

from etude.errors import EtudeError, LauncherError, RetryRequested, sanitize
from etude.launch import cli as launch_cli
from etude.launch.commands import Kind, ProviderKind, kind
from etude.train.cli import checkpoints, sync

app = launch_cli.app
server_app = launch_cli._app(help="Run and administer the shared Postgres server.")
app.add_typer(server_app, name="server")
publish_app = launch_cli._app(help="Publish immutable checkpoints or Colab-ready report notebooks.")
app.add_typer(publish_app, name="publish")


ExperimentOption = Annotated[
    str | None, typer.Option(help="experiment label, defaulting to the file stem")
]
SourceOption = Annotated[
    str | None, typer.Option(help="a bucket URI, stored storage name or runs directory")
]
FileHelp = Annotated[
    bool, typer.Option("--help", "-h", help="show these options, then the file's own parameters")
]


def _experiment_file(ctx: typer.Context, file: Path | None, help: bool = False) -> Path:
    if file is not None and (file.suffix != ".py" or not file.is_file()):
        raise typer.BadParameter(
            f"{file}: expected an existing Python (.py) file", param_hint="FILE"
        )
    if help:
        print(ctx.get_help())
    if file is None:
        if help:
            raise typer.Exit()
        raise typer.BadParameter("a Python experiment FILE is required", param_hint="FILE")
    return file


def _training_file(ctx: typer.Context, file: Path | None, help: bool) -> Path:
    file = _experiment_file(ctx, file, help)
    if help:
        # File help loads the declaration parser without starting the command.
        from etude.reconciler.declarations import show_training_options

        show_training_options(file)
        raise typer.Exit()
    return file


@app.command(
    "check",
    context_settings={"allow_extra_args": True, "ignore_unknown_options": True},
    add_help_option=False,
)
@kind(Kind.read)
def check_experiment(
    ctx: typer.Context,
    file: Annotated[Path | None, typer.Argument(help="the experiment's Python file")] = None,
    experiment: ExperimentOption = None,
    source: Annotated[str | None, typer.Option(help="local runs directory")] = None,
    format: Annotated[Literal["text", "json"], typer.Option(help="output format")] = "text",
    help: FileHelp = False,
) -> None:
    """Validate an experiment file offline before launching it."""
    file = _training_file(ctx, file, help)
    # Entry points load only the command being run.
    from etude.reconciler.check import show_check

    directory = None
    if source is not None:
        import shlex

        from etude.reconciler.source import open_directory

        storage = open_directory(source)
        if storage is None:
            command = shlex.join(["etude", "run", str(file), "--gpu", "NAME", "--quote"])
            raise typer.BadParameter(
                f"expected a local directory. Use {command} for bucket storage.",
                param_hint="--source",
            )
        if not storage.root.is_dir():
            raise typer.BadParameter(
                f"{source}: expected an existing directory", param_hint="--source"
            )
        directory = storage.root
    raise typer.Exit(
        show_check(file, ctx.args, experiment=experiment, source=directory, format=format)
    )


@app.command()
@kind(Kind.read)
def guide(ctx: typer.Context) -> None:
    """Print the experiment workflow, conventions and command list offline."""
    document = Path(__file__).with_name("guide.md").read_text(encoding="utf-8")
    root = ctx.find_root()
    assert isinstance(root.command, TyperGroup)
    commands = "\n".join(_guide_commands(root.command, root.command_path))
    typer.echo(f"{document.rstrip()}\n\n## Commands\n\n{commands}")


def _guide_commands(group: TyperGroup, prefix: str) -> Iterator[str]:
    for name, command in sorted(group.commands.items()):
        if command.hidden:
            continue
        path = f"{prefix} {name}"
        callback = command.callback
        subgroup = command if isinstance(command, TyperGroup) else None
        if callback is not None and (subgroup is None or subgroup.invoke_without_command):
            command_kind = getattr(callback, "command_kind", None)
            if not isinstance(command_kind, Kind):
                raise RuntimeError(f"{path} has no command kind")
            help_text = getdoc(callback) if subgroup is not None else command.help
            first_line = (help_text or "").partition("\n")[0]
            yield f"- `{path}` ({command_kind}) {first_line}"
        if subgroup is not None:
            yield from _guide_commands(subgroup, path)


@app.command(
    "train",
    context_settings={"allow_extra_args": True, "ignore_unknown_options": True},
    add_help_option=False,
)
@kind(Kind.wait)
def train_recipe(
    ctx: typer.Context,
    file: Annotated[
        Path | None, typer.Argument(help="a Python file defining train(config) or training_jobs()")
    ] = None,
    config: Annotated[
        str | None, typer.Option(help="JSON config fields; omitted on resume keeps stored config")
    ] = None,
    seed: Annotated[int | None, typer.Option(help="the run's seed")] = None,
    job: Annotated[str | None, typer.Option(help="select a job defined in training_jobs()")] = None,
    experiment: ExperimentOption = None,
    source: Annotated[str | None, typer.Option(help="the local runs directory")] = None,
    resume: Annotated[
        bool, typer.Option(help="resume the selected runs on current source")
    ] = False,
    until: Annotated[str | None, typer.Option(help="absolute target, such as updates=2000")] = None,
    seconds: Annotated[
        float | None, typer.Option(help="execution allowance before a saved stop")
    ] = None,
    json_output: Annotated[bool, typer.Option("--json", help="print a JSON result")] = False,
    help: FileHelp = False,
) -> None:
    """Train a recipe on this computer; 0 finished, 75 stopped, other failed."""
    file = _training_file(ctx, file, help)
    # Entry points load only the command being run.
    from etude.reconciler.local import train, training_source
    from etude.spec import Until

    target = Until.model_validate(until) if until is not None else None
    raise typer.Exit(
        train(
            file,
            config=config,
            seed=seed,
            job=job,
            experiment=experiment,
            resume=resume,
            until=target,
            seconds=seconds,
            json_output=json_output,
            given=ctx.args,
            directory=training_source(source).root if source is not None else None,
        )
    )


def _reject_max_usd(file: Path | None, args: Sequence[str]) -> None:
    # Click can bind an unknown option before FILE to the positional argument.
    if any(arg.partition("=")[0] == "--max-usd" for arg in (str(file), *args)):
        raise LauncherError(
            "experiment spending limits are stored; run `etude limit set EXPERIMENT --max-usd D`"
        )


FileArgument = Annotated[
    Path | None,
    typer.Argument(help="a Python experiment file defining training_jobs() or eval_jobs(state)"),
]
PoolOption = Annotated[
    str | None,
    typer.Option(help="the pool of machines you own to use; the default when neither is named"),
]
RentOption = Annotated[
    str | None,
    typer.Option(help="the on-demand to rent from, after the pool's free machines"),
]
SmokeOption = Annotated[
    bool,
    typer.Option(
        help="smoke the file here first, as etude smoke does, and submit nothing if it fails"
    ),
]
JobOption = Annotated[str | None, typer.Option(help="select a declared job")]
SeedOption = Annotated[int | None, typer.Option(help="select a declared seed")]
ResumeOption = Annotated[bool, typer.Option(help="resume the selected run on current source")]
UntilOption = Annotated[str | None, typer.Option(help="absolute target for the resumed run")]
RetryFailedOption = Annotated[bool, typer.Option(help="retry failed eval matches")]


@app.command(
    "run",
    context_settings={"allow_extra_args": True, "ignore_unknown_options": True},
    add_help_option=False,
)
@kind(Kind.wait)
def run_experiment(
    ctx: typer.Context,
    file: FileArgument = None,
    pool: PoolOption = None,
    rent: RentOption = None,
    source: SourceOption = None,
    gpu: Annotated[str | None, typer.Option(help="rent a GPU of this model")] = None,
    spot: Annotated[bool, typer.Option(help="rent interruptible capacity")] = False,
    provider: Annotated[
        ProviderKind | None, typer.Option(help="only consider this rental provider")
    ] = None,
    quote: Annotated[
        bool, typer.Option(help="preview experiment placement and cost without renting")
    ] = False,
    experiment: ExperimentOption = None,
    job: Annotated[str | None, typer.Option(help="select a job with --resume")] = None,
    seed: Annotated[int | None, typer.Option(help="select a seed with --resume")] = None,
    resume: Annotated[bool, typer.Option(help="resume interrupted or failed training")] = False,
    until: UntilOption = None,
    retry_failed: RetryFailedOption = False,
    detach: Annotated[bool, typer.Option(help="submit the first pass and exit")] = False,
    timeout: Annotated[float | None, typer.Option(help="stop waiting after SECONDS")] = None,
    help: FileHelp = False,
) -> None:
    """Train and evaluate here or on another machine."""
    _reject_max_usd(file, ctx.args)
    file = _training_file(ctx, file, help)
    # Entry points load only the command being run.
    from etude.reconciler.complete import complete
    from etude.spec import Until

    raise typer.Exit(
        complete(
            file,
            ctx.args,
            experiment=experiment,
            job=job,
            seed=seed,
            resume=resume,
            until=Until.parse(until) if until is not None else None,
            pool=pool,
            rent=rent,
            source=source,
            detach=detach,
            timeout=timeout,
            retry_failed=retry_failed,
            gpu=gpu,
            spot=spot,
            provider=provider,
            quote=quote,
        )
    )


@app.command(
    context_settings={"allow_extra_args": True, "ignore_unknown_options": True},
    add_help_option=False,
)
@kind(Kind.ask)
def launch(
    ctx: typer.Context,
    file: FileArgument = None,
    pool: PoolOption = None,
    rent: RentOption = None,
    quote: Annotated[
        bool, typer.Option(help="print the machines and planned rental costs; rent nothing")
    ] = False,
    smoke: SmokeOption = False,
    help: FileHelp = False,
    experiment: ExperimentOption = None,
    job: JobOption = None,
    seed: SeedOption = None,
    resume: ResumeOption = False,
    until: UntilOption = None,
    source: SourceOption = None,
    retry_failed: RetryFailedOption = False,
) -> None:
    """Queue a file's runs for the provisioner and return without waiting for capacity."""
    _reject_max_usd(file, ctx.args)
    file = _training_file(ctx, file, help)
    # Entry points load only the command being run.
    from etude.launch.target import ConfiguredTarget
    from etude.reconciler.advance import advance
    from etude.reconciler.declarations import require_training_options
    from etude.reconciler.experiment import read_experiment, require_jobs
    from etude.reconciler.source import open_source
    from etude.spec import Until

    definition = read_experiment(file, experiment=experiment)
    require_training_options(ctx.args, definition)
    require_jobs(definition)
    if until is not None and not resume:
        raise LauncherError("--until needs --resume")
    if resume and quote:
        raise LauncherError("--resume cannot be combined with --quote")
    target = ConfiguredTarget(pool=pool, rent=rent)
    storage = open_source(source, target=target)
    try:
        result = advance(
            definition,
            source=storage,
            target=target,
            quote=quote,
            smoke_file_first=smoke,
            given=ctx.args,
            job=job,
            seed=seed,
            resume=resume,
            until=None if until is None else Until.parse(until),
            retry_failed=retry_failed,
            scoped=source is None,
        )
        if not quote:
            result.require_eval_delivery()
    except KeyboardInterrupt:
        return


@app.command(
    "smoke",
    context_settings={"allow_extra_args": True, "ignore_unknown_options": True},
    add_help_option=False,
)
@kind(Kind.wait)
def smoke_experiment(
    ctx: typer.Context,
    file: FileArgument = None,
    step: Annotated[
        list[str] | None,
        typer.Option(help="smoke only this step: train, eval or report; repeat for several"),
    ] = None,
    source: Annotated[
        str | None,
        typer.Option(
            help="without --step train: the bucket URI, stored storage name or runs directory whose "
            "checkpoints eval and report read; nothing is delivered there"
        ),
    ] = None,
    keep: Annotated[
        bool, typer.Option(help="keep the temporary folder and print where it is")
    ] = False,
    help: FileHelp = False,
) -> None:
    """Run a file's training, evaluation and report in smoke form on this computer. Spends nothing."""
    file = _experiment_file(ctx, file, help)
    from typing import cast

    from etude.reconciler.declarations import show_training_options
    from etude.reconciler.smoke import STEPS, Step, smoke_file
    from etude.reconciler.source import open_source

    steps = step or list(STEPS)
    unknown = sorted(set(steps) - set(STEPS))
    if unknown:
        raise typer.BadParameter(f"--step is train, eval or report, not {', '.join(unknown)}")
    if help:
        show_training_options(file, include_training="train" in steps)
        return
    smoke_file(
        file,
        given=ctx.args,
        steps=[cast(Step, each) for each in steps],
        source=open_source(source) if source is not None else None,
        keep=keep,
    )


@server_app.command("up")
@kind(Kind.wait)
def server_up(
    database_url: Annotated[str | None, typer.Option(help="Postgres URL to migrate")] = None,
    host: Annotated[str, typer.Option(help="the address to bind")] = "127.0.0.1",
    port: Annotated[int, typer.Option(min=0, max=65535, help="0 picks a free port")] = 8765,
    owner: Annotated[str | None, typer.Option(help="admin key owner (default: OS user)")] = None,
    poll_seconds: Annotated[float, typer.Option(help="seconds between completed passes")] = 5,
    join: Annotated[bool, typer.Option("--join", help="enroll this host in pool local")] = False,
    startup_seconds: Annotated[float, typer.Option(help="seconds for child readiness")] = 30,
    shutdown_seconds: Annotated[
        float, typer.Option(help="seconds for graceful child shutdown")
    ] = 16,
) -> None:
    """Migrate Postgres and run a local Etude Server in the foreground."""
    # This command loads the optional server dependencies.
    try:
        from etude.server.up import up
    except ModuleNotFoundError as error:
        raise ValueError("install etude-sdk[server] to run the Etude Server") from error
    up(
        database_url,
        host=host,
        port=port,
        owner=owner,
        poll_seconds=poll_seconds,
        join=join,
        startup_seconds=startup_seconds,
        shutdown_seconds=shutdown_seconds,
    )


@server_app.command("run")
@kind(Kind.wait)
def server_run(
    database_url: Annotated[str | None, typer.Option(help="Postgres URL")] = None,
    host: Annotated[str, typer.Option(help="the address to bind")] = "127.0.0.1",
    port: Annotated[int, typer.Option(min=0, max=65535)] = 8765,
    request_timeout: Annotated[
        float, typer.Option(help="seconds for socket idle, body reads and control requests")
    ] = 60,
    request_limit: Annotated[int, typer.Option(min=1, help="simultaneous HTTP requests")] = 8,
    public: Annotated[
        bool,
        typer.Option(
            "--public",
            help="Serve read-only public views without machines, raw console logs, or browser report rebuilds.",
        ),
    ] = False,
) -> None:
    """Receive live run evidence and serve charts and reports."""
    # This command loads the optional server dependencies.
    from etude.push import configured_origin

    origin = configured_origin()
    public_mode = public or os.getenv("ETUDE_SERVER_PUBLIC", "").strip().lower() in (
        "1",
        "true",
        "yes",
    )
    try:
        from etude.server.http import EtudeServer, serve
        from etude.server.store import ServerStore
    except ModuleNotFoundError as error:
        raise ValueError("install etude-sdk[server] to run the Etude Server") from error

    with (
        ServerStore.open(database_url, read_only=public_mode) as store,
        EtudeServer(
            (host, port),
            store,
            origin,
            request_timeout=request_timeout,
            request_limit=request_limit,
            public=public_mode,
        ) as server,
    ):
        serve(server)


@server_app.command("provisioner")
@kind(Kind.wait)
def server_provisioner(
    database_url: Annotated[str | None, typer.Option(help="Postgres URL")] = None,
    poll_seconds: Annotated[float, typer.Option(help="seconds between completed passes")] = 5,
    transfer_retention_hours: Annotated[
        float,
        typer.Option(min=0, help="hours to keep transfers after observation and run completion"),
    ] = 720,
    once: Annotated[bool, typer.Option(help="complete one pass and exit")] = False,
) -> None:
    """Advance hosted launches and rentals and prune expired Postgres data."""
    # This command loads the optional server dependencies.
    try:
        from etude.server.provisioner import run_provisioner
    except ModuleNotFoundError as error:
        raise ValueError("install etude-sdk[server] to run the Etude Provisioner") from error

    try:
        run_provisioner(
            database_url,
            poll_seconds=poll_seconds,
            transfer_retention_hours=transfer_retention_hours,
            once=once,
        )
    except KeyboardInterrupt:
        raise typer.Exit(130) from None


@server_app.command("upgrade")
@kind(Kind.wait)
def server_upgrade(
    database_url: Annotated[str | None, typer.Option(help="Postgres URL")] = None,
) -> None:
    """Apply the Etude Server's Postgres migrations."""
    # This command loads the optional server dependencies.
    try:
        from etude.server.postgres import server_database
        from etude.server.schema import upgrade
    except ModuleNotFoundError as error:
        raise ValueError("install etude-sdk[server] to upgrade the Etude Server") from error
    with server_database(database_url, create=True) as database:
        upgrade(database.url)
    if database.created:
        print(f"created local Postgres at {database.path}")


push_app = launch_cli._app(help="Send an experiment declaration to Etude Server.")
app.add_typer(push_app, name="push")

queue_app = launch_cli._app(help="Submit, rank, and dispatch experiments on the hosted queue.")
app.add_typer(queue_app, name="queue")

inquiry_app = launch_cli._app(help="Manage research areas, inquiries, and compute/agent budgets.")
app.add_typer(inquiry_app, name="inquiry")


@queue_app.command("add")
@kind(Kind.ask)
def queue_add(
    title: Annotated[str, typer.Option(help="short title for the experiment")],
    inquiry: Annotated[str | None, typer.Option(help="research inquiry slug")] = None,
    hypothesis: Annotated[str, typer.Option(help="falsifiable claim or goal")] = "",
    ref: Annotated[str | None, typer.Option(help="runnable commit:file once code is ready")] = None,
    est_usd: Annotated[str | None, typer.Option("--est-usd", help="rough GPU cost in USD")] = None,
    rank: Annotated[int | None, typer.Option(min=1, help="optional queue rank")] = None,
    owner: Annotated[str | None, typer.Option(help="Loopflow wave or task handle")] = None,
    compute: Annotated[str | None, typer.Option(help="pool or rental target")] = None,
    experiment: Annotated[str | None, typer.Option(help="Etude experiment name")] = None,
    note: Annotated[str, typer.Option(help="context or dependency note")] = "",
    as_json: Annotated[bool, typer.Option("--json", help="print structured JSON")] = False,
) -> None:
    """Add an experiment to the hosted queue (unbuilt or runnable)."""
    # Entry points load only the command being run.
    from decimal import Decimal

    from etude.launch.client import server

    entry = server().queue_add(
        title=title,
        inquiry=inquiry,
        hypothesis=hypothesis,
        ref=ref,
        est_usd=Decimal(est_usd) if est_usd is not None else None,
        rank=rank,
        owner=owner,
        compute=compute,
        experiment=experiment,
        note=note,
    )
    if as_json:
        print(entry.model_dump_json())
    else:
        ready = "runnable" if entry.runnable else "unbuilt"
        print(f"{entry.id}  #{entry.rank}  {entry.status}  {ready}  {entry.title}")


@queue_app.command("ready")
@kind(Kind.ask)
def queue_ready(
    entry_id: Annotated[str, typer.Argument(help="queue entry id")],
    ref: Annotated[str, typer.Option(help="runnable commit:file")],
    note: Annotated[str | None, typer.Option(help="optional note")] = None,
    as_json: Annotated[bool, typer.Option("--json", help="print structured JSON")] = False,
) -> None:
    """Attach a runnable commit:file ref to a queued experiment."""
    # Entry points load only the command being run.
    from etude.launch.client import server

    entry = server().queue_update(entry_id, ref=ref, note=note)
    if as_json:
        print(entry.model_dump_json())
    else:
        print(f"{entry.id}  runnable  {entry.ref}")


@queue_app.command("move")
@kind(Kind.ask)
def queue_move(
    entry_id: Annotated[str, typer.Argument(help="queue entry id")],
    rank: Annotated[int, typer.Option(min=1, help="new 1-based queue rank")],
    note: Annotated[str | None, typer.Option(help="reason for reordering")] = None,
    as_json: Annotated[bool, typer.Option("--json", help="print structured JSON")] = False,
) -> None:
    """Reorder an experiment in the queue."""
    # Entry points load only the command being run.
    from etude.launch.client import server

    entry = server().queue_update(entry_id, rank=rank, note=note)
    if as_json:
        print(entry.model_dump_json())
    else:
        print(f"{entry.id}  #{entry.rank}  {entry.title}")


@queue_app.command("dispatch")
@kind(Kind.ask)
def queue_dispatch(
    entry_id: Annotated[str, typer.Argument(help="queue entry id")],
    pool: Annotated[str | None, typer.Option(help="owned pool name")] = None,
    rent: Annotated[str | None, typer.Option(help="cloud on-demand name")] = None,
    experiment: Annotated[str | None, typer.Option(help="Etude experiment slug")] = None,
    note: Annotated[str | None, typer.Option(help="dispatch note")] = None,
    as_json: Annotated[bool, typer.Option("--json", help="print structured JSON")] = False,
) -> None:
    """Assign a runnable queue entry to compute and mark it running."""
    # Entry points load only the command being run.
    from etude.launch.client import server

    if bool(pool) == bool(rent):
        raise ValueError("name exactly one of --pool or --rent")
    compute = f"pool:{pool}" if pool else f"rent:{rent}"
    entry = server().queue_update(
        entry_id, status="running", compute=compute, experiment=experiment, note=note
    )
    if as_json:
        print(entry.model_dump_json())
    else:
        print(f"{entry.id}  running  {entry.compute}  {entry.title}")


@queue_app.command("done")
@kind(Kind.ask)
def queue_done(
    entry_id: Annotated[str, typer.Argument(help="queue entry id")],
    experiment: Annotated[str | None, typer.Option(help="Etude experiment / report slug")] = None,
    note: Annotated[str | None, typer.Option(help="outcome note")] = None,
    as_json: Annotated[bool, typer.Option("--json", help="print structured JSON")] = False,
) -> None:
    """Mark a queue entry done."""
    # Entry points load only the command being run.
    from etude.launch.client import server

    entry = server().queue_update(entry_id, status="done", experiment=experiment, note=note)
    if as_json:
        print(entry.model_dump_json())
    else:
        print(f"{entry.id}  done  {entry.title}")


@queue_app.command("drop")
@kind(Kind.ask)
def queue_drop(
    entry_id: Annotated[str, typer.Argument(help="queue entry id")],
    note: Annotated[str | None, typer.Option(help="reason for dropping")] = None,
    as_json: Annotated[bool, typer.Option("--json", help="print structured JSON")] = False,
) -> None:
    """Drop a queue entry without running it."""
    # Entry points load only the command being run.
    from etude.launch.client import server

    entry = server().queue_update(entry_id, status="dropped", note=note)
    if as_json:
        print(entry.model_dump_json())
    else:
        print(f"{entry.id}  dropped  {entry.title}")


@queue_app.command("board")
@kind(Kind.read)
def queue_board(
    inquiry: Annotated[str | None, typer.Option(help="filter to one inquiry slug")] = None,
    status: Annotated[
        Literal["queued", "running", "done", "dropped"] | None,
        typer.Option(help="filter by status"),
    ] = None,
    runnable: Annotated[
        bool, typer.Option("--runnable", help="show only entries with a runnable ref")
    ] = False,
    as_json: Annotated[bool, typer.Option("--json", help="print structured JSON")] = False,
) -> None:
    """Show the ranked experiment queue and area budgets from Etude Server."""
    # Entry points load only the command being run.
    from etude.launch.client import server

    board = server().queue_board(inquiry=inquiry, status=status, runnable=runnable)
    if as_json:
        print(board.model_dump_json())
        return
    if not board.entries:
        print("no queued experiments")
    for entry in board.entries:
        ready = "runnable" if entry.runnable else "unbuilt"
        area = entry.inquiry or "—"
        owner = entry.owner or "—"
        print(
            f"#{entry.rank}  {entry.id}  {entry.status}  {ready}  {area}  {entry.title}  ({owner})"
        )
    launch_cli._print_read_time(board.generated_at)


@inquiry_app.command("set")
@kind(Kind.ask)
def inquiry_set(
    slug: Annotated[str, typer.Argument(help="inquiry slug")],
    title: Annotated[str, typer.Option(help="display title")],
    statement: Annotated[str, typer.Option(help="research question statement")] = "",
    parent: Annotated[str | None, typer.Option(help="broader inquiry slug")] = None,
    status: Annotated[
        Literal["active", "answered", "parked"], typer.Option(help="inquiry status")
    ] = "active",
    owner: Annotated[str | None, typer.Option(help="Loopflow wave or task handle")] = None,
    compute_usd: Annotated[
        str | None, typer.Option("--compute-usd", help="optional GPU budget cap in USD")
    ] = None,
    agent_usd: Annotated[
        str | None, typer.Option("--agent-usd", help="optional agent token budget cap in USD")
    ] = None,
    as_json: Annotated[bool, typer.Option("--json", help="print structured JSON")] = False,
) -> None:
    """Create or update a research inquiry and its compute/agent budgets."""
    # Entry points load only the command being run.
    from decimal import Decimal

    from etude.launch.client import server

    view = server().set_inquiry(
        slug,
        title=title,
        statement=statement,
        parent=parent,
        status=status,
        owner=owner,
        compute_budget_usd=Decimal(compute_usd) if compute_usd is not None else None,
        agent_budget_usd=Decimal(agent_usd) if agent_usd is not None else None,
    )
    if as_json:
        print(view.model_dump_json())
    else:
        print(f"{view.slug}  {view.status}  {view.title}")


@inquiry_app.command("list")
@kind(Kind.read)
def inquiry_list(
    as_json: Annotated[bool, typer.Option("--json", help="print structured JSON")] = False,
) -> None:
    """List research inquiries with compute and agent spend."""
    # Entry points load only the command being run.
    from etude.launch.client import server

    listed = server().inquiries()
    if as_json:
        print(listed.model_dump_json())
        return
    if not listed.inquiries:
        print("no inquiries")
    for inq in listed.inquiries:
        print(
            f"{inq.slug}  {inq.status}  gpu=${inq.compute_spent_usd:.2f}  "
            f"agent=${inq.agent_spent_usd:.2f}  {inq.title}"
        )
    launch_cli._print_read_time(listed.generated_at)


@inquiry_app.command("spend")
@kind(Kind.ask)
def inquiry_spend(
    usd: Annotated[str, typer.Option(help="agent LLM spend in USD")],
    inquiry: Annotated[str | None, typer.Option(help="inquiry slug")] = None,
    entry: Annotated[str | None, typer.Option(help="queue entry id")] = None,
    owner: Annotated[str | None, typer.Option(help="Loopflow wave or task handle")] = None,
    tokens: Annotated[int | None, typer.Option(min=0, help="token count")] = None,
    note: Annotated[str, typer.Option(help="short note")] = "",
    as_json: Annotated[bool, typer.Option("--json", help="print structured JSON")] = False,
) -> None:
    """Record agent token spend against an inquiry or queue entry."""
    # Entry points load only the command being run.
    from decimal import Decimal

    from etude.launch.client import server

    receipt = server().record_agent_spend(
        usd=Decimal(usd),
        inquiry=inquiry,
        queue_entry_id=entry,
        owner=owner,
        tokens=tokens,
        note=note,
    )
    if as_json:
        print(receipt.model_dump_json())
    else:
        print(
            f"spend#{receipt.id}  ${receipt.usd:.4f}  {receipt.inquiry or receipt.queue_entry_id or '—'}"
        )


ladder_app = launch_cli._app(help="Inspect open-invite ladder standings from retained runs.")
app.add_typer(ladder_app, name="ladder")


@ladder_app.command("standings")
@kind(Kind.read)
def ladder_standings(
    experiment: Annotated[str, typer.Argument(help="experiment name holding the ladder runs")],
    anchor: Annotated[str, typer.Option(help="anchor player key or name pinned to origin")],
    origin: Annotated[float, typer.Option(help="anchor Elo origin")] = 1000.0,
    table: Annotated[str, typer.Option(help="eval table holding match scores")] = "scores",
    value: Annotated[str, typer.Option(help="score column in [0, 1]")] = "won",
    efficiency: Annotated[str | None, typer.Option(help="optional efficiency column")] = None,
    tournament: Annotated[str | None, typer.Option(help="filter to one tournament name")] = None,
    source: SourceOption = None,
    format: Annotated[Literal["text", "json"], typer.Option(help="output format")] = "text",
) -> None:
    """Compute Bradley-Terry Elo standings from retained evaluation runs."""
    # Entry points load only the command being run.
    from etude.eval.ladder import fit_bradley_terry, outcomes_from_db

    outcomes, names = outcomes_from_db(
        experiment,
        source,
        table=table,
        score_column=value,
        efficiency_column=efficiency,
        tournament=tournament,
    )
    rating_table = fit_bradley_terry(outcomes, anchor=anchor, origin=origin, names=names)
    if format == "json":
        print(rating_table.model_dump_json(indent=2))
        return
    header = f"{'#':>2}  {'player':28}  {'elo':>6}  {'95% CI':15}  {'games':>5}"
    if any(row.efficiency is not None for row in rating_table.standings):
        header += f"  {efficiency or 'eff':>8}"
    print(header)
    for rank, row in enumerate(rating_table.standings, start=1):
        ci = f"[{row.low:.0f}, {row.high:.0f}]"
        line = f"{rank:>2}  {row.name[:28]:28}  {row.rating:6.1f}  {ci:15}  {row.games:>5}"
        if row.efficiency is not None:
            line += f"  {row.efficiency:8.1f}"
        print(line)


entrant_app = launch_cli._app(help="Validate external entrant manifests locally.")
app.add_typer(entrant_app, name="entrant")


@entrant_app.command("verify")
@kind(Kind.read)
def entrant_verify(
    manifest: Annotated[Path, typer.Argument(help="JSON entrant manifest file")],
    format: Annotated[Literal["text", "json"], typer.Option(help="output format")] = "text",
) -> None:
    """Validate an entrant manifest JSON and print its immutable execution key."""
    # Entry points load only the command being run.
    import json

    from etude.eval.records import Entrant

    entrant = Entrant.model_validate_json(manifest.read_bytes())
    if format == "json":
        print(
            json.dumps(
                {
                    "label": entrant.label,
                    "key": entrant.key,
                    "compute_class": entrant.compute_class,
                    "artifacts": len(entrant.artifacts),
                },
                indent=2,
            )
        )
        return
    print(f"{entrant.label}  {entrant.key}  class={entrant.compute_class}")


@push_app.command("experiment")
@kind(Kind.wait)
def push_experiment(
    file: Annotated[Path, typer.Argument(help="the experiment's Python file")],
    name: ExperimentOption = None,
    source: SourceOption = None,
    timeout: Annotated[float | None, typer.Option(min=0, help="wait allowance in seconds")] = None,
) -> None:
    """Capture and send an experiment declaration from this checkout."""
    # Entry points load only the command being run.
    from etude.reconciler.declarations import push_experiment as send

    experiment = send(file, name=name, source=source, timeout=timeout)
    print(f"{experiment}  pushed")


encryption_key_app = launch_cli._app(help="Generate or rotate the server's encryption key.")
server_app.add_typer(encryption_key_app, name="encryption-key")


@encryption_key_app.command("generate")
@kind(Kind.read)
def encryption_key_generate() -> None:
    """Print a fresh 256-bit key for ETUDE_SERVER_ENCRYPTION_KEY."""
    # Entry points load only the command being run.
    from etude.server.keys import generate_encryption_key

    print(generate_encryption_key())


@encryption_key_app.command("rewrap")
@kind(Kind.wait)
def encryption_key_rewrap(
    database_url: Annotated[str | None, typer.Option(help="Postgres URL")] = None,
) -> None:
    """Re-encrypt active issuer keys and open outboxes with the first configured key."""
    # Entry points load only the command being run.
    from etude.server.keys import rewrap_keys

    count = rewrap_keys(database_url)
    print(f"Rewrapped {count} active issuer {'key' if count == 1 else 'keys'}.")
    print("Rewrapped open session outboxes.")


key_app = launch_cli._app(help="Create, revoke or list issuer keys.")
server_app.add_typer(key_app, name="key")


@key_app.command("create")
@kind(Kind.wait)
def key_create(
    owner: Annotated[str, typer.Option(help="who the runs belong to across keys")],
    role: Annotated[
        Literal["admin", "member", "machine"], typer.Option(help="issuer role")
    ] = "member",
    machine: Annotated[
        str | None, typer.Option(help="the name a machine key can heartbeat")
    ] = None,
    database_url: Annotated[str | None, typer.Option(help="Postgres URL")] = None,
) -> None:
    """Create an issuer key and print its ETUDE_SERVER_KEY value once."""
    # Entry points load only the command being run.
    from etude.push import IssuerKey
    from etude.server.keys import create_key

    key = IssuerKey.generate()
    create_key(database_url, key, owner=owner, role=role, machine_name=machine)
    print(key.text())


@key_app.command("revoke")
@kind(Kind.wait)
def key_revoke(
    kid: Annotated[str, typer.Argument(help="the key id etude server key list shows")],
    database_url: Annotated[str | None, typer.Option(help="Postgres URL")] = None,
) -> None:
    """Refuse a key's grants from the next request on."""
    # Entry points load only the command being run.
    from etude.server.keys import revoke_key

    owner = revoke_key(database_url, kid)
    print(f"revoked {kid} of {owner}")


@key_app.command("list")
@kind(Kind.wait)
def key_list(
    database_url: Annotated[str | None, typer.Option(help="Postgres URL")] = None,
) -> None:
    """Show issuer keys, their owners, roles, machine pins and status."""
    # Entry points load only the command being run.
    from etude.server.keys import list_keys

    for key in list_keys(database_url):
        state = "revoked" if key.revoked_at else "active"
        print(f"{key.kid}  {key.owner}  {key.role}  {key.machine_name or '—'}  {state}")


token_app = launch_cli._app(help="Issue and list one-time machine join tokens.")
server_app.add_typer(token_app, name="token")


@token_app.command("create")
@kind(Kind.wait)
def token_create(
    owner: Annotated[str, typer.Option(help="who owns the issuer key created at join")],
    machine: Annotated[str | None, typer.Option(help="pin the token to this machine name")] = None,
    pool: Annotated[str | None, typer.Option(help="record a pool label on the token")] = None,
    hours: Annotated[float, typer.Option(help="how many hours the token can be exchanged")] = 1,
    database_url: Annotated[str | None, typer.Option(help="Postgres URL")] = None,
) -> None:
    """Create a one-time join token and print its value once."""
    # Entry points load only the command being run.
    from etude.server.keys import create_join_token

    token = create_join_token(
        database_url,
        owner=owner,
        machine_name=machine,
        pool=pool,
        hours=hours,
    )
    print(token)


@token_app.command("list")
@kind(Kind.wait)
def token_list(
    database_url: Annotated[str | None, typer.Option(help="Postgres URL")] = None,
) -> None:
    """Show join token metadata and state."""
    # Entry points load only the command being run.
    from etude.server.keys import list_join_tokens

    for token in list_join_tokens(database_url):
        state = "used" if token.used_at else "expired" if token.expired else "unused"
        print(
            f"{token.owner}  {token.machine_name or '—'}  {token.pool or '—'}  "
            f"{token.expires_at.isoformat()}  {state}"
        )


@app.command()
@kind(Kind.wait)
def report(
    file: Annotated[Path | None, typer.Argument(help="the experiment's Python file")] = None,
    experiment: ExperimentOption = None,
    source: SourceOption = None,
    out: Annotated[Path | None, typer.Option(help="the directory to write the report to")] = None,
    open_: Annotated[bool, typer.Option("--open", help="show it in the browser")] = False,
) -> None:
    """Export one HTML report from FILE, or the default report with --experiment NAME."""
    # Entry points load only the command being run.
    import webbrowser
    from tempfile import TemporaryDirectory

    from etude.page import build_page, render
    from etude.reconciler.source import open_source
    from etude.storage import DirectoryStorage

    if file is None and experiment is None:
        raise typer.BadParameter("give FILE or --experiment NAME")
    storage = open_source(source)
    if file is not None:
        # Only a file needs the authored declaration reader.
        from etude.reconciler.experiment import read_experiment
        from etude.reconciler.report import build_report_page

        page = build_report_page(storage, read_experiment(file, experiment=experiment))
    else:
        assert experiment is not None
        page = build_page(experiment, None, storage)
    directory = out or (
        storage.root / "reports" if isinstance(storage, DirectoryStorage) else Path("reports")
    )
    written = directory.absolute() / f"{page.experiment}.html"
    html = render(page)
    written.parent.mkdir(parents=True, exist_ok=True)
    # Concurrent exports can replace the same report. Publish a complete file each time.
    with TemporaryDirectory(dir=written.parent) as staging:
        ready = Path(staging) / written.name
        ready.write_text(html, encoding="utf-8")
        ready.replace(written)
    print(written, flush=True)
    if open_:
        webbrowser.open(written.resolve().as_uri())


@app.command("reports")
@kind(Kind.read)
def list_reports(
    experiment: ExperimentOption = None,
    query: Annotated[
        str | None,
        typer.Option("--query", "-q", help="match text across title, summary, tags, and revisit"),
    ] = None,
    tier: Annotated[
        str | None,
        typer.Option(help="filter by tier (milestone, digest, experiment)"),
    ] = None,
    verdict: Annotated[
        str | None,
        typer.Option(
            help="filter by verdict (open, promoted, rejected, inconclusive, kept, deferred)"
        ),
    ] = None,
    tag: Annotated[str | None, typer.Option(help="filter by tag")] = None,
    summarizes: Annotated[
        str | None,
        typer.Option(help="find digests or milestones that synthesize this experiment"),
    ] = None,
    revisit: Annotated[
        str | None,
        typer.Option(help="match text in structured revisit triggers"),
    ] = None,
    has_revisit: Annotated[
        bool,
        typer.Option("--has-revisit", help="only show reports with revisit triggers"),
    ] = False,
    written: Annotated[
        bool,
        typer.Option("--written", help="only show reports with narrative prose or a lead figure"),
    ] = False,
    server: Annotated[
        str | None,
        typer.Option(help="public Etude Server origin to query without credentials"),
    ] = None,
    json_output: Annotated[bool, typer.Option("--json", help="emit structured JSON")] = False,
) -> None:
    """Query structured reports, verdicts, tags, and revisit triggers from Etude Server."""
    # Entry points import only what this command needs (AGENTS.md).
    import urllib.error
    import urllib.request
    from urllib.parse import urlencode

    from etude.artifacts import require_https_or_loopback
    from etude.deadline import remaining
    from etude.launch.client import reports as query_signed_reports
    from etude.launch.schemas import ReportCatalog
    from etude.push import CLIENT_VERSION_HEADER, sdk_version
    from etude.tls import open_http

    if server is not None:
        fields = [
            (name, value)
            for name, value in (
                ("experiment", experiment),
                ("query", query),
                ("tier", tier),
                ("verdict", verdict),
                ("tag", tag),
                ("summarizes", summarizes),
                ("revisit", revisit),
                ("has_revisit", "1" if has_revisit else None),
                ("written", "1" if written else None),
            )
            if value is not None
        ]
        base = server.rstrip("/")
        url = f"{base}/api/public/v1/reports" + (f"?{urlencode(fields)}" if fields else "")
        require_https_or_loopback(url, code="insecure_server_url", label="Etude Server URL")
        request = urllib.request.Request(
            url,
            headers={"Accept": "application/json", CLIENT_VERSION_HEADER: sdk_version()},
            method="GET",
        )
        try:
            with open_http(request, timeout=remaining()) as response:
                catalog = ReportCatalog.model_validate_json(response.read(), extra="ignore")
        except urllib.error.HTTPError as error:
            raise EtudeError(
                "server_reports_unavailable",
                int(error.code),
                detail=f"{url} returned HTTP {error.code}",
            ) from None
        except urllib.error.URLError as error:
            raise EtudeError(
                "server_unreachable",
                503,
                detail=f"could not reach {base}: {error.reason}",
            ) from None
    else:
        catalog = query_signed_reports(
            experiment=experiment,
            query=query,
            tier=tier,
            verdict=verdict,
            tag=tag,
            summarizes=summarizes,
            revisit=revisit,
            has_revisit=has_revisit,
            written=written,
        )

    if json_output:
        print(catalog.model_dump_json())
        return
    if not catalog.reports:
        print("No matching reports.")
        launch_cli._print_read_time(catalog.generated_at)
        return
    for entry in catalog.reports:
        bits = [entry.experiment]
        if entry.tier != "experiment":
            bits.append(f"({entry.tier})")
        if entry.verdict:
            bits.append(f"[{entry.verdict}]")
        if entry.headline:
            bits.append(entry.headline)
        if entry.tags:
            bits.append("tags=" + ",".join(entry.tags))
        print("  ".join(bits))
        if entry.title != entry.experiment:
            print(f"  title:   {entry.title}")
        if entry.summary:
            print(f"  summary: {entry.summary}")
        if entry.sources:
            print(f"  synthesizes: {', '.join(entry.sources)}")
        if entry.summarized_by:
            print(f"  part of: {', '.join(entry.summarized_by)}")
        if entry.revisit:
            for trigger in entry.revisit:
                print(f"  revisit: {trigger}")
        if entry.colab_url:
            print(f"  colab:   {entry.colab_url}")
    launch_cli._print_read_time(catalog.generated_at)


@app.command("eval")
@kind(Kind.wait)
def eval_experiment(
    ctx: typer.Context,
    file: Annotated[
        Path,
        typer.Argument(
            help="a Python file defining eval_jobs(state); the experiment is named for it"
        ),
    ],
    experiment: ExperimentOption = None,
    source: SourceOption = None,
    watch: Annotated[
        float | None, typer.Option(min=1, help="pass again every SECONDS until Ctrl-C")
    ] = None,
    retry_failed: Annotated[
        bool,
        typer.Option(
            help="play again the matches that failed, rather than count them, and launch again "
            "what a failed launched pass left unplayed"
        ),
    ] = False,
) -> None:
    """Play undelivered matches from eval_jobs(state). A saved stop exits 75."""
    file = _experiment_file(ctx, file)
    # Experiments join tracking, evaluation and the launcher.
    import time

    from etude.reconciler.advance import advance
    from etude.reconciler.experiment import read_experiment, require_eval
    from etude.reconciler.source import open_source
    from etude.stopping import Stopped

    definition = read_experiment(file, experiment=experiment)
    require_eval(definition)
    storage = open_source(source)
    try:
        first = True
        while True:
            advance(
                definition,
                source=storage,
                retry_failed=retry_failed,
                scoped=source is None,
                declare_local=first,
            ).require_eval_delivery()
            first = False
            if watch is None:
                break
            time.sleep(watch)
    except Stopped as error:
        typer.echo(f"etude: {error}", err=True)
        raise typer.Exit(75) from None
    except KeyboardInterrupt:
        raise typer.Exit(130) from None


@app.command("convert-eval")
@kind(Kind.wait)
def convert_eval(
    run: Annotated[str, typer.Argument(help="the eval run, by name")],
    source: Annotated[
        str, typer.Option(help="a bucket URI, stored storage name or runs directory")
    ],
    experiment: ExperimentOption = None,
) -> None:
    """Write blocks holding an eval run's per-file records, beside them; nothing is deleted."""
    from etude.eval.convert import convert
    from etude.reconciler.source import open_source

    done = convert(run, open_source(source), experiment=experiment)
    print(
        f"{run}: {done.blocks} blocks, {done.matches} matches, {done.blobs} blobs,"
        f" replacing {done.replaced} files"
    )


@app.command("delete-eval-files")
@kind(Kind.wait)
def delete_eval_files(
    run: Annotated[str, typer.Argument(help="the eval run, by name")],
    source: Annotated[
        str, typer.Option(help="a bucket URI, stored storage name or runs directory")
    ],
    experiment: ExperimentOption = None,
) -> None:
    """Delete an eval run's per-file records that its blocks in SOURCE replace; refuses before."""
    from etude.eval.convert import delete_files
    from etude.reconciler.source import open_source

    removed = delete_files(run, open_source(source), experiment=experiment)
    print(f"{run}: deleted {removed} files")


@app.command("continue")
@kind(Kind.wait)
def continue_run(
    run: Annotated[str, typer.Option(help="a run address")],
    until: Annotated[str, typer.Option(help="how far to go, as clock=value, such as steps=63000")],
    source: Annotated[
        str | None,
        typer.Option(
            help="where to read the parent's tracked run: a bucket URI, stored storage name or "
            "runs directory; defaults to this computer's tracking directory"
        ),
    ] = None,
    ordinal: Annotated[
        int | None,
        typer.Option(
            help="choose a checkpoint; default: the parent's out, or its latest copied "
            "checkpoint when out is empty"
        ),
    ] = None,
    config: Annotated[
        str | None,
        typer.Option(help='typed config changes as a JSON object, e.g. {"rate":0.001}'),
    ] = None,
    experiment: Annotated[
        str | None, typer.Option(help="experiment label qualifying a bare run id")
    ] = None,
) -> None:
    """Go past a run's target from its out. This makes a new run with a parent."""
    # Continuation joins the launcher's runs with tracking's checkpoints.
    from etude.identity import run_address
    from etude.jobs import continue_from, continued_config
    from etude.launch.client import server
    from etude.launch.listing import show_runs
    from etude.push import configured_origin
    from etude.reconciler.source import open_source
    from etude.run import RunListing

    launcher = server()
    try:
        (found,) = launcher.standing(runs=(run_address(run, experiment),))
    except EtudeError as error:
        if error.code != "run_not_found":
            raise
        raise LauncherError(str(error), fix="a changed config needs a new --experiment") from error
    parent = found.record
    listing = RunListing.read(open_source(source), run=parent.id.rsplit("/", 1)[-1])
    request = continue_from(
        parent,
        until,
        source=listing,
        ordinal=ordinal,
        config=None if config is None else continued_config(parent, config),
    )
    children = launcher.launch(request, parent.launch.pool, rent=parent.launch.rent)
    show_runs(launcher.standing(runs=children), origin=configured_origin())


@publish_app.command("checkpoint")
@kind(Kind.wait)
def publish_checkpoint_cmd(
    source: Annotated[Path, typer.Argument(help="local checkpoint file to publish")],
    to: Annotated[
        str,
        typer.Option(
            "--to",
            help="destination URI (hf://owner/repo/path, r2://..., s3://..., or file://...)",
        ),
    ],
    name: Annotated[
        str | None, typer.Option(help="artifact name in the returned PinnedArtifact")
    ] = None,
    revision: Annotated[str, typer.Option(help="target branch for hf:// uploads")] = "main",
    message: Annotated[str | None, typer.Option(help="commit message for hf:// uploads")] = None,
    json_output: Annotated[
        bool, typer.Option("--json", help="emit the PinnedArtifact as JSON")
    ] = False,
) -> None:
    """Publish a local checkpoint file and return its content-addressed PinnedArtifact."""
    # Entry points import only what this command needs (AGENTS.md).
    from etude.publish import publish_checkpoint

    artifact = publish_checkpoint(
        source,
        to,
        name=name,
        revision=revision,
        commit_message=message,
    )
    if json_output:
        print(artifact.model_dump_json())
    else:
        print(f"uri: {artifact.uri}")
        print(f"sha256: {artifact.sha256}")
        print(f"bytes: {artifact.bytes}")


@publish_app.command("notebook")
@kind(Kind.wait)
def publish_notebook_cmd(
    ctx: typer.Context,
    file: Annotated[
        Path,
        typer.Argument(help="Python experiment file defining report()"),
    ],
    repo: Annotated[
        str,
        typer.Option("--repo", help="GitHub repository in owner/repo form"),
    ],
    branch: Annotated[str, typer.Option(help="target branch in the GitHub repository")] = "main",
    path: Annotated[
        str | None,
        typer.Option(help="path inside the repo, defaulting to EXPERIMENT.ipynb"),
    ] = None,
    experiment: ExperimentOption = None,
    server: Annotated[
        str | None,
        typer.Option(
            help="Etude Server origin embedded in generated etude.open_experiment() cells"
        ),
    ] = None,
    message: Annotated[str | None, typer.Option(help="GitHub commit message")] = None,
    json_output: Annotated[
        bool, typer.Option("--json", help="emit the PublishedNotebook receipt as JSON")
    ] = False,
) -> None:
    """Generate a Colab-ready .ipynb from report() and publish it to GitHub."""
    # Entry points import only what this command needs (AGENTS.md).
    from etude.notebook import publish_notebook
    from etude.push import configured_origin
    from etude.reconciler.experiment import read_experiment
    from etude.report import Report

    file = _experiment_file(ctx, file)
    definition = read_experiment(file, experiment=experiment)
    declared = definition.report() if definition.report is not None else Report()
    if not isinstance(declared, Report):
        raise EtudeError("invalid_report", 422, detail=f"{file}: report() must return etude.Report")
    receipt = publish_notebook(
        definition.name,
        declared,
        repo=repo,
        branch=branch,
        path=path,
        server=server or configured_origin(),
        message=message,
    )
    if json_output:
        print(receipt.model_dump_json())
    else:
        print(f"colab:  {receipt.colab_url}")
        print(f"github: {receipt.github_url}")
        print(f"sha256: {receipt.sha256}")


# Each may reach a bucket, so it is a wait rather than a read.
app.command()(kind(Kind.wait)(checkpoints))
app.command()(kind(Kind.wait)(sync))


_EXPERIMENT_COMMANDS = ("check", "launch", "run", "smoke", "train", "eval")


def main(argv: Sequence[str] | None = None) -> int:
    argv = list(sys.argv[1:] if argv is None else argv)
    try:
        result = app(args=argv, prog_name="etude", standalone_mode=False)
        return result if isinstance(result, int) else 0
    except typer.Exit as error:
        return int(error.exit_code)
    except TyperException as error:
        typer.echo(f"etude: {sanitize(error.format_message())}", err=True)
        if isinstance(error, typer.BadParameter) and not (argv and argv[0] in _EXPERIMENT_COMMANDS):
            return 1
        return error.exit_code
    except Exception as error:
        # Entry points load failure-specific dependencies only on the failing command.
        from pydantic import ValidationError

        from etude.call import validation_message
        from etude.storage_timeout import StorageUnavailable

        if isinstance(
            error,
            (
                LauncherError,
                EtudeError,
                RetryRequested,
                StorageUnavailable,
                OSError,
                ValueError,
            ),
        ):
            if isinstance(error, ValidationError):
                said = validation_message(error)
            else:
                said = str(error)
            if isinstance(error, (LauncherError, EtudeError)) and error.location is not None:
                said = f"{error.location}: {said}"
            print(f"etude: {sanitize(said)}", file=sys.stderr)
            if isinstance(error, (LauncherError, EtudeError)) and error.fix:
                fix = sanitize(error.fix).replace("\n", "\n       ")
                print(f"  fix: {fix}", file=sys.stderr)
            return 1
        raise
