"""The `etude` command: launcher and tracking commands, and an experiment's report.

Each half registers its own commands (`etude.launch.cli`, `etude.train.cli`);
this module joins them, adds `etude report` (`etude.page`), which draws
training and evaluation together, sends launcher commands to a chosen
controller, and turns expected failures into one line on stderr.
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
publish_app = launch_cli._app(
    help="Publish immutable checkpoints to Hugging Face Hub or object storage."
)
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


def _submit(
    ctx: typer.Context,
    file: Path | None,
    pool: str | None,
    rent: str | None,
    help: bool,
    *,
    queued: bool,
    smoke: bool,
    quote: bool = False,
    experiment: str | None = None,
    resume: bool = False,
    job: str | None = None,
    seed: int | None = None,
    until: str | None = None,
    source: str | None = None,
    retry_failed: bool = False,
) -> None:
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
            queued=queued,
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
# `launch` and `queue` take the same experiment options.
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
    open_: Annotated[bool, typer.Option("--open", help="show the report in the browser")] = False,
    help: FileHelp = False,
) -> None:
    """Train, evaluate and write the report here or on another machine."""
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
            open_=open_,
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
@kind(Kind.wait)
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
    """Queue a file's runs and get the machines to start them now, or fail and queue nothing."""
    _submit(
        ctx,
        file,
        pool,
        rent,
        help,
        queued=False,
        smoke=smoke,
        quote=quote,
        experiment=experiment,
        job=job,
        seed=seed,
        resume=resume,
        until=until,
        source=source,
        retry_failed=retry_failed,
    )


@app.command(
    context_settings={"allow_extra_args": True, "ignore_unknown_options": True},
    add_help_option=False,
)
@kind(Kind.ask)
def queue(
    ctx: typer.Context,
    file: FileArgument = None,
    pool: PoolOption = None,
    rent: RentOption = None,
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
    """Add a file's runs to the queue. They start when a machine has room or can be rented."""
    _submit(
        ctx,
        file,
        pool,
        rent,
        help,
        queued=True,
        smoke=smoke,
        experiment=experiment,
        job=job,
        seed=seed,
        resume=resume,
        until=until,
        source=source,
        retry_failed=retry_failed,
    )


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


@server_app.command("run")
@kind(Kind.wait)
def server_run(
    database_url: Annotated[str | None, typer.Option(help="Postgres URL")] = None,
    host: Annotated[str, typer.Option(help="the address to bind")] = "127.0.0.1",
    port: Annotated[int, typer.Option(min=0, max=65535)] = 8765,
    request_timeout: Annotated[float, typer.Option(help="socket idle and body read seconds")] = 10,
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
        ServerStore.open(database_url) as store,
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


push_app = launch_cli._app(help="Send an experiment declaration or recover one run's evidence.")
app.add_typer(push_app, name="push")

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


@push_app.command("run")
@kind(Kind.wait)
def push_run(
    run: Annotated[
        str | None, typer.Argument(help="run address in this controller's database")
    ] = None,
    root: Annotated[str | None, typer.Option(help="one run's directory or bucket URI")] = None,
    timeout: Annotated[float | None, typer.Option(min=0, help="wait allowance in seconds")] = None,
) -> None:
    """Recover one run's retained evidence from this controller or storage."""
    # Entry points load only the command being run.
    from etude.push import configured_origin, print_server
    from etude.recovery import push_run as send

    uid = send(run, root=root, timeout=timeout)
    print_server(uid, origin=configured_origin())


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
    """Re-encrypt active issuer keys with the first configured encryption key."""
    # Entry points load only the command being run.
    from etude.server.keys import rewrap_keys

    count = rewrap_keys(database_url)
    print(f"Rewrapped {count} active issuer {'key' if count == 1 else 'keys'}.")


key_app = launch_cli._app(help="Create, revoke or list issuer keys.")
server_app.add_typer(key_app, name="key")


@key_app.command("create")
@kind(Kind.wait)
def key_create(
    owner: Annotated[str, typer.Option(help="who the runs belong to across keys")],
    role: Annotated[Literal["operator", "machine"], typer.Option(help="issuer role")] = "operator",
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
    path: Annotated[
        Path | None,
        typer.Argument(
            help="an experiment's Python file, named for the experiment, or a folder: every "
            "experiment file in it, with an index; omit when --experiment names a stored experiment"
        ),
    ] = None,
    experiment: Annotated[
        str | None, typer.Option(help="override the file’s experiment name, or report by name")
    ] = None,
    source: SourceOption = None,
    out: Annotated[
        Path | None,
        typer.Option(
            help="the folder to write to; default: SOURCE/reports, or ./reports for a bucket"
        ),
    ] = None,
    open_: Annotated[bool, typer.Option("--open", help="show it in the browser")] = False,
    watch: Annotated[
        float | None,
        typer.Option(
            min=0.1,
            help="rewrite it every SECONDS, and reload the open page",
        ),
    ] = None,
) -> None:
    """Draw an experiment's evals, perf and ML details as one HTML page, from its runs' files.

    The page follows the file's report(), or the default report without one. Given a folder,
    it draws every experiment file in it (a .py file defining eval_jobs(state) or report()) and an
    index of them all: their runs, latest checkpoints and scores, and evaluation progress.
    """
    # The report reads runs and, once the experiment has eval runs or eval_jobs(), evaluations.
    import time
    import webbrowser

    from etude.page import Page, Pages, index, render, render_index, target, write
    from etude.reconciler.source import open_source

    if path is None and experiment is None:
        raise typer.BadParameter("give PATH or --experiment NAME")
    if experiment is not None and path is not None and path.is_dir():
        raise ValueError("--experiment needs one Python file or no path")
    storage = open_source(source)
    shown: object = None
    pages = Pages(storage)
    try:
        while True:
            current: Page | dict[Path, Page | str] | None
            if path is not None and path.is_dir():
                current = pages.build_each(path)
            else:
                try:
                    current = pages.build(path, experiment=experiment)
                except ValueError:
                    if watch is None:
                        raise
                    current = None  # Watching waits for the experiment's first run.
            if current is not None and current != shown:
                if isinstance(current, Page):
                    written = write(
                        render(current, refresh=watch), target(storage, current.experiment, out)
                    )
                else:
                    if "index" in {file.stem for file in current}:
                        raise EtudeError("experiment_named_index", 409)
                    for file, built in current.items():
                        if isinstance(built, Page):
                            write(render(built, refresh=watch), target(storage, file.stem, out))
                    found = index(storage, current)
                    written = write(
                        render_index(found, refresh=watch), target(storage, "index", out)
                    )
                if shown is None:
                    print(written, flush=True)
                    if open_:
                        webbrowser.open(written.resolve().as_uri())
                shown = current
            if watch is None:
                break
            time.sleep(watch)
    except KeyboardInterrupt:
        pass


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
            help="where the parents' tracked folders are: a bucket URI, stored storage name or "
            "runs directory; default: where runs are written on this computer, else the "
            "machine that last ran the parent"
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
    import tempfile
    from contextlib import ExitStack

    from etude.carriage import put_back
    from etude.identity import run_address
    from etude.jobs import continue_from, continued_config
    from etude.launch.listing import show_runs
    from etude.push import configured_origin
    from etude.reconciler.source import open_source
    from etude.run import RunListing
    from etude.storage import DirectoryStorage

    scheduler = launch_cli.default()
    try:
        parent = scheduler.record(run_address(run, experiment))
    except LauncherError as error:
        raise LauncherError(f"{error}; a changed config needs a new --experiment") from error
    name = parent.id.rsplit("/", 1)[-1]
    listing = RunListing.read(open_source(source), run=name)
    with ExitStack() as relay:
        if source is None and not any(
            item.file.id == parent.id
            and (parent.uid is None or item.file.uid in (None, parent.uid))
            for item in listing.declarations
        ):
            # A parent on another owned host can supply its own records.
            if files := scheduler.held(parent.id):
                relayed = relay.enter_context(tempfile.TemporaryDirectory())
                put_back(Path(relayed) / parent.id, files)
                listing = RunListing.read(DirectoryStorage(relayed), run=name)
        request = continue_from(
            parent,
            until,
            source=listing,
            ordinal=ordinal,
            config=None if config is None else continued_config(parent, config),
        )
    (child,) = scheduler.queue(request, parent.launch.pool, rent=parent.launch.rent)
    show_runs(scheduler, [child], origin=configured_origin())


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


# Each may reach a bucket, so it is a wait rather than a read.
app.command()(kind(Kind.wait)(checkpoints))
app.command()(kind(Kind.wait)(sync))


_EXPERIMENT_COMMANDS = ("check", "launch", "queue", "run", "smoke", "train", "eval")

# Commands that stay here when a controller is selected. Some submit through
# the controller themselves.
_HERE = (
    *_EXPERIMENT_COMMANDS,
    "guide",
    "server",
    "source",
    "fetch",
    "ladder",
    "entrant",
    "publish",
    "worker",
    "logs",
    "report",
    "status",
    "checkpoints",
    "sync",
    "convert-eval",
    "delete-eval-files",
)


def main(argv: Sequence[str] | None = None) -> int:
    argv = list(sys.argv[1:] if argv is None else argv)
    try:
        if (
            argv
            and argv[0] not in _HERE
            and argv[:2] not in (["push", "experiment"], ["machine", "join"])
            and not {"--help", "-h"} & set(argv)
        ):
            # Entry points import only the command being run (AGENTS.md).
            from etude.launch import remote_controller

            if argv == ["--controller-request"]:
                return remote_controller.receive(launch_cli.default)
            local = argv[:2] in (["controller", "set"], ["controller", "unset"])
            if not local and (address := remote_controller.selected()):
                if argv == ["controller"]:
                    print(f"controller: {address}", flush=True)
                return remote_controller.forward(address, argv)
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
