"""Execute experiment files and validate their typed training and eval declarations.

The file supplies the experiment's default name and expands all declarations
before job/seed selection. An explicit experiment override wins. Explicit
RunRequests preserve their ids; Jobs expand to full experiment/job@seed addresses.
"""

from __future__ import annotations

import inspect
import os
import shlex
import sys
import typing
from collections.abc import Callable, Sequence
from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path
from typing import cast

import typer
from typer.main import get_command

from etude.deadline import limit_time
from etude.errors import EtudeError, LauncherError, display_path, explain
from etude.eval.records import TournamentRun
from etude.experiment import observe, stored_state
from etude.experiment_declaration import ExperimentDeclaration
from etude.experiment_file import git_checkout
from etude.identity import run_address
from etude.jobs import EvalJob, ExperimentState, TrainingJob, TrainingRunSummary, evaluation_group
from etude.launch.remote_controller import PythonClient, selected
from etude.page import Page, build_page
from etude.push import ExperimentCapture, ServerSigner, post_experiment
from etude.reconciler.diagnostics import declaration
from etude.reconciler.experiment import (
    EvalFunction,
    ExperimentFile,
    declared_report,
    read_experiment,
)
from etude.reconciler.source import open_source
from etude.run import RunListing, as_storage
from etude.spec import Job, RunRequest, declared_address, expand_runs
from etude.storage import Storage, default_root

__all__ = ("push_experiment",)


def read_training_jobs(
    path: Path,
    given: Sequence[str] = (),
    *,
    experiment: str | None = None,
    local: bool = False,
    state: ExperimentState | None = None,
    function: Callable[..., object] | None = None,
) -> list[RunRequest]:
    """Let Typer validate training_jobs()'s signature, then invoke it once with typed flags.

    Validate named typed jobs before qualifying them and expanding seeds.
    `local` reads declarations for training here, without rental or git requirements.
    """

    if function is None:
        function = read_experiment(path).training
    if function is None:
        raise LauncherError(
            f"{path.name}: define training_jobs() returning jobs or run requests",
            fix="def training_jobs():\n    return TrainingJob(...)",
        )
    with declaration(path, function):
        signature = inspect.signature(function)
        command = _training_command(path, function, signature)
    # Usage errors belong to the CLI. The options callback returns its typed kwargs.
    parsed = command(args=list(given), prog_name=f"{path.name} parameters", standalone_mode=False)
    arguments = cast(dict[str, object], parsed)
    params = {
        name: value
        for name, value in arguments.items()
        if isinstance(value, (str, int, float, bool))
    }
    with declaration(path, function):
        if "state" in signature.parameters:
            arguments["state"] = (
                state if state is not None else observe(default_root(), experiment or path.stem)
            )
        returned = function(**arguments)
        items = returned if isinstance(returned, (list, tuple)) else [returned]
        normalized: list[Job | RunRequest] = []
        jobs: dict[str, Job] = {}
        for each in items:
            job = _training_job(each, path, function)
            if not local:
                job.require_budget()
                require_checkout(job, function)
            if jobs.setdefault(job.name, job) != job:
                raise LauncherError(
                    f"{path.name}: jobs need distinct names",
                    fix="give each TrainingJob a different name=",
                    at=function,
                )
            if not job.name:
                raise LauncherError(
                    f"{path.name}: TrainingJob requires name=", fix='name="base"', at=function
                )
            label = experiment or job.experiment or path.stem
            named = job.model_copy(
                update={
                    "repo": str(Path(job.repo).resolve()) if job.repo else None,
                    "experiment": label,
                }
            )
            if not isinstance(each, RunRequest):
                normalized.append(named)
                continue
            seed = each.seed if each.seed is not None else named.seeds[0]
            address = (
                run_address(each.id, label)
                if each.id
                else declared_address(label, named.name, seed)
            )
            normalized.append(
                each.model_copy(
                    update={
                        "job": named,
                        "params": each.params or params,
                        "id": address,
                        "seed": seed,
                    }
                )
            )
        return expand_runs(normalized, params=params)


def show_training_options(path: Path, *, include_training: bool = True) -> None:
    """Read the file for help without running its training declaration."""
    function = read_experiment(path).training
    if function is not None and include_training:
        with declaration(path, function):
            command = _training_command(path, function, inspect.signature(function))
        command(args=["--help"], prog_name=f"{path.name} parameters", standalone_mode=False)


def _training_command(
    path: Path, function: Callable[..., object], signature: inspect.Signature
) -> Callable[..., object]:
    """Parse the authored options with Typer. The caller supplies experiment state separately."""
    hints = typing.get_type_hints(function)
    reserved = {
        "pool",
        "rent",
        "max_usd",
        "gpu",
        "spot",
        "provider",
        "detach",
        "timeout",
        "source",
        "retry_failed",
        "smoke",
        "quote",
        "help",
        "experiment",
        "format",
        "resume",
        "until",
        "job",
        "seed",
    }

    def options(**kwargs: object) -> dict[str, object]:
        return kwargs

    parameters = []
    for name, param in signature.parameters.items():
        if name == "state":
            continue
        if name in reserved or "no_" + name in reserved:
            raise LauncherError(
                f"{path.name}: training_jobs() parameter {name!r} clashes with Etude option --{name.replace('_', '-')}",
                fix=f"rename the parameter to train_{name}",
                at=function,
            )
        if param.kind not in (
            inspect.Parameter.POSITIONAL_OR_KEYWORD,
            inspect.Parameter.KEYWORD_ONLY,
        ):
            raise LauncherError(
                f"{path.name}: training_jobs() parameter {name!r} must be a named parameter",
                fix=f"declare {name} as a named parameter",
                at=function,
            )
        kind = hints.get(
            name, str if param.default is inspect.Parameter.empty else type(param.default)
        )
        default_value = ... if param.default is inspect.Parameter.empty else param.default
        parameters.append(
            param.replace(
                kind=inspect.Parameter.KEYWORD_ONLY,
                annotation=kind,
                default=typer.Option(default_value),
            )
        )
    setattr(
        options, "__signature__", signature.replace(parameters=parameters, return_annotation=None)
    )
    options.__doc__ = function.__doc__
    job_app = typer.Typer(
        rich_markup_mode=None, pretty_exceptions_enable=False, add_completion=False
    )
    job_app.command()(options)
    try:
        return get_command(job_app)
    except RuntimeError as error:
        raise LauncherError(
            f"training_jobs() options: {error}",
            fix="annotate file options with a command-line type such as str, int, float or bool",
            at=function,
        ) from error


def _training_job(value: object, path: Path, function: Callable[..., object]) -> Job:
    if isinstance(value, TrainingJob):
        return value.plain()
    if isinstance(value, RunRequest) and " -m etude.call " in value.job.command:
        try:
            evaluation_group(value.job)
        except EtudeError:
            return value.job
    raise LauncherError(
        f"{path.name}: training_jobs() must return TrainingJob",
        fix="return TrainingJob(name='base', train=train, config=Config(), max_hours=1)",
        at=function,
    )


def require_checkout(job: Job, function: Callable[..., object]) -> None:
    if job.repo is not None and git_checkout(Path(job.repo)) is None:
        raise LauncherError(
            f"{job.repo} is in no git checkout",
            fix="put the experiment in a Git checkout or set repo= to its checkout",
            at=function,
        )


def format_known_run(request: RunRequest, prior: TrainingRunSummary) -> str:
    """The pass's line for a known run."""
    line = f"{request.id}  {prior.state}"
    if prior.state in {"failed", "stopped"}:
        line += f"; --job {request.job.name} --seed {request.seed} --resume"
    return line


def select_runs(
    runs: Sequence[RunRequest], *, job: str | None = None, seed: int | None = None
) -> list[RunRequest]:
    """Select declared jobs and seeds without changing their addresses."""
    selected = [
        run
        for run in runs
        if (job is None or run.job.name == job) and (seed is None or run.seed == seed)
    ]
    if not selected:
        raise LauncherError(
            "no runs match --job and --seed; select a job and seed defined in training_jobs()"
        )
    return selected


def with_queued_runs(state: ExperimentState, requests: Sequence[RunRequest]) -> ExperimentState:
    """Make this pass's planned training runs visible to eval_jobs, before any save."""
    queued = []
    for request in requests:
        assert request.id is not None  # Declarations have assigned addresses.
        name = request.id.removeprefix(state.experiment + "/")
        queued.append(
            TrainingRunSummary.queued(name, state.experiment, request.job.name, request.seed)
        )
    return replace(state, runs=(*state.runs, *queued))


def require_training_options(
    given: Sequence[str], experiment: ExperimentFile, *, read_training: bool = True
) -> None:
    """File options must reach the training declaration for this invocation."""
    if not given:
        return
    if experiment.training is None:
        raise typer.BadParameter("file has no training_jobs() options", param_hint=given[0])
    if not read_training:
        raise typer.BadParameter("this invocation skips training_jobs()", param_hint=given[0])


def asked(function: EvalFunction, state: ExperimentState, *, local: bool = False) -> list[EvalJob]:
    """Read eval_jobs, requiring a machine allowance for launch validation."""
    defining = function if inspect.isroutine(function) else type(function)
    path = Path(inspect.getfile(inspect.unwrap(defining)))
    with declaration(path, function):
        returned = function(state)
        given = returned if isinstance(returned, (list, tuple)) else [returned]
        jobs: list[EvalJob] = []
        names: dict[str, bool] = {}
        for each in given:
            if not isinstance(each, EvalJob):
                raise LauncherError(
                    f"{path.name}: eval_jobs() must return EvalJob",
                    fix="return EvalJob(tournament=tournament, play=play, max_hours=1)",
                    at=function,
                )
            name = each.tournament.name if each.tournament is not None else state.experiment
            if name in names and (names[name] or each._uses_short_form):
                raise LauncherError(
                    f"{path.name}: eval_jobs() declares tournament {name!r} more than once",
                    fix="give each short EvalJob a distinct name= or use distinct tournament names",
                    at=function,
                )
            names[name] = each._uses_short_form
            if not local:
                each.require_budget()
            jobs.append(each)
    return jobs


def declare_experiment(
    definition: ExperimentFile,
    state: ExperimentState | None,
    *,
    experiment: str,
    tournaments: Sequence[TournamentRun] | None = None,
) -> ExperimentDeclaration:
    """Validate the panels and wanted tournaments in the authored experiment."""
    declared_at = datetime.now(UTC)
    report = declared_report(definition)
    if tournaments is None:
        tournaments = (
            [job.recorded(state.experiment) for job in asked(definition.eval, state, local=True)]
            if definition.eval is not None and state is not None
            else ()
        )
    return ExperimentDeclaration(
        experiment=experiment,
        declared_at=declared_at,
        report=report,
        origin=f"{definition.file.name}:report" if definition.file and report is not None else None,
        tournaments=tuple(each.as_tournament() for each in tournaments),
    )


def capture_experiment(
    definition: ExperimentFile,
    state: ExperimentState | None,
    *,
    experiment: str,
    tournaments: Sequence[TournamentRun] | None = None,
) -> ExperimentCapture:
    """Serialize a declaration for submission to Etude Server."""
    return declare_experiment(
        definition, state, experiment=experiment, tournaments=tournaments
    ).capture()


def build_report_page(
    source: RunListing | Storage | Path, definition: ExperimentFile | Path
) -> Page:
    """Read one authored experiment and project its report from the supplied evidence."""
    if isinstance(definition, Path):
        definition = read_experiment(definition)
    listing = source if isinstance(source, RunListing) else RunListing.read(as_storage(source))
    state = stored_state(listing, definition.name) if definition.eval is not None else None
    captured = declare_experiment(definition, state, experiment=definition.name)
    return build_page(definition.name, captured, listing)


def capture_for_submission(
    definition: ExperimentFile,
    state: ExperimentState,
    *,
    tournaments: Sequence[TournamentRun] | None,
) -> ExperimentCapture | None:
    """An invalid display declaration cannot stop a job submission."""
    try:
        return capture_experiment(
            definition, state, experiment=definition.name, tournaments=tournaments
        )
    except (Exception, SystemExit) as error:
        _declaration_failed(definition, error)
        return None


def publish_local_experiment(
    signer: ServerSigner,
    definition: ExperimentFile,
    state: ExperimentState | None,
    *,
    experiment: str,
    tournaments: Sequence[TournamentRun] | None = None,
) -> None:
    """Give the parent one bounded chance to publish before running local work."""
    try:
        body = capture_experiment(definition, state, experiment=experiment, tournaments=tournaments)
        post_experiment(signer, body, seconds=1.0)
    except (Exception, SystemExit) as error:
        _declaration_failed(definition, error, experiment=experiment)


def push_experiment(
    file: Path | str,
    *,
    name: str | None = None,
    source: Path | str | None = None,
    timeout: float | None = None,
) -> str:
    """Capture the experiment here and return its name after the server acknowledges it.

    With no local issuer key, a selected SSH controller signs and sends the capture.
    """
    controller = selected()
    signer = (
        ServerSigner.configured()
        if controller is None or "ETUDE_SERVER_KEY" in os.environ
        else None
    )
    if signer is None and controller is None:
        raise LauncherError("set ETUDE_SERVER_URL and ETUDE_SERVER_KEY to push an experiment")
    with limit_time(timeout):
        definition = read_experiment(Path(file).resolve(), experiment=name)
        state = (
            observe(open_source(source), definition.name, retained=()) if definition.eval else None
        )
        body = capture_experiment(definition, state, experiment=definition.name)
        if signer is not None:
            post_experiment(signer, body, seconds=None)
            return body.experiment
        assert controller is not None
        return PythonClient(controller).push_experiment(body)


def _declaration_failed(
    definition: ExperimentFile, error: BaseException, *, experiment: str | None = None
) -> None:
    file = display_path(definition.file) if definition.file is not None else "FILE"
    args = ["etude", "push", "experiment", str(file)]
    label = experiment or definition.name
    if definition.file is not None and label != definition.file.stem:
        args += ["--name", label]
    retry = shlex.join(args)
    print(
        f"Etude Server: could not push experiment declaration: {explain(error).splitlines()[0]}. "
        f"Retry with {retry}",
        file=sys.stderr,
        flush=True,
    )
