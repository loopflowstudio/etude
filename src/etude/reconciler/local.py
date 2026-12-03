"""Call a training recipe here, with an explicit new or resumed run identity.

`train` validates identity before calling user code. Its temporary process
environment and signal handlers belong to this one synchronous attempt.
"""

from __future__ import annotations

import json
import math
import os
import secrets
import shutil
import subprocess
import sys
import time
from collections.abc import Callable, Iterator, Sequence
from contextlib import AbstractContextManager, contextmanager, nullcontext, redirect_stdout
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from pathlib import Path
from tempfile import TemporaryDirectory

from pydantic import BaseModel
from typer import BadParameter

from etude.cache import Artifact, Content, ContentMismatch, Corrupt
from etude.call import changed_config, config_type
from etude.deadline import remaining
from etude.errors import EtudeError, LauncherError, SourceLocation, explain, sanitize
from etude.experiment import TrainingRuns, observe
from etude.experiment_file import git_checkout
from etude.identity import run_address
from etude.jobs import ExperimentState, TrainingRunSummary, load_job_function
from etude.launch import client
from etude.publisher import LocalPublication, publish_local
from etude.push import ServerSigner, configured_origin, print_server
from etude.reconciler.declarations import (
    capture_report,
    format_known_run,
    read_training_jobs,
    require_training_options,
    select_runs,
)
from etude.reconciler.experiment import ExperimentFile, read_experiment, show_resume
from etude.reconciler.source import open_directory
from etude.records import RunRecord, clear_outcomes
from etude.run import LocatedRun, run_name_taken, validate_resume
from etude.spec import Input, Until, Variable
from etude.stopping import Stopped, _stop_on_signal
from etude.storage import DirectoryStorage, default_root, place_artifact, run_directory
from etude.train.read import RunData, read, read_located
from etude.train.state import saved_states


def training_source(source: str | None) -> DirectoryStorage:
    """Local training writes to a directory, which can be given explicitly."""
    if (directory := open_directory(source)) is not None:
        return DirectoryStorage(directory.root.absolute())
    raise BadParameter("local training needs a directory", param_hint="--source")


def train(
    path: Path | ExperimentFile,
    *,
    config: str | None = None,
    seed: int | None = None,
    job: str | None = None,
    experiment: str | None = None,
    resume: bool = False,
    until: Until | None = None,
    seconds: float | None = None,
    json_output: bool = False,
    given: Sequence[str] = (),
    reattach: str | None = None,
    directory: Path | None = None,
) -> int:
    """Train the selected jobs' seeds here, stopping the selection after a saved stop.

    With a re-attach command, reread declarations after each training pass and
    print that command on a saved stop.
    Files with only `train(config)` define one job with seed 0. Files with
    `training_jobs()` use exactly the same declarations and addresses as a launch.
    """
    if seconds is not None and (not math.isfinite(seconds) or seconds <= 0):
        raise ValueError("--seconds must be finite and positive")
    definition = (
        read_experiment(path.resolve(), experiment=experiment) if isinstance(path, Path) else path
    )
    file = definition.file
    assert file is not None
    require_training_options(given, definition)
    complete = reattach is not None
    label = definition.name
    base = directory if directory is not None else default_root()
    if definition.training is not None:
        # A direct train in the default directory knows the local launcher's
        # allocations, including runs cancelled before their first save.
        retained = client.standing(label, local=True) if directory is None and not complete else ()
        # Recipes may complete without writing records, so remember addresses tried here.
        attempted: set[str] = set()
        failed = False
        while True:
            remaining()
            selected = job is not None or seed is not None or resume
            state = observe(base, label, retained=retained)
            requests = read_training_jobs(
                file,
                given,
                experiment=experiment,
                local=True,
                state=state,
                function=definition.training,
            )
            known = TrainingRuns(state.runs, requested=(r.id for r in requests))
            if not complete or job is not None or seed is not None:
                requests = select_runs(requests, job=job, seed=seed)
            if complete and until is not None and len(requests) != 1:
                raise LauncherError("select one run with --job and --seed")
            with TemporaryDirectory(prefix="etude-inputs-") as folder:
                prepared: list[_Training | _Finished] = []
                refusals: list[str] = []
                for request in requests:
                    assert request.id is not None  # read_training_jobs addresses every run
                    if request.id in attempted:
                        continue
                    prior = known.find(request.id, request.job, request.seed)
                    if (
                        complete
                        and resume
                        and until is None
                        and (prior is None or prior.state == "finished")
                    ):
                        continue
                    attempted.add(request.id)
                    try:
                        resume_stopped = complete and prior is not None and prior.state == "stopped"
                        if (
                            prior is not None
                            and (complete or (job is None and seed is None))
                            and not resume
                            and not resume_stopped
                        ):
                            print(
                                f"{request.id}  {prior.state}"
                                if complete
                                else format_known_run(request, prior),
                                file=sys.stderr if json_output else sys.stdout,
                            )
                            print_server(
                                prior.uid,
                                origin=configured_origin(),
                                file=sys.stderr if json_output else sys.stdout,
                            )
                            if reattach is not None:
                                status = _known_status(
                                    reattach,
                                    prior,
                                    job=request.job.name,
                                    seed=request.seed,
                                )
                                if status == 75:
                                    return status
                                failed |= status != 0
                            continue
                        identity = (prior.stored_address if prior else None) or request.id
                        inputs = Path(folder) / "runs" / request.id
                        attempt = _prepare(
                            base,
                            file,
                            load_job_function(request.job, current=True),
                            label=request.job.experiment or label,  # a job may name its own
                            identity=identity,
                            job=request.job.name,
                            initial=request.job.config,
                            config=config,
                            seed=request.seed,
                            resume=resume or resume_stopped,
                            until=until or request.job.until,
                            seconds=seconds,
                            start_if_missing=prior is not None,
                            uid=prior.uid if prior and (resume or resume_stopped) else None,
                            environment=request.job.environment,
                            inputs_directory=inputs,
                        )
                        if isinstance(attempt, _Training):
                            _place_inputs(
                                request.job.inputs, inputs, Path(folder) / "artifacts", base
                            )
                        prepared.append(attempt)
                    except (EtudeError, LauncherError, ValueError, TypeError) as error:
                        if len(requests) == 1:
                            raise
                        refusals.append(f"{request.id}: {error}")
                if refusals:
                    raise EtudeError("selection_refused", detail="\n".join(refusals))
                status = _train_each(
                    prepared, definition, state, json_output=json_output, reattach=reattach
                )
            if status == 75 or not complete:
                return status
            failed |= status != 0
            job = seed = until = None
            resume = False
            if not prepared and not selected:
                return int(failed)
    if job not in (None, file.stem) or seed not in (None, 0):
        raise ValueError(
            "select the file's sole job and seed 0; define training_jobs() for other jobs or seeds"
        )
    if definition.train is None:
        raise LauncherError(
            "define train(config) or training_jobs()",
            fix="def train(config: Config) -> None:",
            at=SourceLocation(file, 1),
        )
    if reattach is not None:
        for prior in observe(base, label, retained=()).runs:
            if prior.address != label:
                continue
            if prior.state == "stopped":
                resume = True
                break
            if not resume or (prior.state == "finished" and until is None):
                print(f"{label}  {prior.state}", flush=True)
                print_server(prior.uid, origin=configured_origin())
                return _known_status(reattach, prior, job=file.stem, seed=0)
    return _train_each(
        [
            _prepare(
                base,
                file,
                definition.train,
                label=label,
                identity=label,
                job=file.stem,
                initial=None,
                config=config,
                seed=0,
                resume=resume,
                until=until,
                seconds=seconds,
                start_if_missing=complete and until is None,
            )
        ],
        definition,
        None,
        json_output=json_output,
        reattach=reattach,
    )


def _known_status(
    reattach: str,
    prior: TrainingRunSummary,
    *,
    job: str,
    seed: int | None,
) -> int:
    if prior.state == "running":
        print("resume only after the previous training process exits")
    if prior.state in {"running", "failed"}:
        show_resume(reattach, job=job, seed=seed)
    return 75 if prior.state == "running" else int(prior.state != "finished")


def _prepare(
    base: Path,
    file: Path | None,
    recipe: Callable[..., object] | None,
    *,
    label: str,
    identity: str,
    job: str,
    initial: str | None,
    config: str | None,
    seed: int | None,
    resume: bool,
    until: Until | None,
    seconds: float | None,
    script: bool = False,
    start_if_missing: bool = False,
    uid: str | None = None,
    environment: tuple[Variable, ...] = (),
    inputs_directory: Path | None = None,
) -> _Training | _Finished:
    """Check one run's identity and build its attempt, touching nothing stored.

    A known run that stored nothing here (a launch cancelled or lost before its
    first save) has no attempt to resume, so `resume` starts its first one.
    Scripts also start absent runs, resume saved stops and reuse finished runs.
    """
    _, root = run_directory(base, label, identity)
    address = run_address(identity, label)
    prior = RunRecord.read(root)
    if resume and prior is None:
        if not (start_if_missing or script):
            raise EtudeError("run_not_found", 404, detail=address)
    settings: BaseModel | None = None
    text: str | None
    if recipe is not None:
        kind = config_type(recipe)
        # Given fields change the declared config; an omitted config resumes the stored one.
        stored = prior.config_json if prior is not None and resume and config is None else initial
        settings = changed_config(kind, "{}" if config is None else config, stored=stored)
        # Validate the actual JSON that another machine would receive.
        text = settings.model_dump_json(round_trip=True)
        settings = kind.model_validate_json(text)
    else:
        text = config
    if prior is not None:
        if prior.experiment != label:
            raise EtudeError("run_name_belongs_to_another_experiment")
        if resume and seed is None:
            seed = prior.seed
        try:
            validate_resume(prior, config=text, seed=seed)
        except EtudeError:
            if script:
                raise EtudeError(
                    "run_name_taken", detail=address, fix="choose a new job= or seed="
                ) from None
            raise
        if script:
            _check_parents(
                address, prior.parent_roles, prior.start, _requested_parents(environment)
            )
        if not (resume or script):
            raise run_name_taken(address)
        storage = DirectoryStorage(base)
        prefix = root.relative_to(base).as_posix() + "/"
        data = read_located(
            storage,
            LocatedRun(name=root.name, file=prior, folders=(prefix,)),
            storage.keys(prefix),
        )
        target = _resume_target(data, root, until=until)
        if isinstance(target, _Finished):
            return target
        until = target
        state = data.stored_state
        if not resume and state != "stopped":
            action = {
                "failed": "give resume=True to retry it",
                "finished": "give resume=True to extend it to the later target",
                "running": "give resume=True once the previous process has exited",
            }[state]
            raise EtudeError("run_name_taken", detail=f"{address} is recorded as {state}. {action}")
        resume = True
    values = {
        **{v.name: v.value for v in environment},
        "ETUDE_EXPERIMENT": label,
        "ETUDE_RUN": identity.rsplit("/", 1)[-1],
        "ETUDE_RUN_ADDRESS": address,
        "ETUDE_JOB_NAME": job,
        "ETUDE_TRACK_DIR": str(base),
        "ETUDE_OUT": str(root / "out"),
        "ETUDE_RESUME": "1" if resume else "0",
    }
    if "ETUDE_HOME" in os.environ:
        values["ETUDE_HOME"] = os.environ["ETUDE_HOME"]
    if inputs_directory is not None:
        values["ETUDE_INPUTS_DIR"] = str(inputs_directory)
    if seed is not None:  # a historical run may have declared none
        values["ETUDE_SEED"] = str(seed)
    if (
        file is not None
        and git_checkout(file.parent) is not None
        and shutil.which("git") is not None
    ):
        commit = subprocess.run(
            ["git", "-C", str(file.parent), "rev-parse", "HEAD"],
            capture_output=True,
            text=True,
            check=False,
            timeout=remaining(),
        )
        if commit.returncode == 0:
            values["ETUDE_COMMIT"] = commit.stdout.strip()
    if until is not None:
        values.update(ETUDE_UNTIL_CLOCK=until.clock, ETUDE_UNTIL_VALUE=str(until.value))
    return _Training(
        recipe=recipe,
        settings=settings,
        values=values,
        address=address,
        uid=(prior.uid if prior else None) or uid,
        experiment=label,
        seconds=seconds,
        until=until,
    )


@dataclass(frozen=True)
class _Finished:
    """A finished run with no later target."""

    address: str
    experiment: str
    position: str  # every clock's furthest value, as `updates=6`
    uid: str | None


@dataclass(frozen=True)
class _Training:
    recipe: Callable[..., object] | None
    settings: BaseModel | None
    values: dict[str, str]
    address: str
    uid: str | None
    experiment: str
    seconds: float | None
    until: Until | None

    def show_resume(self, reattach: str) -> None:
        show_resume(reattach, job=self.values["ETUDE_JOB_NAME"], seed=self.values.get("ETUDE_SEED"))


def _requested_parents(environment: tuple[Variable, ...]) -> dict[str, str]:
    roles: dict[str, str] = {}
    for variable in environment:
        if variable.name == "ETUDE_START":
            roles["start"] = variable.value
        elif variable.name == "ETUDE_PARENTS":
            roles.update(json.loads(variable.value))
    return roles


def _check_parents(
    address: str,
    prior: dict[str, str],
    prior_start: str | None,
    requested: dict[str, str],
) -> None:
    if prior == requested:
        return
    missing = {role: key for role, key in prior.items() if role not in requested}
    if (
        missing
        and set(requested) <= set(prior)
        and all(prior[role] == key for role, key in requested.items())
    ):
        if set(missing) == {"start"} and prior_start is not None:
            raise EtudeError(
                "training_start_required",
                detail=f"{address}; give start= with the original checkpoint {prior_start}",
            )
        detail = ", ".join(f"{role}={key}" for role, key in sorted(missing.items()))
        raise EtudeError(
            "training_parents_required",
            detail=f"{address}; give parents= with the original checkpoints ({detail})",
        )
    raise EtudeError("run_name_taken", detail=address, fix="choose a new job= or seed=")


def _train_each(
    attempts: list[_Training | _Finished],
    definition: ExperimentFile,
    state: ExperimentState | None,
    *,
    json_output: bool,
    reattach: str | None,
) -> int:
    """End at a saved stop; an experiment run can continue after a recipe fails."""
    failed = False
    publications: dict[str, LocalPublication | None] = {}
    for attempt in attempts:
        if isinstance(attempt, _Finished):
            finished = f"finished at {attempt.position}"
            if len(attempts) == 1:
                raise EtudeError(
                    "run_already_finished", detail=f"{finished}; give --until with a later target"
                )
            print(f"{attempt.address} {finished}", file=sys.stderr if json_output else sys.stdout)
            print_server(
                attempt.uid,
                origin=configured_origin(),
                file=sys.stderr if json_output else sys.stdout,
            )
            if json_output:
                _print_outcome(attempt.address, attempt.experiment, stopped=False)
            continue
        try:
            label = attempt.experiment
            if label not in publications:
                signer = ServerSigner.configured()
                publication = None
                if signer is not None:
                    with redirect_stdout(sys.stderr) if json_output else nullcontext():
                        observed = state
                        if definition.eval is not None and (
                            state is None or state.experiment != label
                        ):
                            observed = observe(
                                Path(attempt.values["ETUDE_TRACK_DIR"]), label, retained=()
                            )
                        publication = LocalPublication(
                            signer, capture_report(definition, observed, experiment=label)
                        )
                publications[label] = publication
            status = _train(
                attempt,
                server=publications[label],
                json_output=json_output,
                complete=reattach is not None,
            )
        except KeyboardInterrupt:
            if reattach is None:
                raise
            directory = Path(attempt.values["ETUDE_TRACK_DIR"])
            data = read(directory, attempt.experiment, attempt.address)
            # A hard interrupt can leave an open writer. Its next attempt
            # needs explicit recovery before any other seed may start.
            if data.file is not None and (data.outcome is None or data.outcome.state == "failed"):
                attempt.show_resume(reattach)
                return 75
            status = 75
        if status == 75:
            if reattach is not None:
                remaining()
                print(f"continue with {reattach}", flush=True)
            return 75
        if status != 0 and reattach is not None:
            attempt.show_resume(reattach)
        failed |= status != 0
    return int(failed)


def _train(
    attempt: _Training, *, server: LocalPublication | None, json_output: bool, complete: bool
) -> int:
    """Call one recipe and restore its environment before reporting a failure."""
    recipe, settings = attempt.recipe, attempt.settings
    assert recipe is not None and settings is not None
    root = Path(attempt.values["ETUDE_OUT"]).parent
    base = Path(attempt.values["ETUDE_TRACK_DIR"])
    publishing: AbstractContextManager[Path | None] = nullcontext()
    uid = attempt.uid or secrets.token_hex(16)
    if attempt.values["ETUDE_RESUME"] == "1" and (prior := RunRecord.read(root)) is not None:
        clear_outcomes(root.resolve(), prior)
    attempt = replace(attempt, values={**attempt.values, "ETUDE_RUN_UID": uid})
    if server is not None:
        publishing = publish_local(
            server,
            attempt.address,
            base.resolve() / root.relative_to(base),
            run_uid=uid,
            until=attempt.until,
            source=attempt.values.get("ETUDE_COMMIT"),
            config=settings.model_dump_json(),
            stops=(Stopped,),
        )
    if not json_output:
        print(attempt.address, flush=True)
    print_server(
        uid,
        origin=server.signer.origin if server else None,
        file=sys.stderr if json_output else sys.stdout,
    )
    stopped = False
    failure: str | None = None
    try:
        with publishing as outputs, _training_attempt(attempt, outputs):
            try:
                with redirect_stdout(sys.stderr) if json_output else nullcontext():
                    recipe(settings)
            except Stopped:
                raise
            except Exception as error:  # noqa: BLE001 - the recipe is authored code
                if complete:
                    failure = explain(error)
                raise
    except Stopped:
        stopped = True
    except Exception:  # noqa: BLE001 - a recipe failure may be reported before continuing
        if failure is None:
            raise
    if failure is not None:
        remaining()
        print(f"{attempt.address} failed: {sanitize(failure)}", file=sys.stderr, flush=True)
        return 1
    if json_output:
        _print_outcome(attempt.address, attempt.experiment, stopped=stopped)
    return 75 if stopped else 0


def _place_inputs(inputs: tuple[Input, ...], directory: Path, artifacts: Path, base: Path) -> None:
    """Verify each distinct input once per pass and link the run's names to it."""
    directory.mkdir(parents=True)
    for given in inputs:
        uri = given.uri
        if uri is None:
            if given.run is None:
                raise EtudeError(
                    "input_not_located",
                    detail=f"{given.name}: bucket key {given.key!r}; give uri or run for local training",
                )
            uri = DirectoryStorage(base).uri(f"{given.run}/{given.key}")
        content = Content(sha256=given.sha256, size_bytes=given.size_bytes)
        path = artifacts / content.name
        try:
            if not path.exists():
                place_artifact(
                    Artifact(location=uri, sha256=given.sha256, size_bytes=given.size_bytes),
                    path,
                )
                path.chmod(0o444)
        except FileNotFoundError:
            raise EtudeError(
                "input_undelivered", 404, detail=f"{given.name}: {uri}: file is missing"
            ) from None
        except (ContentMismatch, Corrupt):
            raise EtudeError(
                "input_undelivered", 409, detail=f"{given.name}: {uri}: bytes differ"
            ) from None
        link = directory / given.name  # a checkpoint folder's members are FOLDER/MEMBER
        link.parent.mkdir(parents=True, exist_ok=True)
        link.symlink_to(path)


def _print_outcome(address: str, experiment: str, *, stopped: bool) -> None:
    print(
        json.dumps(
            {
                "run": address,
                "experiment": experiment,
                "outcome": "stopped" if stopped else "finished",
            }
        )
    )


def _resume_target(
    data: RunData,
    root: Path,
    *,
    until: Until | None,
) -> Until | _Finished | None:
    """The target a resumed attempt uses, or where the run already finished.

    An omitted target is the stored one. A finished run resumes only
    towards a target beyond everything it has logged, saved or published.
    """
    if until is None and data.writers and data.writers[-1].until is not None:
        until = Until.model_validate(data.writers[-1].until)
    if until is not None and until.clock not in {clock.name for clock in data.clocks}:
        raise ValueError(f"undeclared clock: {until.clock!r}")
    if data.stored_state == "finished":
        positions = [
            data.reached,
            *(item.at for item in saved_states(root / "out")),
            *(item.at for item in data.checkpoints),
        ]
        reached = {
            clock.name: max(at.get(clock.name, 0) for at in positions) for clock in data.clocks
        }
        if until is None or until.value <= reached[until.clock]:
            return _Finished(
                address=data.address,
                experiment=data.experiment,
                position=", ".join(f"{clock}={value:g}" for clock, value in reached.items()),
                uid=data.file.uid if data.file else None,
            )
    return until


@contextmanager
def _training_attempt(attempt: _Training, outputs: Path | None = None) -> Iterator[None]:
    values = {
        key: value for key, value in attempt.values.items() if not key.startswith("ETUDE_SERVER_")
    }
    if outputs is not None:
        values["ETUDE_OUTPUT_DIR"] = str(outputs)
    if (seconds := remaining(attempt.seconds)) is not None:
        values["ETUDE_DEADLINE"] = datetime.fromtimestamp(time.time() + seconds, UTC).isoformat()
    # Clear inherited launch settings: a local call is its own attempt.
    names = set(values) | {key for key in os.environ if key.startswith("ETUDE_")}
    prior = {key: os.environ[key] for key in names if key in os.environ}
    try:
        for key in prior:
            os.environ.pop(key)
        os.environ.update(values)
        with _stop_on_signal():
            yield
    finally:
        for key in list(os.environ):
            if key in names or key.startswith("ETUDE_"):
                os.environ.pop(key)
        os.environ.update(prior)
