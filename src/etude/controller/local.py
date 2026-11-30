"""Call a training recipe here, with an explicit new or resumed run identity.

`train` validates identity before calling user code. Its temporary process
environment and signal handlers belong to this one synchronous attempt.
"""

from __future__ import annotations

import json
import math
import os
import subprocess
import sys
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager, nullcontext, redirect_stdout
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from tempfile import TemporaryDirectory

from pydantic import BaseModel

from etude.cache import Artifact, Content, ContentMismatch, Corrupt
from etude.call import changed_config, config_type
from etude.controller.declarations import format_known_run, read_training_jobs, select_runs
from etude.controller.experiment import read_experiment
from etude.errors import EtudeError, LauncherError, SourceLocation
from etude.experiment import TrainingRuns, observe
from etude.identity import run_address
from etude.jobs import load_job_function
from etude.run import LocatedRun, RunFiles, run_name_taken, validate_resume
from etude.spec import Input, Until, Variable
from etude.stopping import Stopped, _stop_on_signal
from etude.storage import DirectoryStorage, default_root, place_artifact, run_directory
from etude.train.read import RunData, read_located
from etude.train.state import saved_states
from etude.view_link import print_view


def train(
    file: Path,
    *,
    config: str | None = None,
    seed: int | None = None,
    job: str | None = None,
    experiment: str | None = None,
    resume: bool = False,
    until: Until | None = None,
    seconds: float | None = None,
    json_output: bool = False,
) -> int:
    """Train the selected jobs' seeds here, stopping the selection after a saved stop.

    Files with only `train(config)` define one job with seed 0. Files with
    `training_jobs()` use exactly the same declarations and addresses as a launch.
    """
    if seconds is not None and (not math.isfinite(seconds) or seconds <= 0):
        raise ValueError("--seconds must be finite and positive")
    file = file.resolve()
    definition = read_experiment(file, experiment=experiment)
    label = definition.name
    if definition.training is not None:
        state = observe(default_root(), label)
        requests = read_training_jobs(
            file, experiment=experiment, local=True, state=state, function=definition.training
        )
        known = TrainingRuns(state.runs, requested=(r.id for r in requests))
        requests = select_runs(requests, job=job, seed=seed)
        with TemporaryDirectory(prefix="etude-inputs-") as folder:
            prepared: list[_Training | _Finished] = []
            refusals: list[str] = []
            for request in requests:
                assert request.id is not None  # read_training_jobs addresses every run
                try:
                    prior = known.find(request.id, request.job, request.seed)
                    if prior is not None and job is None and seed is None and not resume:
                        print(
                            format_known_run(request, prior),
                            file=sys.stderr if json_output else sys.stdout,
                        )
                        print_view(prior.address, file=sys.stderr if json_output else sys.stdout)
                        continue
                    identity = (prior.stored_address if prior else None) or request.id
                    directory = Path(folder) / "runs" / request.id
                    attempt = _prepare(
                        file,
                        load_job_function(request.job, current=True),
                        label=request.job.experiment or label,  # a job may name its own
                        identity=identity,
                        job=request.job.name,
                        initial=request.job.config,
                        config=config,
                        seed=request.seed,
                        resume=resume,
                        until=until or request.job.until,
                        seconds=seconds,
                        known=prior is not None,
                        environment=request.job.environment,
                        inputs_directory=directory,
                    )
                    if isinstance(attempt, _Training):
                        _place_inputs(request.job.inputs, directory, Path(folder) / "artifacts")
                    prepared.append(attempt)
                except (EtudeError, LauncherError, ValueError, TypeError) as error:
                    if len(requests) == 1:
                        raise
                    refusals.append(f"{request.id}: {error}")
            if refusals:
                raise EtudeError("selection_refused", detail="\n".join(refusals))
            return _train_each(prepared, json_output=json_output)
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
    return _train_each(
        [
            _prepare(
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
            )
        ],
        json_output=json_output,
    )


def _prepare(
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
    directory: Path | None = None,
    script: bool = False,
    known: bool = False,
    environment: tuple[Variable, ...] = (),
    inputs_directory: Path | None = None,
) -> _Training | _Finished:
    """Check one run's identity and build its attempt, touching nothing stored.

    A known run that stored nothing here (a launch cancelled or lost before its
    first save) has no attempt to resume, so `resume` starts its first one.
    Scripts also start absent runs, resume saved stops and reuse finished runs.
    """
    base, root = run_directory(directory, label, identity)
    address = run_address(identity, label)
    prior = RunFiles(root).run_file()
    if resume and prior is None:
        if not (known or script):
            raise EtudeError("run_not_found", 404, detail=address)
        resume = False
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
    if file is not None:
        commit = subprocess.run(
            ["git", "-C", str(file.parent), "rev-parse", "HEAD"],
            capture_output=True,
            text=True,
            check=False,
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
        experiment=label,
        seconds=seconds,
    )


@dataclass(frozen=True)
class _Finished:
    """A finished run with no later target."""

    address: str
    experiment: str
    position: str  # every clock's furthest value, as `updates=6`


@dataclass(frozen=True)
class _Training:
    recipe: Callable[..., object] | None
    settings: BaseModel | None
    values: dict[str, str]
    address: str
    experiment: str
    seconds: float | None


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


def _train_each(attempts: list[_Training | _Finished], *, json_output: bool) -> int:
    """Train the checked runs in order, ending at the first saved stop."""
    for attempt in attempts:
        if isinstance(attempt, _Training):
            if _train(attempt, json_output=json_output):
                return 75
            continue
        finished = f"finished at {attempt.position}"
        if len(attempts) == 1:
            raise EtudeError(
                "run_already_finished", detail=f"{finished}; give --until with a later target"
            )
        print(f"{attempt.address} {finished}", file=sys.stderr if json_output else sys.stdout)
        print_view(attempt.address, file=sys.stderr if json_output else sys.stdout)
        if json_output:
            _print_outcome(attempt.address, attempt.experiment, stopped=False)
    return 0


def _train(attempt: _Training, *, json_output: bool) -> bool:
    """Call the recipe as one attempt; true when it stopped after saving."""
    assert attempt.recipe is not None and attempt.settings is not None
    stopped = False
    with _training_attempt(attempt):
        if not json_output:
            print(attempt.address, flush=True)
        print_view(attempt.address, file=sys.stderr if json_output else sys.stdout)
        try:
            with redirect_stdout(sys.stderr) if json_output else nullcontext():
                attempt.recipe(attempt.settings)
        except Stopped:
            stopped = True
    if json_output:
        _print_outcome(attempt.address, attempt.experiment, stopped=stopped)
    return stopped


def _place_inputs(inputs: tuple[Input, ...], directory: Path, artifacts: Path) -> None:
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
            uri = DirectoryStorage(default_root()).uri(f"{given.run}/{given.key}")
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
            )
    return until


@contextmanager
def _training_attempt(attempt: _Training) -> Iterator[None]:
    values = dict(attempt.values)
    if attempt.seconds is not None:
        values["ETUDE_DEADLINE"] = datetime.fromtimestamp(
            time.time() + attempt.seconds, UTC
        ).isoformat()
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
