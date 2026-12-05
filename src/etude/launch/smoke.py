"""Run jobs tiny on this computer, with no launcher, before anything is submitted.

A smoke runs in `smoke_home`: a temporary `ETUDE_HOME` holding its sessions
and tracked runs, so nothing reaches the real records, checkpoints or
artifact cache. Prepared environments and installed programs are
content-addressed and lock-guarded, so the real ones are shared and a second
smoke does not build them again.

`smoke_train` is the train step: each distinct job's smoke form (`Job.smoke`,
applied by `tiny`) frozen as a real submission is, written as a one-attempt
session folder and run by `etude worker`, the same process that runs every
attempt on a machine. `etude.reconciler.smoke` adds the experiment file's
evaluation and report; the Python client calls `smoke_train` alone. `Smoked`
stamps each run with its own job's train step and the file's other steps, so
a job without a smoke form is never recorded as passed beside one that has it.
"""

from __future__ import annotations

import math
import os
import shutil
import subprocess
import sys
import tempfile
import time
from collections.abc import Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass, field
from pathlib import Path
from uuid import uuid4

from etude.errors import LauncherError
from etude.home import home
from etude.launch.schemas import Packet, Work, read_progress
from etude.launch.source import freeze, source_archive
from etude.spec import Job, RunRequest, Smoke, SmokeStep, job_id

# Kept under ETUDE_HOME by content key with their own locks: shared with the real home.
_SHARED = ("prepared", "programs")
_MOVED = ("ETUDE_HOME", "ETUDE_TRACK_DIR")


@contextmanager
def smoke_home(*, keep: bool = False) -> Iterator[Path]:
    """A temporary ETUDE_HOME, with ETUDE_TRACK_DIR inside it, for the duration.

    Both are set in this process's environment, so the workers it starts and
    every reader of the default store use it. Removed afterwards unless `keep`.
    """
    real = home()
    folder = Path(tempfile.mkdtemp(prefix="etude-smoke-"))
    for name in _SHARED:
        (real / name).mkdir(parents=True, exist_ok=True, mode=0o700)
        (folder / name).symlink_to(real / name, target_is_directory=True)
    saved = {name: os.environ.get(name) for name in _MOVED}
    os.environ["ETUDE_HOME"] = str(folder)
    os.environ["ETUDE_TRACK_DIR"] = str(folder / "track")
    try:
        yield folder
    finally:
        for name, value in saved.items():
            if value is None:
                os.environ.pop(name, None)
            else:
                os.environ[name] = value
        if keep:
            print(f"smoke: kept {folder}", file=sys.stderr, flush=True)
        else:
            shutil.rmtree(folder, ignore_errors=True)  # removes the links, not what they share


def tiny(job: Job) -> Job | None:
    """The job with its smoke form's overrides, or None when it declares none."""
    if job.smoke is None:
        return None
    # The form's own values, not a dump of them: model_copy does not validate.
    overrides = {name: value for name, value in job.smoke if value is not None}
    # Tiny training runs use this computer's owned pool and need a finite allowance.
    return job.model_copy(update={"max_hours": job.max_hours or 1.0, **overrides, "smoke": None})


@dataclass(frozen=True)
class Trained:
    """A job's train step, with its tiny run while the smoke's home still exists."""

    job: str  # `job_id`
    step: SmokeStep
    run: str | None = None  # in the smoke's own launcher, which is deleted with it


@dataclass(frozen=True)
class Smoked:
    """What a smoke did: each job's train step, by `job_id`, and the file's other steps."""

    train: Mapping[str, SmokeStep] = field(default_factory=dict)
    rest: tuple[SmokeStep, ...] = ()

    def stamp(self, runs: Sequence[RunRequest]) -> list[RunRequest]:
        """`runs`, each with its own job's train step and the rest as its smoke."""
        stamped = []
        for run in runs:
            own = self.train.get(job_id(run.job))
            steps = [*self.rest] if own is None else [own, *self.rest]
            stamped.append(run.model_copy(update={"smoke": Smoke(steps=tuple(steps))}))
        return stamped


def smoke_train(runs: Sequence[RunRequest], folder: Path) -> list[Trained]:
    """Each distinct job of `runs` (seeds dropped) run tiny here, one after another.

    `folder` is a `smoke_home`. A job without a smoke form is `not_smoked`. The
    first that does not succeed prints its job's output and raises
    `LauncherError` naming it.
    """
    distinct: dict[str, RunRequest] = {}
    for run in runs:
        run.job.require_budget()
        distinct.setdefault(job_id(run.job), run)
    return [_train(folder / "sessions", key, run) for key, run in distinct.items()]


def _train(sessions: Path, key: str, run: RunRequest) -> Trained:
    name = run.job.name or "job"
    job = tiny(run.job)
    if job is None:
        return Trained(
            job=key,
            step=SmokeStep(step="train", name=name, outcome="not_smoked", detail="no smoke form"),
        )
    started = time.monotonic()
    frozen = freeze(RunRequest(job=job, seed=run.seed, params=dict(run.params)))
    assert frozen.id is not None  # freeze assigns the run's address
    home, attempt = _session(sessions, frozen)
    with (home / "session.log").open("wb") as log:
        # The worker's environment is this one, smoke_home's, without Etude Server's credentials.
        subprocess.run(
            [sys.executable, "-m", "etude", "worker", str(home)],
            cwd=home,
            env={
                **{k: v for k, v in os.environ.items() if not k.startswith("ETUDE_SERVER_")},
                "PYTHONPATH": str(Path(__file__).resolve().parents[2]),
            },
            stdin=subprocess.DEVNULL,
            stdout=log,
            stderr=subprocess.STDOUT,
            check=False,
        )
    seconds = time.monotonic() - started
    journal = home / "attempts" / attempt
    progress = read_progress(journal) if journal.is_dir() else None
    if progress is None or progress.outcome != "succeeded":
        for said in (journal / "log", home / "session.log"):
            if said.is_file():
                sys.stderr.buffer.write(said.read_bytes())
        sys.stderr.flush()
        outcome = "did not start" if progress is None else progress.outcome or "unfinished"
        cause = f" ({progress.cause})" if progress is not None and progress.cause else ""
        raise LauncherError(
            f"smoke train {name}: {outcome}{cause} after {seconds:.1f} s; nothing was submitted"
        )
    step = SmokeStep(step="train", name=name, outcome="passed", seconds=seconds)
    return Trained(job=key, step=step, run=frozen.id)


def _session(sessions: Path, run: RunRequest) -> tuple[Path, str]:
    """A session folder holding the run's one attempt and its source, as a machine receives it."""
    assert run.id is not None
    spec = run.job
    home = sessions / uuid4().hex
    home.mkdir(parents=True, mode=0o700)
    commit = None
    if spec.repo is not None:
        commit = spec.revision
        assert commit is not None  # freeze resolves it
        (home / "sources").mkdir()
        (home / "sources" / f"{commit}.tar").write_bytes(source_archive(spec.repo, commit))
    work = Work(
        attempt=uuid4().hex,
        command=spec.command,
        runtime=spec.runtime,
        prepare=spec.prepare,
        setup=spec.setup,
        cleanup=spec.cleanup,
        cleanup_seconds=spec.cleanup_seconds,
        stop_seconds=spec.stop_seconds,
        # `tiny` gives every smoke a finite allowance; it runs on this computer, an owned machine.
        limit_seconds=math.ceil(spec.require_hours() * 3600),
        limit_kind="out_of_time",
        seed=run.seed,
        until=spec.until,
        config=spec.config,
        repo=spec.repo,
        commit=commit,
        run=run.id,
        job=job_id(spec),
        job_name=spec.name or None,
        experiment=spec.experiment,
        inputs=spec.inputs,
        environment=spec.environment,
    )
    Packet(session=home.name, deadline=None, work=(work,)).place(home, {})
    return home, work.attempt


def show(step: SmokeStep) -> None:
    """One line on stderr for a step, such as `smoke train ppo: passed in 4.1 s`.

    On stderr, so a submission's standard output stays the list of its runs.
    """
    said = f"smoke {step.step}" + (f" {step.name}" if step.name != step.step else "")
    if step.outcome == "passed":
        said += f": passed in {step.seconds or 0:.1f} s"
    else:
        said += ": not smoked" if step.outcome == "not_smoked" else ": skipped"
    print(said + (f" ({step.detail})" if step.detail else ""), file=sys.stderr, flush=True)
