"""Drive one experiment from its declarations to delivered results and a report.

The attached loop observes before admitting work. It uses the scheduler's
retained evidence and owns cancellation only for runs it submitted.
"""

from __future__ import annotations

import math
import os
import shlex
import signal
import subprocess
import sys
import time
import webbrowser
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from functools import partial
from pathlib import Path
from types import FrameType

from typer import BadParameter

from etude.deadline import limit_time, remaining
from etude.errors import LauncherError, RetryRequested, explain, sanitize
from etude.experiment import find_eval_groups
from etude.launch import client
from etude.launch.commands import ProviderKind
from etude.launch.errors import SchemaAdvanced
from etude.launch.listing import describe_status
from etude.launch.logs import LogCursor
from etude.launch.records import RunObservation, Standing
from etude.launch.remote_controller import selected
from etude.launch.rental import AutomaticRental
from etude.launch.scheduler.loop import Pacer, pace_state
from etude.launch.target import ConfiguredTarget
from etude.page import Page, Pages, render, target, write
from etude.reconciler.advance import FailedTraining, Pass, advance
from etude.reconciler.declarations import require_training_options
from etude.reconciler.experiment import (
    ExperimentCommand,
    ExperimentFile,
    read_experiment,
    require_jobs,
    show_resume,
)
from etude.reconciler.local import train, training_source
from etude.reconciler.source import open_source
from etude.spec import Until
from etude.stopping import Stopped
from etude.storage import DirectoryStorage, Storage
from etude.storage_timeout import StorageUnavailable

_PASS_SECONDS = 60.0
_SETUP_LINES = 20
_UNFINISHED = 75


@dataclass(frozen=True)
class _TrainingSelection:
    job: str | None = None
    seed: int | None = None
    resume: bool = False
    until: Until | None = None


def complete(
    file: Path,
    given: Sequence[str],
    *,
    experiment: str | None,
    job: str | None,
    seed: int | None,
    resume: bool,
    until: Until | None,
    pool: str | None,
    rent: str | None,
    source: str | None,
    detach: bool,
    timeout: float | None,
    open_: bool,
    retry_failed: bool,
    gpu: str | None,
    provider: ProviderKind | None,
    spot: bool,
    quote: bool,
) -> int:
    """Run declared work through cleanup, or return after its first pass."""
    if timeout is not None and (not math.isfinite(timeout) or timeout <= 0):
        raise BadParameter("must be positive and finite", param_hint="--timeout")
    configured = pool is not None or rent is not None
    launched = configured or gpu is not None
    if gpu is not None and configured:
        raise BadParameter("--gpu cannot be combined with --pool or --rent")
    if gpu is None and (provider is not None or spot):
        raise BadParameter("--provider and --spot require --gpu")
    if provider == "colab":
        raise BadParameter("configure Colab as an on-demand and use --rent NAME")
    if quote and not launched:
        raise BadParameter("--quote needs --gpu, --rent or --pool")
    if not resume and (job is not None or seed is not None or until is not None):
        raise BadParameter("--job, --seed and --until need --resume")
    if resume and quote:
        raise BadParameter("--resume cannot be combined with --quote")
    if detach and not launched:
        raise BadParameter("--detach needs --gpu, --rent or --pool")
    if gpu is not None and selected():
        raise LauncherError(
            "--gpu uses this computer's launcher; configure an on-demand on the server "
            "and use --rent NAME"
        )
    if source is None and gpu is not None:
        source = os.environ.get("ETUDE_STORAGE")

    selection = _TrainingSelection(job=job, seed=seed, resume=resume, until=until)
    run_command = partial(
        ExperimentCommand(file, given).format,
        "run",
        pool=pool,
        rent=rent,
        gpu=gpu,
        provider=provider,
        source=source,
        experiment=experiment,
        spot=spot,
        retry_failed=retry_failed,
        open=open_,
        quote=quote,
    )
    reattach = run_command()
    selected_reattach = run_command(
        job=job, seed=seed, resume=resume, until=None if until is None else str(until)
    )

    submitted: list[str] = []
    unfinished: list[str] = []
    label = experiment or file.stem
    try:
        with limit_time(timeout), _check_storage_deadline():
            definition = read_experiment(file.resolve(), experiment=experiment)
            label = definition.name  # A symlink can have a different stem.
            require_training_options(given, definition)
            if resume and definition.training is None and (launched or definition.train is None):
                raise BadParameter("training options need a training recipe")
            if not launched:
                if definition.train is None:
                    require_jobs(definition)
                return _complete_here(
                    definition,
                    given,
                    source,
                    experiment,
                    open_,
                    retry_failed,
                    selection=selection,
                    reattach=reattach,
                )
            require_jobs(definition)
            scoped = source is None or gpu is not None
            launch_target: ConfiguredTarget | AutomaticRental
            if gpu is None:
                launch_target = ConfiguredTarget(pool=pool, rent=rent, refresh_quote=False)
                storage = open_source(source, target=launch_target)
            else:
                launch_target = AutomaticRental(
                    gpu,
                    provider=provider,
                    spot=spot,
                    source=source,
                )
                storage = open_source(launch_target.storage)
            if quote:
                seen = client.standing(label)
                if isinstance(launch_target, AutomaticRental):
                    launch_target.follow(seen)
                result = advance(
                    definition,
                    source=storage,
                    given=given,
                    target=launch_target,
                    retry_failed=retry_failed,
                    scoped=scoped,
                    retained=seen,
                    quote=True,
                )
                remaining()
                return int(bool(result.refused))
            return _follow(
                definition,
                given,
                storage,
                submitted,
                unfinished,
                target=launch_target,
                retry_failed=retry_failed,
                scoped=scoped,
                selection=selection,
                reattach=reattach,
                selected_reattach=selected_reattach,
                detach=detach,
                open_=open_,
            )
    except (TimeoutError, subprocess.TimeoutExpired) as error:
        if timeout is None:
            raise LauncherError(explain(error)) from error
        print(f"{label}: {explain(error)}; work was left in place", flush=True)
        if detach and not submitted:
            print("no new runs submitted", flush=True)
        if unfinished:
            print(f"unfinished: {', '.join(unfinished)}", flush=True)
        print(f"continue with {reattach if submitted else selected_reattach}", flush=True)
        return _UNFINISHED
    except KeyboardInterrupt:
        return _interrupt(
            label,
            submitted,
            reattach if submitted else selected_reattach,
            launched=launched and not quote,
        )


@contextmanager
def _check_storage_deadline() -> Iterator[None]:
    """Report caller expiry even when a transport wraps it in a storage error."""
    try:
        yield
    except StorageUnavailable:
        remaining()
        raise


def _complete_here(
    definition: ExperimentFile,
    given: Sequence[str],
    source: str | None,
    experiment: str | None,
    open_: bool,
    retry_failed: bool,
    *,
    selection: _TrainingSelection,
    reattach: str,
) -> int:
    trains = definition.training is not None or definition.train is not None
    storage = training_source(source) if trains else open_source(source)
    directory = storage.root if isinstance(storage, DirectoryStorage) else None
    report = _Report(definition, storage, open_=open_)
    training = 0
    if trains:
        assert directory is not None
        training = train(
            definition,
            given=given,
            experiment=experiment,
            job=selection.job,
            seed=selection.seed,
            resume=selection.resume,
            until=selection.until,
            reattach=reattach,
            directory=directory,
        )
        if training == _UNFINISHED:
            report.show((), final=True)
            remaining()
            return training
    if definition.eval is not None:
        try:
            result = advance(
                definition,
                source=storage,
                directory=directory,
                retry_failed=retry_failed,
                scoped=source is None,
                retained=(),
                declare_local=not trains,
            )
        except Stopped:
            remaining()
            print(f"continue with {reattach}", flush=True)
            report.show((), final=True)
            return _UNFINISHED
        except RetryRequested:
            remaining()  # A local eval can report a retry when the caller's deadline stops it.
            raise
        result.require_eval_delivery()
        failed = any(each.failed for each in result.tournaments)
    else:
        failed = False
    remaining()
    report.show((), final=True)
    return int(bool(training or failed))


def _follow(
    definition: ExperimentFile,
    given: Sequence[str],
    source: Storage,
    submitted: list[str],
    unfinished: list[str],
    *,
    target: ConfiguredTarget | AutomaticRental,
    retry_failed: bool,
    scoped: bool,
    selection: _TrainingSelection,
    reattach: str,
    selected_reattach: str,
    detach: bool,
    open_: bool,
) -> int:
    report = _Report(definition, source, open_=open_)
    observed = client.observe_runs(definition.name)
    pacer = Pacer()
    stream = _RunStream()
    pass_at = time.monotonic()
    stream.watch(*observed.consoles)
    while True:
        active = observed.active
        finishing = observed.finishing
        unfinished[:] = [item.record.id for item in active]
        remaining()
        stream.show(observed)
        result: Pass | None = None
        # Checkpoint passes are periodic during training. When the last rental
        # is gone, reconcile immediately before declaring the experiment done.
        due = time.monotonic() >= pass_at if active else not finishing
        if due and isinstance(target, AutomaticRental):
            due = target.follow(observed.runs) or not active
        if due:
            with _defer_interrupt():
                result = advance(
                    definition,
                    source=source,
                    given=given,
                    target=target,
                    queued=bool(active),
                    retry_failed=retry_failed,
                    scoped=scoped,
                    retained=observed.runs,
                    job=selection.job,
                    seed=selection.seed,
                    resume="unfinished"
                    if selection.resume and selection.until is None
                    else selection.resume,
                    until=selection.until,
                )
                submitted.extend(result.submitted)
                unfinished.extend(result.submitted)
                stream.watch(*result.submitted)
            pass_at = time.monotonic() + _PASS_SECONDS
            if selection.resume:
                selection = _TrainingSelection()
                if not unfinished and not finishing:
                    continue  # A selected pass never decides whether the experiment is done.
        if detach and unfinished:
            return _detach(
                definition.name, result, selected_reattach if selection.resume else reattach
            )
        if not unfinished and not finishing:
            assert result is not None
            return _finish(definition.name, result, observed.runs, stream, report, reattach)
        if result is not None and result.has_results:
            report.show(observed.runs, final=False)
        observed = _refresh(definition.name, pacer, active, stream.positions())
        next_active = observed.active
        active_ids = {item.record.id for item in active}
        next_ids = {item.record.id for item in next_active}
        # A tick plans before it confirms deletions. Give queued work a tick
        # with the slot already free before deciding it cannot move.
        if (
            next_active
            and not finishing
            and not observed.finishing
            and active_ids == next_ids
            and all(item.status.phase == "queued" for item in (*active, *next_active))
            and all(item.status.blocked for item in next_active)
        ):
            for item in next_active:
                run = item.record.id
                print(
                    sanitize(
                        f"{run}: {item.status.phase_and_clock()}\n"
                        f"cancel with {shlex.join(['etude', 'cancel', run])}"
                    ),
                    file=sys.stderr,
                )
            report.show(observed.runs, final=True)
            return 1
        if active_ids - next_ids:
            pass_at = time.monotonic()
        if next_active or observed.finishing:
            _pause(pacer, next_active)


def _detach(experiment: str, result: Pass | None, reattach: str) -> int:
    print(f"{experiment}: detached", flush=True)
    if result is None or not result.submitted:
        print("no new runs submitted", flush=True)
    print(f"continue with {reattach}", flush=True)
    wait = shlex.join(["etude", "wait", "--experiment", experiment])
    print(
        f"use {wait} to finish submitted work and clean up. "
        "Otherwise, rentals can stay up until their deadlines.",
        flush=True,
    )
    if result is not None:
        result.require_eval_delivery()
        if result.refused or result.failed_training:
            return 1
    return _UNFINISHED


def _finish(
    experiment: str,
    result: Pass,
    seen: tuple[Standing, ...],
    stream: _RunStream,
    report: _Report,
    reattach: str,
) -> int:
    ids = tuple(item.record.id for item in seen)
    settled = client.wait(*ids, timeout=remaining()) if ids else []
    if positions := stream.positions():
        stream.show(client.observe_runs(experiment, positions), final=True)
    if result.failed_training:
        _show_training_retries(result.failed_training, reattach)
    report.show(seen, final=True)
    summary = []
    if limit := client.limit(experiment):
        summary.append(limit.format_committed(show_limit=True))
    if any(status.rental_ended is True for status in settled):
        summary.append("rented machines deleted")
    if summary:
        print(f"{experiment}: {', '.join(summary)}", flush=True)
    result.require_eval_delivery()
    return int(
        bool(
            result.refused
            or result.failed_training
            or any(each.new or each.running or each.failed for each in result.tournaments)
        )
    )


def _show_training_retries(
    failures: Sequence[FailedTraining],
    reattach: str,
) -> None:
    for failure in failures:
        if failure.prior.standing is None:
            print(f"Resume {failure.prior.address} on the launcher that holds its run record.")
    if len(failures) == 1:
        (failure,) = failures
        show_resume(reattach, job=failure.job, seed=failure.seed)
    else:
        show_resume(reattach)


def _refresh(
    experiment: str, pacer: Pacer, active: Sequence[Standing], positions: dict[str, dict[str, int]]
) -> RunObservation:
    previous_error: str | None = None
    while True:
        try:
            return client.observe_runs(experiment, positions, refresh=True)
        except (TimeoutError, SchemaAdvanced):
            raise
        except (OSError, StorageUnavailable, LauncherError) as failure:
            message = explain(failure)
            if previous_error != message:
                print(f"{experiment}: {message}", file=sys.stderr, flush=True)
                previous_error = message
            _pause(pacer, active)


def _pause(pacer: Pacer, active: Sequence[Standing]) -> None:
    delay = pacer.delay(pace_state([item.status for item in active], ()))
    time.sleep(remaining(delay) or 0.0)


@contextmanager
def _defer_interrupt() -> Iterator[None]:
    """Let an admission return its run IDs before handling the first Ctrl-C."""
    interrupted = False

    def stop(signum: int, frame: FrameType | None) -> None:
        nonlocal interrupted
        if interrupted:
            raise KeyboardInterrupt()
        interrupted = True

    previous = signal.signal(signal.SIGINT, stop)
    try:
        yield
    finally:
        signal.signal(signal.SIGINT, previous)
        if interrupted:
            raise KeyboardInterrupt()


def _interrupt(label: str, submitted: Sequence[str], reattach: str, *, launched: bool) -> int:
    try:
        if submitted:
            print(f"{label}: cancelling {', '.join(submitted)} and waiting for cleanup", flush=True)
            for run in submitted:
                if not client.cancel(run).done:
                    print(f"{run}: cancellation requested", flush=True)
            client.wait(*submitted)
        seen = client.standing(label) if launched else ()
        interrupted = tuple(
            row
            for row in seen
            if row.record.id in submitted and row.status.outcome not in (None, "succeeded")
        )
        if len(interrupted) > len(find_eval_groups(interrupted)):
            show_resume(reattach)
        if any(not row.status.done for row in seen):
            print(f"continue with {reattach}", flush=True)
            print(shlex.join(["etude", "cancel", "--experiment", label]), flush=True)
            return _UNFINISHED
        if submitted:
            return 1
        print(f"continue with {reattach}", flush=True)
        return _UNFINISHED
    except (KeyboardInterrupt, LauncherError, OSError, StorageUnavailable) as error:
        if not isinstance(error, KeyboardInterrupt):
            print(explain(error), file=sys.stderr, flush=True)
        print(shlex.join(["etude", "wait", "--experiment", label]), flush=True)
        return _UNFINISHED


class _Report:
    def __init__(self, definition: ExperimentFile, source: Storage, *, open_: bool) -> None:
        self.definition = definition
        self.pages = Pages(source)
        self.path = target(source, definition.name)
        self.open = open_
        self.page: Page | None = None

    def show(self, seen: tuple[Standing, ...], *, final: bool) -> None:
        page = self.pages.build(self.definition, retained=seen, allow_empty=True)
        if page == self.page and not final:
            return
        write(render(page, refresh=None if final else _PASS_SECONDS), self.path)
        # A path first shown mid-run is repeated at the end, where a reader looks.
        if self.page is None or final:
            print(f"report: {self.path}", flush=True)
        if self.page is None and self.open:
            webbrowser.open(self.path.resolve().as_uri())
        self.page = page


class _RunStream:
    def __init__(self) -> None:
        self.cursors: dict[str, LogCursor] = {}
        self.status: dict[str, str] = {}
        self.partial: dict[str, str] = {}
        self.errors: dict[str, str] = {}
        self.setup: set[str] = set()

    def watch(self, *runs: str) -> None:
        for run in runs:
            self.cursors.setdefault(run, LogCursor())

    def positions(self) -> dict[str, dict[str, int]]:
        return {run: cursor.positions for run, cursor in self.cursors.items()}

    def show(self, observed: RunObservation, *, final: bool = False) -> None:
        for item in observed.runs:
            status = item.status
            run = status.run
            if run not in self.cursors:
                continue
            line = describe_status(
                status.model_copy(update={"delivery_age_seconds": None}), item.record
            )
            if self.status.get(run) != line:
                print(f"{run}  {line}", flush=True)
                self.status[run] = line
            snapshot = observed.consoles[run]
            cursor = self.cursors[run]
            for stream in snapshot.streams:
                if stream.producer == "job":
                    body = self.partial.pop(stream.id, "") + "".join(cursor.changes(stream))
                    if body and not (
                        stream.complete
                        or (status.done and snapshot.settled)
                        or final
                        or body.endswith("\n")
                    ):
                        whole, newline, self.partial[stream.id] = body.rpartition("\n")
                        body = whole + newline
                    for row in body.splitlines():
                        print(f"{run} | {row}", flush=True)
                elif text := stream.text:
                    if stream.id not in self.setup:
                        for row in text.splitlines()[-_SETUP_LINES:]:
                            print(f"{run} | {stream.producer} | {row}", flush=True)
                        self.setup.add(stream.id)
                    cursor.positions[stream.id] = stream.position
                self._error(run, stream.id, stream.retrieval_error)
            if status.done and (snapshot.settled or final):
                del self.cursors[run]

    def _error(self, run: str, key: str, error: str | None) -> None:
        if error is None:
            self.errors.pop(key, None)
        elif self.errors.get(key) != error:
            print(f"{run} | log retrieval failed: {error}", file=sys.stderr, flush=True)
            self.errors[key] = error
