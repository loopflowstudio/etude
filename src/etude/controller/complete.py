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
from pathlib import Path
from types import FrameType

from typer import BadParameter

from etude.controller.advance import Pass, advance
from etude.controller.declarations import require_training_options
from etude.controller.experiment import Experiment, read_experiment, require_jobs
from etude.controller.local import train, training_source
from etude.controller.source import open_source, resolve_source, source_for
from etude.deadline import limit_time, remaining
from etude.errors import LauncherError, RetryRequested, explain, sanitize
from etude.launch import client
from etude.launch.commands import ProviderKind
from etude.launch.errors import SchemaAdvanced
from etude.launch.listing import describe_status
from etude.launch.logs import LogCursor
from etude.launch.records import Standing
from etude.launch.rental import AutomaticRental
from etude.launch.scheduler.loop import Pacer, pace_state
from etude.launch.server import selected
from etude.launch.target import ConfiguredTarget
from etude.page import Page, Pages, render, target, write
from etude.storage import DirectoryStorage, Storage
from etude.storage_timeout import StorageUnavailable

_PASS_SECONDS = 60.0
_SETUP_LINES = 20
_UNFINISHED = 75


def complete(
    file: Path,
    given: Sequence[str],
    *,
    experiment: str | None,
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
    if detach and not launched:
        raise BadParameter("--detach needs --gpu, --rent or --pool")
    if gpu is not None and selected():
        raise LauncherError(
            "--gpu uses this computer's launcher; configure an on-demand on the server "
            "and use --rent NAME"
        )
    if source is None and gpu is not None:
        source = os.environ.get("ETUDE_STORAGE")

    def reattach() -> str:
        flags = [
            flag
            for name, value in (
                ("--pool", pool),
                ("--rent", rent),
                ("--gpu", gpu),
                ("--provider", provider),
                ("--source", source),
                ("--experiment", experiment),
            )
            if value is not None
            for flag in (name, value)
        ]
        if spot:
            flags.append("--spot")
        if retry_failed:
            flags.append("--retry-failed")
        if open_:
            flags.append("--open")
        if quote:
            flags.append("--quote")
        return shlex.join(["etude", "run", str(file), *flags, *given])

    submitted: list[str] = []
    unfinished: list[str] = []
    label = experiment or file.stem
    try:
        with limit_time(timeout):
            definition = read_experiment(file.resolve(), experiment=experiment)
            require_training_options(given, definition)
            if not launched:
                if definition.train is None:
                    require_jobs(definition)
                return _complete_here(
                    file,
                    definition,
                    given,
                    source,
                    experiment,
                    open_,
                    retry_failed,
                    reattach=reattach(),
                )
            require_jobs(definition)
            scoped = source is None or gpu is not None
            launch_target: ConfiguredTarget | AutomaticRental
            if gpu is None:
                launch_target = ConfiguredTarget(pool=pool, rent=rent, refresh_quote=False)
                location = source_for(launch_target, source)
            else:
                automatic = AutomaticRental(
                    gpu,
                    provider=provider,
                    spot=spot,
                    source=source,
                )
                launch_target = automatic
                location = automatic.storage
            seen = client.standing(label)
            storage = open_source(location)
            if quote:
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
            report = _Report(definition, storage, open_=open_)
            return _follow(
                file,
                definition,
                given,
                storage,
                report,
                seen,
                submitted,
                unfinished,
                target=launch_target,
                retry_failed=retry_failed,
                scoped=scoped,
                source_option=source,
                reattach=reattach(),
                detach=detach,
            )
    except (TimeoutError, subprocess.TimeoutExpired) as error:
        if timeout is None:
            raise LauncherError(explain(error)) from error
        print(f"{label}: {explain(error)}; work was left in place", flush=True)
        if detach and not submitted:
            print("no new runs submitted", flush=True)
        if unfinished:
            print(f"unfinished: {', '.join(unfinished)}", flush=True)
        print(f"continue with {reattach()}", flush=True)
        return _UNFINISHED
    except KeyboardInterrupt:
        return _interrupt(label, submitted, reattach(), launched=launched and not quote)


def _complete_here(
    file: Path,
    definition: Experiment,
    given: Sequence[str],
    source: str | None,
    experiment: str | None,
    open_: bool,
    retry_failed: bool,
    *,
    reattach: str,
) -> int:
    trains = definition.training is not None or definition.train is not None
    storage = training_source(source) if trains else open_source(resolve_source(source))
    directory = storage.root.resolve() if isinstance(storage, DirectoryStorage) else None
    if directory is not None and not trains:
        storage = DirectoryStorage(directory)
    report = _Report(definition, storage, open_=open_)
    training = 0
    if trains:
        assert directory is not None
        training = train(
            file,
            definition=definition,
            given=given,
            experiment=experiment,
            reattach=reattach,
            directory=directory,
        )
        if training == _UNFINISHED:
            report.show((), final=True)
            remaining()
            return training
        if training:
            work = "finish eval and write" if definition.eval is not None else "write"
            print(f"{work} the report with:", flush=True)
            print(reattach, flush=True)
    if definition.eval is not None:
        try:
            result = advance(
                definition,
                source=storage,
                directory=directory,
                retry_failed=retry_failed,
                scoped=source is None,
                retained=(),
            )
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
    file: Path,
    definition: Experiment,
    given: Sequence[str],
    source: Storage,
    report: _Report,
    seen: tuple[Standing, ...],
    submitted: list[str],
    unfinished: list[str],
    *,
    target: ConfiguredTarget | AutomaticRental,
    retry_failed: bool,
    scoped: bool,
    source_option: str | None,
    reattach: str,
    detach: bool,
) -> int:
    pacer = Pacer()
    stream = _RunStream()
    result: Pass | None = None
    pass_at = time.monotonic()
    error: str | None = None
    active = _active(seen)
    stream.watch.update(item.record.id for item in active)
    while True:
        unfinished[:] = [item.record.id for item in active]
        remaining()
        stream.show(seen)
        submitted_now = False
        finishing = any(item.status.rental_ended is False for item in seen)
        passed = (bool(active) or not finishing) and time.monotonic() >= pass_at
        if passed and isinstance(target, AutomaticRental):
            target.follow(seen)
            passed = not active or target.rent is not None
        if passed:
            with _defer_interrupt():
                result = advance(
                    definition,
                    source=source,
                    given=given,
                    target=target,
                    queued=bool(active),
                    retry_failed=retry_failed,
                    scoped=scoped,
                    retained=seen,
                )
                submitted.extend(result.submitted)
                unfinished.extend(result.submitted)
                stream.watch.update(result.submitted)
                submitted_now = bool(result.submitted)
            pass_at = time.monotonic() + _PASS_SECONDS
        running = bool(active or submitted_now)
        if detach and running:
            print(f"{definition.name}: detached", flush=True)
            if not submitted_now:
                print("no new runs submitted", flush=True)
            print(f"continue with {reattach}", flush=True)
            wait = shlex.join(["etude", "wait", "--experiment", definition.name])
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
        if not running and not finishing:
            assert result is not None
            ids = tuple(item.record.id for item in seen)
            if ids:
                client.wait(*ids, timeout=remaining())
                stream.show(seen, final=True)
            records = {item.record.id: item.record.launch for item in seen}
            retry_targets: set[tuple[str | None, str | None]] = set()
            for request in result.failed_training:
                launch = records.get(request.id) if request.id is not None else None
                if launch is not None:
                    pool, rent = launch.pool, launch.rent
                elif isinstance(target, ConfiguredTarget):
                    pool, rent = target.pool, target.rent
                else:
                    pool, rent = None, "NAME"
                    print("Replace --rent NAME with the target originally used for this run.")
                if launch is None:
                    print(f"Resume {request.id} on the launcher that holds its run record.")
                retry_target = (pool, rent)
                command = "queue" if retry_target in retry_targets else "launch"
                retry_targets.add(retry_target)
                # The recorded automatic rental already selects its bucket and region.
                resume_source = (
                    None
                    if isinstance(target, AutomaticRental) and rent is not None
                    else source_option
                )
                flags = (
                    *(("--pool", pool) if pool is not None else ()),
                    *(("--rent", rent) if rent is not None else ()),
                    *(("--source", resume_source) if resume_source is not None else ()),
                    "--experiment",
                    definition.name,
                    "--job",
                    request.job.name,
                    "--seed",
                    str(request.seed),
                    "--resume",
                )
                print(shlex.join(["etude", command, str(file), *flags, *given]))
            if result.failed_training:
                work = "write the report and clean up"
                if definition.eval is not None:
                    work = f"finish eval, {work}"
                print(f"After submitting the retries, run the following command to {work}.")
                print(reattach, flush=True)
            report.show(seen, final=True)
            if limit := client.limit(definition.name):
                print(f"{definition.name}: {limit.format_committed(show_limit=True)}", flush=True)
            result.require_eval_delivery()
            return int(
                bool(
                    result.refused
                    or result.failed_training
                    or any(each.new or each.running or each.failed for each in result.tournaments)
                )
            )
        if passed and result is not None and result.has_results:
            report.show(seen, final=False)
        while True:
            try:
                fresh = client.refresh_standing(definition.name)
            except (OSError, StorageUnavailable, LauncherError) as failure:
                if isinstance(failure, (TimeoutError, SchemaAdvanced)):
                    raise
                message = explain(failure)
                if error != message:
                    print(f"{definition.name}: {message}", file=sys.stderr, flush=True)
                error = message
                _pause(pacer, active)
            else:
                error = None
                break
        next_active = _active(fresh)
        next_finishing = any(item.status.rental_ended is False for item in fresh)
        # A tick plans before it confirms deletions. Give queued work a tick
        # with the slot already free before deciding it cannot move.
        if (
            next_active
            and not finishing
            and not next_finishing
            and all(item.status.phase == "queued" for item in (*active, *next_active))
            and all(item.status.blocked for item in next_active)
            and [item.record.id for item in active] == [item.record.id for item in next_active]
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
            report.show(fresh, final=True)
            return 1
        if set(item.record.id for item in active) - {item.record.id for item in next_active}:
            pass_at = time.monotonic()
        if submitted_now and not next_active:
            pass_at = time.monotonic()
        if finishing and not next_active and not next_finishing:
            pass_at = time.monotonic()
        seen, active = fresh, next_active
        if active or next_finishing:
            _pause(pacer, active)


def _active(seen: Sequence[Standing]) -> tuple[Standing, ...]:
    return tuple(item for item in seen if not item.status.done)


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
        if launched and any(not row.status.done for row in client.standing(label)):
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
    def __init__(self, definition: Experiment, source: Storage, *, open_: bool) -> None:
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
        if self.page is None:
            print(f"report: {self.path}", flush=True)
            if self.open:
                webbrowser.open(self.path.resolve().as_uri())
        self.page = page


class _RunStream:
    def __init__(self) -> None:
        self.watch: set[str] = set()
        self.cursor = LogCursor()
        self.status: dict[str, str] = {}
        self.partial: dict[str, str] = {}
        self.errors: dict[str, str] = {}
        self.setup: set[str] = set()

    def show(self, seen: tuple[Standing, ...], *, final: bool = False) -> None:
        for item in seen:
            status = item.status
            run = status.run
            if run not in self.watch:
                continue
            line = describe_status(
                status.model_copy(update={"delivery_age_seconds": None}), item.record
            )
            if self.status.get(run) != line:
                print(f"{run}  {line}", flush=True)
                self.status[run] = line
            try:
                snapshot = client.logs(run=run)
            except (LauncherError, StorageUnavailable, OSError) as error:
                if isinstance(error, TimeoutError):
                    raise
                self._error(run, run, explain(error))
                continue
            self.errors.pop(run, None)
            jobs = {
                stream.session
                for stream in snapshot.streams
                if stream.producer == "job" and stream.received
            }
            ended = {
                stream.session
                for stream in snapshot.streams
                if stream.producer == "job"
                and (status.phase in {"queued", "done"} or stream.attempt != status.attempt)
            }
            for stream in snapshot.streams:
                if stream.producer == "job":
                    body = self.partial.pop(stream.id, "") + "".join(self.cursor.changes(stream))
                    if not (
                        stream.complete
                        or (status.done and snapshot.settled)
                        or final
                        or body.endswith("\n")
                    ):
                        whole, newline, self.partial[stream.id] = body.rpartition("\n")
                        body = whole + newline
                    for row in body.splitlines():
                        print(f"{run} | {row}", flush=True)
                elif (
                    stream.session in ended
                    and stream.session not in jobs
                    and stream.id not in self.setup
                    and stream.text
                ):
                    for row in stream.text.splitlines()[-_SETUP_LINES:]:
                        print(f"{run} | {stream.producer} | {row}", flush=True)
                    self.setup.add(stream.id)
                self._error(run, stream.id, stream.retrieval_error)
            if status.done and (snapshot.settled or final):
                self.watch.remove(run)

    def _error(self, run: str, key: str, error: str | None) -> None:
        if error is None:
            self.errors.pop(key, None)
        elif self.errors.get(key) != error:
            print(f"{run} | log retrieval failed: {error}", file=sys.stderr, flush=True)
            self.errors[key] = error
