"""The session side: runs one packet's attempts and journals each one.

Attempts start in the order given, up to `Packet.slots` at once, each in its
own thread with its own folder; they share the machine whole.

Installed separately from the job environment. Run as
`etude session DIRECTORY`. The directory holds
`packet.json` going in and, coming back:

    pid                          this process's id, written by whoever started it
    stop/<attempt>               appears when the attempt should stop
    finish                       appears when no more work will come: end once it is done
    work/<attempt>.json          work added to a kept session after it started
    sources/<commit>.tar         the source each piece of work runs, placed by its service
    attempts/<attempt>/claim     start time; created once, so code starts at most once
    attempts/<attempt>/log       everything the job printed
    attempts/<attempt>/outputs/  what the job wrote to ETUDE_OUTPUT_DIR
    attempts/<attempt>/prepared.json  what its preparation found and did
    attempts/<attempt>/finished.json
    ended                        when this session ended; nothing is written after it

A job is a shell command run in ETUDE_SOURCE_DIR, with its own environment
variables. It reads ETUDE_OUTPUT_DIR, ETUDE_STOP_FILE, ETUDE_DEADLINE, ETUDE_SEED,
ETUDE_UNTIL_CLOCK, ETUDE_UNTIL_VALUE, ETUDE_INPUTS_DIR, ETUDE_TRACK_DIR,
ETUDE_EXPERIMENT, ETUDE_CONFIG and, after a preparation (`etude.launch.worker.prepared`),
ETUDE_PREPARED_DIR, and may report its progress in
`etude-result.json` in its output directory as
`{"clocks": {"steps": 63000, "wall_time_ms": 5400000}}`, with a `tally`
(`etude.launch.records.Tally`) when it counts its work.
ETUDE_UNTIL_CLOCK and ETUDE_UNTIL_VALUE are the job's target.
"""

from __future__ import annotations

import errno
import json
import os
import shutil
import signal
import subprocess
import sys
import tarfile
import tempfile
import threading
import time
from collections import deque
from collections.abc import Callable, Iterator, Mapping, Sequence
from concurrent.futures import Future, ThreadPoolExecutor
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from functools import partial
from pathlib import Path
from types import FrameType
from typing import BinaryIO, Literal
from urllib.parse import unquote, urlsplit

from etude.cache import Cache, Content
from etude.errors import explain, sanitize
from etude.launch.logging import LIMIT, TRUNCATED, Console, log_to
from etude.launch.records import Output, Prepared
from etude.launch.runtime import PROBE, find_python, select_runtime
from etude.launch.schemas import Finished, Packet, Work, read_progress
from etude.launch.storage.files import append_usage, digest, write
from etude.launch.storage.transport import attribute, emit, observe
from etude.launch.worker.prepared import key, prepare
from etude.observations import ConsoleObservation, ServerGrantTarget
from etude.publisher import AttemptPublisher, AttemptState, FilePublisher
from etude.records import (
    RESULT,
    Cause,
    Outcome,
    RunProgress,
    RunRecord,
    clear_outcomes,
    read_result,
)
from etude.spec import Input, Record, Runtime, number

# Set when the worker is told to end: running phases stop as they would at SIGTERM.
_halt = threading.Event()


def _now() -> datetime:
    return datetime.now(UTC)


def remove_tree(path: Path) -> None:
    """Best-effort deletion of a scratch file or directory tree, including read-only entries."""
    if not path.exists() and not path.is_symlink():
        return
    try:
        if path.is_symlink() or not path.is_dir():
            path.unlink(missing_ok=True)
            return

        root = path.resolve()

        def _writable(func: Callable[[str], object], target: str, exc: BaseException) -> None:
            if isinstance(exc, PermissionError):
                entry = Path(target)
                parent = entry.parent
                if not parent.is_symlink() and parent.resolve().is_relative_to(root):
                    os.chmod(parent, 0o700)
                if not entry.is_symlink() and entry.is_dir():
                    os.chmod(entry, 0o700)
                func(target)
                return
            if not isinstance(exc, FileNotFoundError):
                raise exc

        shutil.rmtree(path, onexc=_writable)
    except OSError:
        pass


def _finish(
    home: Path, outcome: Outcome, cause: Cause | None = None, code: int | None = None
) -> None:
    outputs = home / "outputs"
    files = (
        sorted(
            p
            for p in outputs.rglob("*")
            if p.is_file() and not p.is_symlink() and p.resolve().is_relative_to(outputs.resolve())
        )
        if outputs.is_dir()
        else []
    )
    result = read_result(outputs)
    prepared = home / "prepared.json"
    record = Finished(
        finished_at=_now(),
        outcome=outcome,
        cause=cause,
        clocks=result.clocks,
        tally=result.tally,
        writers=result.writers,
        exit_code=code,
        prepared=Prepared.model_validate_json(prepared.read_text()) if prepared.exists() else None,
        outputs=tuple(
            Output(
                name=p.relative_to(outputs).as_posix(),
                sha256=digest(p),
                size_bytes=p.stat().st_size,
            )
            for p in files
            if p != outputs / RESULT
        ),
    )
    # Nothing above reads the working trees or input links, and removing them first frees
    # the space finished.json needs when the job or its layout filled the disk.
    for scratch in ("src", "prepared-source", "prepared-inputs", "inputs"):
        remove_tree(home / scratch)
    write(home / "finished.json", record.model_dump_json())


def _lay_out(session: Path, home: Path, work: Work) -> tuple[dict[str, str], dict[str, Path]]:
    """Lay out source and config, and verify inputs; the job's environment and where inputs are."""
    source = home / "src"
    source.mkdir()
    (home / "outputs").mkdir()
    # Only plain settings cross into the job, and what a GPU needs to be found. No keys.
    environment = {
        name: value
        for name, value in os.environ.items()
        if name in ("PATH", "HOME", "LANG", "TMPDIR", "LD_LIBRARY_PATH")
        or name.startswith(("NVIDIA_", "CUDA_"))
    }
    # The job's own; Etude's names below win.
    environment.update(
        {
            variable.name: variable.value
            for variable in work.environment
            if not variable.name.startswith("ETUDE_SERVER_")
        }
    )
    # The job may activate its own environment; never inherit the client's Python.
    client_bin = Path(sys.executable).parent
    environment["PATH"] = os.pathsep.join(
        part
        for part in environment.get("PATH", os.defpath).split(os.pathsep)
        if Path(part).absolute() != client_bin.absolute()
    )
    # The job runs here: its commit's files, without `.git`.
    environment["ETUDE_SOURCE_DIR"] = str(source)
    if work.commit is not None:
        environment["ETUDE_COMMIT"] = work.commit
    environment["ETUDE_OUTPUT_DIR"] = str(home / "outputs")
    environment["ETUDE_STOP_FILE"] = str(session / "stop" / work.attempt)
    # Where the job's tracking files go: one place on this machine for every
    # run and every attempt, so a second attempt here continues the same files.
    # They are carried to the bucket as they are written when there is one.
    shared = session.parent.parent / "track"
    shared.mkdir(exist_ok=True)
    environment["ETUDE_TRACK_DIR"] = str(shared)
    out = shared / work.run / "out"
    out.mkdir(parents=True, exist_ok=True)
    environment["ETUDE_OUT"] = str(out)
    environment["ETUDE_ATTEMPT"] = work.attempt
    for name, value in (
        ("ETUDE_RUN", work.run.rsplit("/", 1)[-1]),
        ("ETUDE_RUN_ADDRESS", work.run),
        ("ETUDE_RUN_UID", work.run_uid),
        ("ETUDE_JOB", work.job),
        ("ETUDE_JOB_NAME", work.job_name),
        ("ETUDE_EXPERIMENT", work.experiment),
    ):
        if value is not None:
            environment[name] = value
    if work.commit is not None:
        # Whoever made the session put the commit's archive beside it.
        with tarfile.open(session / "sources" / f"{work.commit}.tar") as tar:
            tar.extractall(source, filter="data")
    if work.config is not None:
        (home / "config").write_text(work.config)
        environment["ETUDE_CONFIG"] = str(home / "config")
    held: dict[str, Path] = {}
    with (home / "log").open("a") as log:
        for given in work.inputs:
            began = time.monotonic()
            with (
                observe(partial(append_usage, session)),
                attribute(
                    session=session.name,
                    run=work.run,
                    attempt=work.attempt,
                    purpose="input",
                    key=given.key,
                    sha256=given.sha256,
                ),
            ):
                held[given.name] = input_path(session, shared, given)
            log.write(
                f"inputs: verified {given.name} ({given.size_bytes} bytes,"
                f" {time.monotonic() - began:.1f} s)\n"
            )
    seed_out(out, work.inputs, held)
    if work.seed is not None:
        environment["ETUDE_SEED"] = str(work.seed)
    if work.until is not None:
        environment["ETUDE_UNTIL_CLOCK"] = work.until.clock
        environment["ETUDE_UNTIL_VALUE"] = number(work.until.value)
    return environment, held


def seed_out(out: Path, inputs: Sequence[Input], files: Mapping[str, Path]) -> None:
    """Copy verified initial files into out before any user code starts."""
    for given in inputs:
        if given.out is None:
            continue
        destination = out / given.out
        destination.parent.mkdir(parents=True, exist_ok=True)
        partial = destination.with_name(destination.name + ".partial")
        shutil.copyfile(files[given.name], partial)
        partial.replace(destination)


def _link(folder: Path, held: dict[str, Path]) -> Path:
    """A folder of inputs by name, each a link to the one copy this machine holds."""
    folder.mkdir()
    for name, path in held.items():
        linked = folder / name
        linked.parent.mkdir(parents=True, exist_ok=True)
        try:
            os.link(path, linked)
        except OSError as error:
            if error.errno != errno.EXDEV:
                raise
            linked.symlink_to(path)  # the cache is on another filesystem
    return folder


class Undelivered(ValueError):
    """An input this machine does not hold; another attempt is given it the same way."""


def input_path(session: Path, shared: Path, given: Input) -> Path:
    """Where this machine holds the input's bytes, verified for this attempt before it starts.

    The cache's read-only copy, which the courier holds for the session; else
    content too large for the cache, staged beside the session; else this
    machine's folder for the input's run, its own or relayed to it.
    """
    content = Content(sha256=given.sha256, size_bytes=given.size_bytes)
    held = Cache().held(content)
    if held is not None:
        return held
    places = [session / "inputs" / given.sha256]
    if given.uri is not None:
        source = urlsplit(given.uri)
        if source.scheme == "file" and not source.netloc:
            places.append(Path(unquote(source.path)))
    if given.run is not None:
        places.append(shared / given.run / given.key)
    for path in places:
        if _matches(path, given):
            if path.is_relative_to(shared):
                # Nothing was received for it: this machine already held the run's file.
                emit("REUSE", path.as_uri(), reused=given.size_bytes, completed=True)
            return path
    raise Undelivered(
        f"input {given.name} was not delivered: its bytes did not match its digest,"
        " or this machine has neither storage nor the file"
    )


def _matches(path: Path, given: Input) -> bool:
    """Whether a file on this machine holds the input's bytes."""
    return (
        path.is_file() and path.stat().st_size == given.size_bytes and digest(path) == given.sha256
    )


def _end(process: subprocess.Popen[bytes], deadline: float | None, seconds: float | None) -> None:
    """Request termination within the explicit grace and enclosing work deadline."""
    left = None if deadline is None else max(0.0, deadline - time.monotonic())
    allowance = seconds if left is None else left if seconds is None else min(left, seconds)
    try:
        if allowance is None or allowance > 0:
            os.killpg(process.pid, signal.SIGTERM)
            try:
                process.wait(timeout=allowance)
                return
            except subprocess.TimeoutExpired:
                pass
        os.killpg(process.pid, signal.SIGKILL)
    except ProcessLookupError:
        pass
    except PermissionError:
        # Darwin briefly answers EPERM, not ESRCH, for the group of a leader just
        # reaped while other processes are exiting; that group is already gone.
        if process.returncode is None:
            raise
    # KILL has ended executable work; collect its OS status before closing output.
    process.wait()


class Exit(Record):
    code: int | None
    stopped: Literal["cancelled", "deadline", "planned"] | None = None


def _execute(
    command: list[str],
    *,
    cwd: Path,
    environment: dict[str, str],
    output: BinaryIO,
    errors: BinaryIO,
    stop: Path | None,
    deadline: datetime | None,
    stop_seconds: float | None = None,
) -> Exit:
    latest = (
        None if deadline is None else time.monotonic() + max(0, (deadline - _now()).total_seconds())
    )
    _check_halt(stop)
    cancelled = stop is not None and stop.exists()
    if cancelled or (deadline is not None and _now() >= deadline):
        return Exit(code=None, stopped="cancelled" if cancelled else "deadline")
    process = subprocess.Popen(
        command,
        cwd=cwd,
        env=environment,
        stdin=subprocess.DEVNULL,
        stdout=output,
        stderr=errors,
        start_new_session=True,
    )
    stopped: Literal["cancelled", "deadline", "planned"] | None = None
    try:
        while process.poll() is None:
            _check_halt(stop)
            if stop is not None and stop.exists():
                stopped = "cancelled"
            elif deadline is not None and (
                _now() >= deadline or (latest is not None and time.monotonic() >= latest)
            ):
                stopped = "deadline"
            if stopped is not None:
                break
            time.sleep(0.1)
    finally:
        _end(process, latest, stop_seconds)
    return Exit(code=process.returncode, stopped=stopped)


def _runtime(
    home: Path,
    work: Work,
    runtime: Runtime,
    python: str,
    environment: dict[str, str],
    log: BinaryIO,
    stop: Path,
    deadline: datetime,
) -> Exit:
    executable = find_python(python, environment)
    log.write(sanitize(f"runtime: inspecting {executable}\n").encode())
    log.flush()
    with tempfile.TemporaryFile() as output, tempfile.TemporaryFile() as errors:
        result = _execute(
            [
                executable,
                "-I",
                "-c",
                PROBE,
                json.dumps(sorted(runtime.packages)),
                "cuda" if runtime.cuda is not None else "",
            ],
            cwd=home / "src",
            environment=environment,
            output=output,
            errors=errors,
            stop=stop,
            deadline=deadline,
            stop_seconds=work.stop_seconds,
        )
        errors.seek(0)
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "console"
            with log_to(path):
                console = Console("runtime")
                while body := errors.read(65536):
                    console.write(body)
                console.write(b"", final=True)
            if path.exists():
                log.write(path.read_bytes())
        if result.stopped or result.code:
            return result
        output.seek(0)
        info = select_runtime(runtime, output.read(), environment)
    write(home / "runtime.json", info.model_dump_json())
    log.write(sanitize("runtime: " + info.model_dump_json() + "\n").encode())
    log.flush()
    return result


def _phase(
    name: str,
    command: str,
    *,
    cwd: Path,
    environment: dict[str, str],
    log: BinaryIO,
    stop: Path | None,
    deadline: datetime | None,
    labelled: bool,
    stop_seconds: float | None,
) -> Exit:
    if labelled:
        effective = deadline.isoformat() if deadline else "none"
        log.write(
            f"phase {name}: started; deadline={effective}; stop_seconds={stop_seconds}\n".encode()
        )
        log.flush()
    try:
        result = _execute(
            ["sh", "-c", command],
            cwd=cwd,
            environment={
                **environment,
                "ETUDE_PHASE": name,
                "ETUDE_DEADLINE": deadline.isoformat() if deadline else "",
            },
            output=log,
            errors=log,
            stop=stop,
            deadline=deadline,
            stop_seconds=stop_seconds,
        )
    except (OSError, ValueError, subprocess.SubprocessError) as error:
        log.write((f"phase {name}: failed: " + explain(error) + "\n").encode())
        result = Exit(code=1)
    if labelled:
        log.write(f"phase {name}: {result.stopped or ('exit ' + str(result.code))}\n".encode())
        log.flush()
    return result


@contextmanager
def _prepared(
    home: Path,
    work: Work,
    environment: dict[str, str],
    held: dict[str, Path],
    log: BinaryIO,
    stop: Path,
    limit: datetime,
) -> Iterator[Exit]:
    """Make the job ready: its preparation, reused or built, then its runtime.

    The command sees only the inputs it names; the job's are linked after it.
    The prepared directory stays pinned on this machine while the caller runs.
    """
    preparation = work.prepare
    if preparation is None:
        yield Exit(code=0)
        return

    def note(line: str) -> None:
        log.write(sanitize(line + "\n").encode())
        log.flush()

    declared = {name: held[name] for name in preparation.inputs}
    inputs = _link(home / "prepared-inputs", declared)
    found = key(preparation, home / "src", work.inputs, work.environment)
    source = _keyed_source(home / "src", home / "prepared-source", preparation.paths)
    built = Exit(code=0)

    def build(directory: Path) -> bool:
        nonlocal built
        built = _phase(
            "prepare",
            preparation.command,
            cwd=source,
            environment={
                **environment,
                "ETUDE_PREPARED_DIR": str(directory),
                "ETUDE_PREPARED_INPUTS": str(inputs),
            },
            log=log,
            stop=stop,
            deadline=limit,
            labelled=True,
            stop_seconds=work.stop_seconds,
        )
        return built.code == 0 and built.stopped is None

    with prepare(found, build, lambda: not stop.exists() and _now() < limit, note) as ready:
        if ready is None:
            yield Exit(code=None, stopped="cancelled" if stop.exists() else "deadline")
            return
        directory, done = ready
        write(home / "prepared.json", done.model_dump_json())
        if done.size_bytes is None:
            yield built
            return
        environment["ETUDE_PREPARED_DIR"] = str(directory)
        if preparation.python is not None:
            python = str(directory / preparation.python)
            yield _runtime(
                home, work, work.runtime or Runtime(), python, environment, log, stop, limit
            )
        elif work.runtime is not None and work.runtime.python is not None:
            yield _runtime(
                home, work, work.runtime, work.runtime.python, environment, log, stop, limit
            )
        else:
            yield Exit(code=0)


def _keyed_source(source: Path, destination: Path, paths: tuple[str, ...]) -> Path:
    """A copy of `source` holding only `paths`, where a preparation runs, so it reads only its key."""
    destination.mkdir()
    for path in paths:
        given, copy = source / path, destination / path
        copy.parent.mkdir(parents=True, exist_ok=True)
        if given.is_dir() and not given.is_symlink():
            shutil.copytree(given, copy, symlinks=True)
        else:
            shutil.copy2(given, copy, follow_symlinks=False)
    return destination


def _commands(
    home: Path,
    packet: Packet,
    work: Work,
    environment: dict[str, str],
    log: BinaryIO,
    stop: Path,
    limit: datetime,
) -> Exit:
    labelled = work.setup is not None or work.cleanup is not None
    result = Exit(code=0)
    try:
        if work.setup is not None:
            result = _phase(
                "setup",
                work.setup,
                cwd=home / "src",
                environment=environment,
                log=log,
                stop=stop,
                deadline=limit,
                labelled=True,
                stop_seconds=work.stop_seconds,
            )
        if result.code == 0 and result.stopped is None:
            result = _phase(
                "run",
                work.command,
                cwd=home / "src",
                environment=environment,
                log=log,
                stop=stop,
                deadline=limit,
                labelled=labelled,
                stop_seconds=work.stop_seconds,
            )
            if result.code == 75 and result.stopped is None:
                result = result.model_copy(update={"stopped": "planned"})
    finally:
        if work.cleanup is not None:
            deadline = (
                None
                if work.cleanup_seconds is None
                else _now() + timedelta(seconds=work.cleanup_seconds)
            )
            if packet.deadline is not None:
                deadline = packet.deadline if deadline is None else min(deadline, packet.deadline)
            cleanup = _phase(
                "cleanup",
                work.cleanup,
                cwd=home / "src",
                environment=environment,
                log=log,
                stop=None,
                deadline=deadline,
                labelled=True,
                stop_seconds=work.stop_seconds,
            )
            # Cleanup failure is visible but must not hide the original failure/cancellation.
            if (result.code == 0 and result.stopped is None or result.stopped == "planned") and (
                cleanup.code != 0 or cleanup.stopped
            ):
                result = Exit(code=cleanup.code if cleanup.code else 1)
    return result


_CONSOLE_LINES = 500


class _JobConsole:
    """Byte cursor in the local job log. Only whole sanitized lines leave the machine."""

    def __init__(self) -> None:
        self.position = 0
        self.lines: deque[str] = deque()
        self.size = 0
        self.gaps = False
        self._skip_partial = False
        self.console = Console("job", retain=self._retain)

    def _retain(self, line: str) -> None:
        self.lines.append(line)
        self.size += len(line.encode()) + 1
        self.gaps |= TRUNCATED in line
        while self.size > LIMIT or len(self.lines) > _CONSOLE_LINES:
            self.size -= len(self.lines.popleft().encode()) + 1
            self.gaps = True

    def collect(self, path: Path, finished: bool) -> ConsoleObservation | None:
        try:
            stream = path.open("rb")
        except FileNotFoundError:
            return None
        with stream:
            # Snapshot the end so a noisy producer cannot monopolize publication.
            end = os.fstat(stream.fileno()).st_size
            if end - self.position > LIMIT:
                self.position = end - LIMIT
                self.lines.clear()
                self.size = 0
                self.gaps = self._skip_partial = True
                self.console = Console("job", retain=self._retain)
            stream.seek(self.position)
            while self.position < end:
                chunk = stream.read(min(end - self.position, 65536))
                if not chunk:
                    break
                self.position += len(chunk)
                if self._skip_partial:
                    # Starting inside a line could expose the rest of a credential.
                    _, newline, chunk = chunk.partition(b"\n")
                    self._skip_partial = not newline
                self.console.write(chunk)
        complete = finished and self.position == end
        if complete:
            self.console.write(b"", final=True)
        return ConsoleObservation(
            position=self.position, body="\n".join(self.lines), gaps=self.gaps, complete=complete
        )


class AttemptJournal:
    """Translate a session journal into samples for one publisher."""

    def __init__(self, path: Path) -> None:
        self.path = path
        self.console = _JobConsole()

    def read(self) -> AttemptState:
        state = read_progress(self.path)
        return AttemptState(
            started_at=state.started_at,
            progress=RunProgress(clocks=state.clocks, tally=state.tally, writers=state.writers),
            finished_at=state.finished_at,
            outcome=state.outcome,
            cause=state.cause,
            exit_code=state.exit_code,
            console=self.console.collect(self.path / "log", state.finished_at is not None),
        )


def open_files(session: Path, attempt: str, run: str) -> FilePublisher | None:
    private = session / ".server" / (attempt + ".json")
    try:
        target = ServerGrantTarget.model_validate_json(private.read_bytes())
    except FileNotFoundError:
        return None
    except (OSError, ValueError):
        print("Etude Server: cannot read attempt grant", file=sys.stderr, flush=True)
        return None
    try:
        # Host paths may be links. The run and its contents belong to the job.
        track = (session.parent.parent / "track").resolve()
    except (OSError, RuntimeError) as error:
        print("Etude Server: " + explain(error), file=sys.stderr, flush=True)
        return None
    return FilePublisher(track / run, lambda: target)


def start_publisher(
    session: Path,
    attempt: str,
    run: str,
    *,
    courier: bool = False,
    halt: threading.Event | None = None,
) -> AttemptPublisher | None:
    files = open_files(session, attempt, run)
    if files is None:
        return None
    journal = AttemptJournal(session / "attempts" / attempt)
    publisher = AttemptPublisher(
        files,
        journal.read,
        courier=courier,
        # The run marker follows work preparation and the worker accepting the attempt.
        claimed=(journal.path / "run").exists if courier else None,
        halted=None
        if halt is None
        else lambda: halt.is_set() and not (journal.path / "finished.json").exists(),
    )
    publisher.start()
    return publisher


@contextmanager
def publish_attempt(
    session: Path, attempt: str, run: str, halt: threading.Event, deadline: datetime | None
) -> Iterator[None]:
    if (session / "courier-claim").exists():
        yield
        return
    publisher = start_publisher(session, attempt, run, halt=halt)
    if publisher is None:
        yield
        return
    try:
        yield
    finally:
        publisher.finish(
            min(5, max(0, (deadline - datetime.now(UTC)).total_seconds())) if deadline else 5
        )


def reset_outcomes(root: Path, work: Work) -> None:
    """Clear the assigned run's inherited outcomes before exposing the attempt."""
    prior = RunRecord.read(root)
    if prior is not None and work.run_uid is not None and prior.uid not in (None, work.run_uid):
        raise ValueError("run identity changed before resuming")
    clear_outcomes(root, prior)


def _attempt(session: Path, packet: Packet, work: Work) -> None:
    home = session / "attempts" / work.attempt
    stop = session / "stop" / work.attempt
    if (home / "claim").exists() or (home / "finished.json").exists():
        return  # handled once already; code never starts twice
    if packet.deadline is not None and _now() >= packet.deadline:
        return  # no time left: the launcher decides what that means
    home.mkdir(parents=True, exist_ok=True)
    try:
        if not (session / "courier-claim").exists():
            reset_outcomes((session.parent.parent / "track").resolve() / work.run, work)
    except (OSError, ValueError) as error:
        (home / "log").write_text("run declaration failed: " + explain(error) + "\n")
        return _finish(home, "lost", "setup_failed")
    write(home / "run", work.run)
    with publish_attempt(session, work.attempt, work.run, _halt, packet.deadline):
        _run_attempt(session, home, stop, packet, work)


def _run_attempt(session: Path, home: Path, stop: Path, packet: Packet, work: Work) -> None:
    if stop.exists():
        return _finish(home, "cancelled")
    try:
        environment, held = _lay_out(session, home, work)
    except (OSError, ValueError, subprocess.CalledProcessError, tarfile.TarError) as error:
        with (home / "log").open("a") as failed:
            failed.write("source preparation failed: " + explain(error) + "\n")
        return _finish(
            home, "lost", "input_undelivered" if isinstance(error, Undelivered) else "setup_failed"
        )
    started = _now()
    limit = started + timedelta(seconds=work.limit_seconds)
    if packet.deadline is not None:
        limit = min(limit, packet.deadline)
    environment["ETUDE_DEADLINE"] = limit.isoformat()
    result = Exit(code=0)
    with (home / "log").open("ab") as log:
        try:
            if work.runtime is not None and work.prepare is None:
                # Nothing to prepare: the interpreter is checked before code is claimed.
                assert work.runtime.python is not None  # Job requires it without prepare.python
                result = _runtime(
                    home, work, work.runtime, work.runtime.python, environment, log, stop, limit
                )
            if result.code == 0 and result.stopped is None:
                # The claim denotes user code, not the read-only runtime probe.
                with tempfile.NamedTemporaryFile(mode="w", dir=home) as claim:
                    claim.write(_now().isoformat())
                    claim.flush()
                    os.link(claim.name, home / "claim")
                with _prepared(home, work, environment, held, log, stop, limit) as result:
                    if result.code == 0 and result.stopped is None:
                        if held:
                            environment["ETUDE_INPUTS_DIR"] = str(_link(home / "inputs", held))
                        result = _commands(home, packet, work, environment, log, stop, limit)
        except (OSError, ValueError, subprocess.SubprocessError) as error:
            log.write(("runtime failed: " + explain(error) + "\n").encode())
            result = Exit(code=1)
    outcome: Outcome
    if result.stopped == "cancelled" or stop.exists():
        outcome = "cancelled"
    elif result.stopped == "deadline":
        outcome = (
            "lost"
            if packet.deadline is not None
            and packet.deadline < started + timedelta(seconds=work.limit_seconds)
            else work.limit_kind
        )
    elif result.stopped == "planned":
        outcome = "stopped"
    else:
        outcome = "succeeded" if result.code == 0 else "failed"
    _finish(home, outcome, "machine_lost" if outcome == "lost" else None, code=result.code)


def _check_halt(stop: Path | None) -> None:
    """End a stoppable phase once the worker is told to end; cleanup (no stop file) still runs."""
    if stop is not None and _halt.is_set():
        raise SystemExit(128 + signal.SIGTERM)


def _terminate(signum: int, frame: FrameType | None) -> None:
    raise SystemExit(128 + signum)


def run(directory: Path) -> int:
    session = directory.expanduser().resolve()
    signal.signal(signal.SIGTERM, _terminate)
    packet = Packet.model_validate_json((session / "packet.json").read_text())
    (session / "stop").mkdir(exist_ok=True)
    (session / "work").mkdir(exist_ok=True)
    _halt.clear()
    running: dict[str, Future[None]] = {}  # by attempt: each is given to a thread once

    def check() -> None:
        for future in running.values():
            if future.done() and (error := future.exception()) is not None:
                raise error  # what would have ended a sequential worker ends this one

    try:
        with ThreadPoolExecutor(packet.slots, thread_name_prefix="attempt") as pool:
            try:
                for work in packet.work:
                    running[work.attempt] = pool.submit(_attempt, session, packet, work)
                while packet.kept and (packet.deadline is None or _now() < packet.deadline):
                    # Checked before the work, which is handed over before it: what came first runs.
                    finishing = (session / "finish").exists()
                    # Work added later arrives as files, taken oldest first; each runs once.
                    added = sorted(
                        (session / "work").glob("*.json"), key=lambda p: p.stat().st_mtime
                    )
                    for path in added:
                        if path.stem not in running:
                            work = Work.model_validate_json(path.read_text())
                            running[work.attempt] = pool.submit(_attempt, session, packet, work)
                    check()
                    if finishing:
                        break
                    time.sleep(0.2)
                while not all(future.done() for future in running.values()):
                    check()
                    time.sleep(0.2)
                check()
            except BaseException:
                # Nothing more starts; what runs stops, keeping its cleanup, before `ended`.
                _halt.set()
                pool.shutdown(wait=False, cancel_futures=True)
                raise
    finally:
        if not (session / "courier-claim").exists():
            remove_tree(session / "sources")
        write(session / "ended", _now().isoformat())
    return 0
