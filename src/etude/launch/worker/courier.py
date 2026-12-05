"""Copy a session's inbox and evidence, independent of its machine supplier.

Courier publishes tracked files in order and final outputs with bounded parallel
I/O. Its invoking thread owns transfer retention, the sent cache and completion.
"""

from __future__ import annotations

import hashlib
import io
import math
import os
import shutil
import signal
import subprocess
import sys
import threading
import time
from collections.abc import Callable, Sequence
from concurrent.futures import FIRST_COMPLETED, Future, ThreadPoolExecutor, wait
from contextvars import copy_context
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import FrameType
from typing import IO

from etude.cache import Cache, Fetched
from etude.carriage import (
    OUT_PRESENT,
    STORED,
    Publication,
    RecordedFile,
    checkpoint_file,
    checkpoint_file_name,
    immutable,
    note_stored,
    older_saves,
    prune_state,
    publication,
    purpose,
    reconcile_out,
    recorded_files,
    replace_on_restore,
    resume_file,
    retired,
    save_pointer,
    within,
)
from etude.deadline import limit_time
from etude.errors import explain
from etude.launch.environment import startup_timeout
from etude.launch.logging import CLOSED, Console, bounded, log_to, publish, write_log
from etude.launch.records import Diagnostic
from etude.launch.schemas import (
    WORKER_LOG,
    AttemptRecord,
    Bootstrap,
    Fetch,
    Finished,
    Inbox,
    Work,
    WorkerLog,
    attempt_log,
    log_piece,
)
from etude.launch.storage.download import Download, MissingDownload, StoredContentMismatch, download
from etude.launch.storage.files import append_usage, write
from etude.launch.worker.attempts import (
    Undelivered,
    input_path,
    remove_tree,
    reset_outcomes,
    seed_out,
    start_publisher,
)
from etude.out import MEMBERSHIP, OutFile, OutFiles, recovery
from etude.publisher import AttemptPublisher
from etude.records import RESULT, read_result
from etude.s3 import (
    PART_BYTES,
    Denied,
    Grant,
    open_granted,
    post,
    read,
    read_version,
)
from etude.storage_timeout import StorageUnavailable
from etude.transport import Send, attribute, deliver, observe, send_http

ROOT = Path("/run/etude/sessions")
# A log piece waits about a twentieth of its log's age, between 15 seconds and
# 5 minutes, before it is sealed: new output reaches storage within that, and
# a 12-hour attempt or session leaves about two hundred pieces, not one per poll.
_PIECE_LEAST_SECONDS = 15.0
_PIECE_MOST_SECONDS = 300.0
# Small independent evidence objects are latency-bound; cap in-flight files.
_OUTPUT_UPLOADS = 8


@dataclass(frozen=True)
class _Upload:
    path: Path
    run: str
    key: str
    size: int
    modified: float


@dataclass(frozen=True)
class _Uploaded:
    file: _Upload
    transfers: tuple[str, ...]
    error: BaseException | None


def _diagnose(operation: str, error: BaseException, attempt: str | None = None) -> None:
    message = bounded(explain(error))
    session = os.environ.get("ETUDE_SESSION")
    diagnostic = Diagnostic(
        id=hashlib.sha256(f"{session}:{attempt}:{operation}:{message}".encode()).hexdigest(),
        observed_at=_now(),
        operation=operation,
        message=message,
        exception=type(error).__name__,
        session=session,
        attempt=attempt,
    )
    write_log("diagnostic", diagnostic.model_dump_json())


def _now() -> datetime:
    return datetime.now(UTC)


def _until_deadline() -> float | None:
    """Seconds left before the rental's deadline (`ETUDE_DEADLINE`), when it has one."""
    deadline = os.environ.get("ETUDE_DEADLINE")
    return None if not deadline else (datetime.fromisoformat(deadline) - _now()).total_seconds()


class _Folder:
    """Where one granted folder's files go, and with what this machine may write them."""

    def __init__(self, grant: Grant, send: Send) -> None:
        self.prefix, self.form, self._send = grant.prefix, grant.form, send
        granted = grant.bucket
        self.bucket = None if granted is None else open_granted(granted, send)

    def write(self, key: str, stream: IO[bytes]) -> None:
        """Store one object from an open file, read from its start: in parts with keys."""
        bucket = self.bucket
        if bucket is not None:
            try:
                bucket.put_file(self.prefix + key, stream)
                return
            except Denied:
                if self.form is None:
                    raise  # R2: the keys were all there was
                self.bucket = None  # the keys have run out; the form has not
        assert self.form is not None  # a grant holds keys or a form
        stream.seek(0)
        post(self.form, self.prefix + key, stream.read(), self._send)

    def write_bytes(self, key: str, body: bytes) -> None:
        self.write(key, io.BytesIO(body))

    def delete(self, key: str) -> bool:
        """Remove an object; False when these keys cannot, or no keys were granted."""
        if self.bucket is None:
            return False
        try:
            self.bucket.delete(self.prefix + key)
        except Denied:
            self.bucket = None
            return False
        return True


class _Log:
    """One log as carried, an attempt's or the worker's: where its sealed pieces end, and when."""

    def __init__(self, now: float) -> None:
        self.ends: tuple[int, ...] = ()
        self.opened = now
        self.sealed: float | None = None  # the first output is sent at once

    @property
    def sent(self) -> int:
        return self.ends[-1] if self.ends else 0

    def due(self, now: float) -> bool:
        if self.sealed is None:
            return True
        wait = (now - self.opened) / 20
        return now - self.sealed >= min(_PIECE_MOST_SECONDS, max(_PIECE_LEAST_SECONDS, wait))


class Courier:
    """Carries one session's files between its directory and storage.

    Each attempt's files go to its run's folder (see `BucketJournal`): its log,
    in appended pieces each sent once, and a record of the attempt naming them,
    under `attempts/`, and the run's tracked folder as it is, by the rules the
    tracker's own shipper follows (`etude.carriage`), so every checkpoint the
    tracker records is in storage while the attempt still runs. The worker's
    own log, `worker_log`, goes to the session's `out/` the same way, named by
    `WorkerLog`. Large files go in parts, and replaced tracking files are
    deleted, where the run's grant includes keys; with a form alone, neither
    happens.
    """

    def __init__(
        self,
        home: Path,
        out: Grant,
        inbox_url: str,
        send: Send = send_http,
        runs: dict[str, Grant] | None = None,
        worker_log: Path | None = None,
    ) -> None:
        self._home, self._inbox_url, self._send = home, inbox_url, send
        self._worker_log = worker_log
        self._worker_log_carried: _Log | None = None  # from its first output
        self._out = _Folder(out, send)  # the session's own folder
        self._runs = {run: _Folder(grant, send) for run, grant in (runs or {}).items()}
        # What this courier stored or restored, by run and key. Out files and
        # membership by content; other files by their size and mtime then.
        self._sent: dict[tuple[str, str], str | tuple[int, float]] = {}
        self._logs: dict[str, _Log] = {}
        self._publishers: dict[str, AttemptPublisher] = {}
        self._console_position = 0
        self._console = Console("worker output")
        self._inbox: Fetched | None = None  # the inbox as last read
        self._usage_sent = -1  # bytes of the usage journal last delivered
        self._cache = _cache()
        # Monotonic time of the last pass that left every file delivered, or the
        # courier's start: a stall is reported from here, not from its first failure.
        self._delivered_at = time.monotonic()
        self._pending = False

    def _retain_transfer(self, raw: str) -> None:
        """Keep a transfer in the session's usage journal, not the worker log.

        The log says what changed; usage and diagnostics read this journal.
        """
        append_usage(self._home, raw)

    def _carry_usage(self) -> None:
        path = self._home / "usage.jsonl"
        if path.exists() and path.stat().st_size != self._usage_sent:
            body = path.read_bytes()
            # Delivering the journal is not itself journaled: each delivery would
            # change it and need another. A failed delivery raises to the caller.
            with limit_time(_until_deadline()), observe(lambda raw: None):
                self._out.write_bytes("usage.jsonl", body)
            self._usage_sent = len(body)

    def fetch(self, fetch: Fetch) -> None:
        """Verify transport bytes before exposing inputs, including existing paths."""
        with observe(self._retain_transfer), attribute(session=self._home.name):
            try:
                with limit_time(_until_deadline()):
                    for name, source in fetch.sources.items():
                        with attribute(purpose="source"):
                            download(
                                source,
                                self._home / "sources" / f"{name}.tar",
                                send=self._send,
                                cache=self._cache,
                            )
                    for given in fetch.inputs:
                        with attribute(purpose="input"):
                            try:
                                download(
                                    given,
                                    self._home / "inputs" / given.sha256,
                                    send=self._send,
                                    cache=self._cache,
                                    holder=self._home.name,
                                )
                            except (MissingDownload, StoredContentMismatch) as error:
                                # The worker checks every input before running the job.
                                _diagnose("input verification", error)
            finally:
                # Recovery evidence is outside the discretionary input allowance.
                self._carry_usage()

    def release(self) -> None:
        """Let the cache evict this session's inputs; attempts' links keep their bytes."""
        self._cache.release(self._home.name)

    def initialize_out(self, work: Work) -> None:
        """Store a continuation's initial state before allowing its first claim.

        After a claim, retries depend on the child's carried state alone; its
        parent's mutable directory may already have changed.
        """
        inputs = [given for given in work.inputs if given.out is not None]
        if not inputs:
            return
        with (
            observe(self._retain_transfer),
            attribute(session=self._home.name, run=work.run, attempt=work.attempt, purpose="input"),
        ):
            try:
                files = {
                    given.name: input_path(self._home, self._track_root, given) for given in inputs
                }
                seed_out(self._track_root / work.run / "out", inputs, files)
                self._track(work.run, done=False)
            finally:
                self._carry_usage()

    def restore(self, links: dict[str, str], works: Sequence[Work]) -> None:
        """Put back what storage holds of a resumed run's folder, before its job starts.

        `links` are read links by RUN/KEY. A mutable out file may be newer
        than its listing, as when a replaced machine flushed it on its way
        out; its current bytes are restored. Keep existing immutable
        records, replace out files, and verify the latest copied checkpoint.
        A run whose latest attempt ran here keeps its folder, which is newer
        than storage, unless the folder is gone. What is restored counts as
        sent when it came from this run's destination bucket. Checkpoint names
        left in storage stay taken (`etude.carriage.taken`).
        """
        held = {w.run for w in works if w.here and (self._track_root / w.run).is_dir()}
        by_run: dict[str, dict[str, str]] = {}
        # Run addresses may themselves contain slashes; the assigned work owns
        # the boundary, including when compact and nested runs share a prefix.
        runs = sorted({work.run for work in works}, key=len, reverse=True)
        foreign = {work.run for work in works if work.run in work.read_from}
        for name, url in links.items():
            run = next((run for run in runs if name.startswith(run + "/")), None)
            if run is None:
                raise StorageUnavailable("restore path does not belong to assigned work")
            key = name[len(run) + 1 :]
            if run not in held:
                by_run.setdefault(run, {})[key] = url
        with observe(self._retain_transfer), attribute(session=self._home.name):
            try:
                with limit_time(_until_deadline()):
                    for run, keys in sorted(by_run.items()):
                        self._restore(run, keys, already_sent=run not in foreign)
            finally:
                self._carry_usage()

    def _restore(self, run: str, listed: dict[str, str], *, already_sent: bool) -> None:
        folder = self._track_root / run
        # Every checkpoint name storage holds stays taken, restored or not.
        note_stored(folder, [checkpoint_file_name(key) for key in listed if checkpoint_file(key)])
        if STORED in listed:
            prior = read(listed[STORED], self._send)
            if prior is None:
                raise StorageUnavailable("restored checkpoint names are missing")
            note_stored(folder, prior.decode().splitlines())
        found = recovery(listed, lambda key: read(listed[key], self._send))
        membership, pointers = found.membership, found.pointers
        keys = {key: listed[key] for key in found.keys}
        reconcile_out(folder, keys)
        recorded: dict[str, RecordedFile] | None = None
        for key in sorted(keys, key=lambda key: (key == "outcome.json", key)):
            if not within(key):
                raise StorageUnavailable("restore path is outside the run")
            target = folder / key
            if (
                key == MEMBERSHIP
                or key == STORED
                or checkpoint_file(key)
                or target.exists()
                and not replace_on_restore(key)
            ):
                continue
            if recorded is None and key.startswith("out/"):
                recorded = recorded_files(folder)
            named = None if recorded is None else recorded.get(key)
            with attribute(run=run, purpose="checkpoint" if named is not None else "report"):
                body = pointers[key] if key in pointers else read(keys[key], self._send)
            if body is None:
                raise StorageUnavailable(f"restored file {key} is missing")
            # Reuse the received bytes for verification and the sent marker;
            # restoring a large out file needs no second read from disk.
            digest = (
                hashlib.sha256(body).hexdigest()
                if key.startswith("out/") or key == "outcome.json"
                else None
            )
            if named is not None and (len(body) != named.size_bytes or digest != named.sha256):
                raise StorageUnavailable(f"restored file {key} differs from its checkpoint record")
            target.parent.mkdir(parents=True, exist_ok=True)
            partial = target.with_name(target.name + ".partial")
            partial.write_bytes(body)
            partial.replace(target)
            if already_sent and digest is not None:
                self._sent[run, key] = pointers[key].decode() if key in pointers else digest
            elif already_sent:
                self._restored(run, key, target)
        if membership is not None:
            (folder / "out").mkdir(parents=True, exist_ok=True)
            (folder / OUT_PRESENT).touch()
            if already_sent:
                self._sent[run, MEMBERSHIP] = membership.model_dump_json()
        wanted = resume_file(folder)
        if wanted is None or (folder / wanted.key).exists() or wanted.key not in keys:
            return
        with attribute(run=run, purpose="checkpoint"):
            download(
                Download(url=keys[wanted.key], sha256=wanted.sha256, size_bytes=wanted.size_bytes),
                folder / wanted.key,
                send=self._send,
            )
        if already_sent:
            self._restored(run, wanted.key, folder / wanted.key)

    def prepare_work(self, work: Work) -> None:
        """Make initial and moved state durable in this bucket before the attempt claims it."""
        folder = self._track_root.resolve() / work.run
        reset_outcomes(folder, work)
        if work.run in work.read_from:
            with (
                observe(self._retain_transfer),
                attribute(session=self._home.name, run=work.run, attempt=work.attempt),
            ):
                try:
                    self._track(work.run, done=False)
                    if (folder / STORED).is_file():
                        with attribute(purpose="checkpoint"):
                            self._put(folder / STORED, work.run, STORED)
                finally:
                    self._carry_usage()
        try:
            self.initialize_out(work)
        except Undelivered:
            pass  # The worker records the permanent failure without running the job.

    def _restored(self, run: str, key: str, path: Path) -> None:
        stat = path.stat()
        self._sent[run, key] = (stat.st_size, stat.st_mtime)

    @property
    def _track_root(self) -> Path:
        """Where jobs on this machine keep their runs' tracked folders (`ETUDE_TRACK_DIR`)."""
        return self._home.parent.parent / "track"

    def bring_in(self) -> None:
        """Apply the inbox: mark attempts to stop, and hand over work added since.

        A poll asks with the ETag of the inbox last read, so an unchanged inbox
        sends no body, and leaves no record; a changed or failed read keeps its
        transfer, and a change is logged.
        """
        polled: list[str] = []
        try:
            with observe(polled.append), attribute(session=self._home.name):
                found = read_version(self._inbox_url, self._inbox, self._send)
        except (StorageUnavailable, OSError, ValueError) as error:
            for event in polled:
                self._retain_transfer(event)
            _diagnose("inbox read", error)
            raise
        before, self._inbox = self._inbox, found
        unchanged = (found is None and before is None) or (
            found is not None and before is not None and found.body == before.body
        )
        if unchanged:
            return
        for event in polled:
            self._retain_transfer(event)
        if found is None:
            return
        inbox = Inbox.model_validate_json(found.body)
        finish = ", finish when done" if inbox.finish else ""
        write_log("inbox", f"{len(inbox.work)} work, {len(inbox.stop)} to stop{finish}")
        for attempt in inbox.stop:
            (self._home / "stop" / str(attempt)).touch()
        for entry in inbox.work:
            attempt = entry.work.attempt
            target = self._home / "work" / f"{attempt}.json"
            if not target.exists():
                self._runs.setdefault(entry.work.run, _Folder(entry.access, self._send))
                try:
                    with attribute(run=entry.work.run, attempt=attempt):
                        self.fetch(entry.fetch)
                    self.restore(entry.restore, [entry.work])
                    self.prepare_work(entry.work)
                except (StorageUnavailable, OSError, ValueError) as error:
                    self._inbox = before  # the same inbox still contains un-applied work
                    _diagnose("source fetch", error, attempt)
                    raise
                entry.work.place(self._home, entry.server_grant)
                self.start_publication(attempt, entry.work.run)
        if inbox.finish:
            (self._home / "finish").touch()  # after any work, so the session runs it first

    def start_publication(self, attempt: str, run: str) -> None:
        if publisher := start_publisher(self._home, attempt, run, courier=True):
            self._publishers[attempt] = publisher

    def _unsent(self, path: Path, run: str, key: str) -> _Upload | None:
        stat = path.stat()
        sent = self._sent.get((run, key))
        if sent is not None and (immutable(key) or sent == (stat.st_size, stat.st_mtime)):
            return None
        return _Upload(path, run, key, stat.st_size, stat.st_mtime)

    def _upload(self, file: _Upload) -> _Uploaded:
        # Network work may run in a thread. The retaining owner receives its
        # observations later, on the thread that invoked output delivery.
        transfers: list[str] = []
        try:
            with observe(transfers.append), file.path.open("rb") as stream:
                self._runs[file.run].write(file.key, stream)
        except BaseException as error:
            return _Uploaded(file, tuple(transfers), error)
        return _Uploaded(file, tuple(transfers), None)

    def _accept(self, uploaded: _Uploaded) -> None:
        for raw in uploaded.transfers:
            deliver(raw)
        if uploaded.error is not None:
            raise uploaded.error
        file = uploaded.file
        self._sent[file.run, file.key] = (file.size, file.modified)

    def _put(self, path: Path, run: str, key: str) -> None:
        if file := self._unsent(path, run, key):
            self._accept(self._upload(file))

    def _put_out(self, run: str, key: str, recorded: RecordedFile | None) -> OutFile:
        """Send changed out bytes, keeping recorded checkpoints immutable."""
        sent_key = (run, key)
        if recorded is not None and self._sent.get(sent_key) == recorded.sha256:
            return OutFile(key=key, sha256=recorded.sha256, size_bytes=recorded.size_bytes)
        # Keep one open inode through hashing and upload: atomic replacement
        # during the pass cannot mix two saves.
        with (self._track_root / run / key).open("rb") as stream:
            digest = hashlib.file_digest(stream, "sha256").hexdigest()
            size = os.fstat(stream.fileno()).st_size
            if recorded is not None and digest != recorded.sha256:
                raise StorageUnavailable(f"out checkpoint {key} changed")
            if digest != self._sent.get(sent_key):
                self._runs[run].write(key, stream)
        self._sent[sent_key] = digest
        return OutFile(key=key, sha256=digest, size_bytes=size)

    def _put_outputs(self, outputs: Path, run: str, attempt: str) -> None:
        if not outputs.is_dir():
            return
        paths = iter(
            sorted(
                p
                for p in outputs.rglob("*")
                if p.is_file()
                and not p.is_symlink()
                and p.resolve().is_relative_to(outputs.resolve())
                and p.relative_to(outputs).as_posix() != RESULT
            )
        )
        error: BaseException | None = None
        with ThreadPoolExecutor(max_workers=_OUTPUT_UPLOADS) as pool:

            def submit() -> Future[_Uploaded] | None:
                nonlocal error
                if error is not None:
                    return None
                try:
                    for path in paths:
                        name = path.relative_to(outputs).as_posix()
                        if file := self._unsent(path, run, f"attempts/{attempt}/{name}"):
                            return pool.submit(copy_context().run, self._upload, file)
                except BaseException as raised:
                    error = raised
                return None

            pending = {future for _ in range(_OUTPUT_UPLOADS) if (future := submit()) is not None}
            try:
                while pending:
                    completed, pending = wait(pending, return_when=FIRST_COMPLETED)
                    for future in completed:
                        try:
                            self._accept(future.result())
                        except BaseException as raised:
                            error = error or raised
                    if error is None:
                        pending.update(
                            future for _ in completed if (future := submit()) is not None
                        )
            except BaseException as raised:
                error = error or raised
            finally:
                # A caller interruption must also retain in-flight observations.
                # Workers share its deadline; no new work starts after failure.
                for future in pending:
                    try:
                        self._accept(future.result())
                    except BaseException as raised:
                        error = error or raised
        if error is not None:
            raise error

    def _clear(self, run: str, removed: list[str]) -> None:
        """Delete what the job retired, but only what this courier uploaded."""
        for key in removed:
            if (run, key) not in self._sent:
                continue
            if not self._runs[run].delete(key):
                return
            del self._sent[run, key]

    def _track(self, run: str, done: bool) -> Publication:
        """The job's tracked folder for this run, as it is, then what it retired.

        Which files are ready, their order and purpose follow `etude.carriage`.
        Tails wait until the attempt has ended. A retired file is deleted
        once this pass has sent its replacement.
        """
        folder = self._track_root / run
        removed = retired(folder) if folder.is_dir() else []
        recorded = recorded_files(folder)
        out: list[OutFile] = []
        snapshot = publication(folder, tail_seconds=0.0 if done else math.inf)
        acknowledged = {
            key: prior.encode()
            for key in snapshot.pointers
            if isinstance(prior := self._sent.get((run, key)), str)
        }
        for key in snapshot.keys:
            if key == MEMBERSHIP:
                continue  # only this pass can publish its membership
            # Training removes files while this runs. One gone by now is
            # skipped; what replaced it is seen on the next pass.
            try:
                with attribute(purpose=purpose(key, recorded)):
                    if (frozen := snapshot.frozen(key)) is not None:
                        fingerprint = hashlib.sha256(frozen).hexdigest()
                        if key in snapshot.pointers:
                            out.append(OutFile(key=key, sha256=fingerprint, size_bytes=len(frozen)))
                            fingerprint = frozen.decode()
                        if self._sent.get((run, key)) != fingerprint:
                            self._runs[run].write_bytes(key, frozen)
                            self._sent[run, key] = fingerprint
                    elif key.startswith("out/"):
                        out.append(self._put_out(run, key, recorded.get(key)))
                    else:
                        self._put(folder / key, run, key)
            except FileNotFoundError:
                if save_pointer(key) is not None or snapshot.outcome is not None:
                    raise  # A pointer or a final outcome must follow all its files.
                continue
        if (folder / "out").is_dir() or (folder / OUT_PRESENT).is_file():
            body = OutFiles(files=tuple(out)).model_dump_json()
            if self._sent.get((run, MEMBERSHIP)) != body:
                self._runs[run].write_bytes(MEMBERSHIP, body.encode())
                (folder / OUT_PRESENT).touch()
                self._sent[run, MEMBERSHIP] = body
        self._clear(
            run, older_saves((key for owner, key in self._sent if owner == run), acknowledged)
        )
        self._clear(run, removed)
        prune_state(folder, acknowledged)
        return snapshot

    def carry_out(self, final: bool = False) -> None:
        """Send changed files before their attempt's completion record, and the worker's log.

        `final` seals every tail now. The session's console is read only as far
        as complete lines; its owner collects the rest once the session exits.
        An attempt that cannot be carried raises after the others, the worker's
        log and usage are: that log is where its failure is told.
        """
        try:
            self._carry_files(final)
        except (StorageUnavailable, OSError, ValueError) as error:
            self._pending = True
            write_log(
                "output delivery",
                f"has not succeeded for {self._stalled_minutes():.1f} minutes"
                f" ({type(error).__name__}); local files retained",
            )
            raise
        # Final delivery belongs to a producer that has already closed its log.
        # Its end receipt confirms recovery; append no output after EOF.
        if self._pending and not final:
            write_log("output delivery", f"recovered after {self._stalled_minutes():.1f} minutes")
        self._pending = False
        self._delivered_at = time.monotonic()

    def _stalled_minutes(self) -> float:
        return (time.monotonic() - self._delivered_at) / 60

    def _carry_files(self, final: bool) -> None:
        failure: Exception | None = None
        attempts = self._home / "attempts"
        with observe(self._retain_transfer), attribute(session=self._home.name):
            self.carry_console()
            for home in sorted(attempts.iterdir()) if attempts.is_dir() else []:
                if (home / "delivered").exists() or not (home / "run").exists():
                    continue
                try:
                    run = (home / "run").read_text()
                    with attribute(run=run, attempt=home.name, purpose="result"):
                        self._carry_attempt(home, run, final)
                except (StorageUnavailable, OSError, ValueError) as error:
                    _diagnose("output delivery", error, home.name)
                    failure = failure or error
            with attribute(purpose="control"):
                self._carry_worker_log(final)
        self._carry_usage()
        if failure is not None:
            raise failure

    def _carry_worker_log(self, final: bool) -> None:
        """Seal the worker's new output as pieces, then the record naming them."""
        log = self._worker_log
        if log is None or not log.exists():
            return
        carried = self._worker_log_carried = self._worker_log_carried or _Log(time.monotonic())
        if not (final or carried.due(time.monotonic())):
            return
        before = carried.ends
        self._seal_pieces(log, self._out, WORKER_LOG, carried)
        if carried.ends != before:
            self._out.write_bytes(
                "worker-log.json", WorkerLog(ends=carried.ends).model_dump_json().encode()
            )

    def carry_console(self, final: bool = False) -> None:
        """Retain the session's console in the worker's log, sanitized line by line.

        `final` reads it to its end, once the session has exited: a last line
        without a newline is kept, and a console that is gone raises.
        """
        console = self._home / "session.log"
        if final or console.exists():
            with console.open("rb") as output:
                output.seek(self._console_position)
                while body := output.read(65536):
                    self._console.write(body)
                    self._console_position += len(body)
            if final:
                self._console.write(b"", final=True)

    def _carry_attempt(self, home: Path, run: str, final: bool) -> None:
        """Publish how an attempt ended, then its files, then its completion record."""
        attempt = home.name
        done = (home / "finished.json").exists()
        claim, outputs = home / "claim", home / "outputs"
        entry = Finished.model_validate_json((home / "finished.json").read_text()) if done else None
        carried = self._logs.get(attempt)
        record = AttemptRecord(
            started_at=datetime.fromisoformat(claim.read_text()) if claim.exists() else None,
            result=read_result(outputs),
            exited=entry,
            log_ends=None if carried is None else carried.ends,
        )
        if done:
            # Before any file: what fails below must not hide how the job ended.
            self._note(run, attempt, record)
        delivery = self._track(run, done or final)
        if (home / "log").exists():
            log = self._logs.setdefault(attempt, _Log(time.monotonic()))
            if done or final or log.due(time.monotonic()):
                self._seal_pieces(home / "log", self._runs[run], attempt_log(attempt), log)
            record = record.model_copy(update={"log_ends": log.ends})
        if done:
            self._put_outputs(outputs, run, attempt)
            record = record.model_copy(update={"delivered": True})
        self._note(run, attempt, record)
        if publisher := self._publishers.get(attempt):
            publisher.delivered(delivery)
            if done or final:
                publisher.finish()
                self._publishers.pop(attempt)
        if done:
            (home / "delivered").touch()
            remove_tree(outputs)

    def clean_session(self) -> None:
        """Remove session payloads after confirmed final delivery, keeping small control files."""
        self.close_publishers()
        for name in ("sources", "inputs"):
            remove_tree(self._home / name)
        attempts = self._home / "attempts"
        for attempt in attempts.iterdir() if attempts.is_dir() else ():
            if not (attempt / "delivered").exists():
                continue
            for entry in attempt.iterdir():
                if entry.name not in {"claim", "finished.json", "delivered", "run"}:
                    remove_tree(entry)

    def close_publishers(self) -> None:
        for publisher in self._publishers.values():
            publisher.close()
        self._publishers.clear()

    def _note(self, run: str, attempt: str, record: AttemptRecord) -> None:
        """Publish changes even when the exit and delivery records have the same size."""
        key = f"attempts/{attempt}.json"
        body = record.model_dump_json().encode()
        digest = hashlib.sha256(body).hexdigest()
        if self._sent.get((run, key)) == digest:
            return
        with attribute(purpose="control"):
            self._runs[run].write_bytes(key, body)
        self._sent[run, key] = digest

    def _seal_pieces(self, path: Path, folder: _Folder, name: str, log: _Log) -> None:
        """Store what was written to `path` since the last piece, as new pieces of `name`.

        A log is only appended to, so the bytes before `log.sent` are stored
        already. A piece is at most one part, so each is one request. A failed
        write leaves the piece unsealed; it is written again whole, under the
        same name, and no record has named it yet.
        """
        with path.open("rb") as stream:
            # Up to what is there now: output printed during the upload waits
            # for the next piece instead of making a small one of its own.
            size = os.fstat(stream.fileno()).st_size
            stream.seek(log.sent)
            while body := stream.read(min(PART_BYTES, size - log.sent)):
                folder.write_bytes(log_piece(name, log.sent), body)
                log.ends = (*log.ends, log.sent + len(body))
                log.sealed = time.monotonic()


def _serve(
    bootstrap_url: str,
    root: Path,
    send: Send,
    sleep: Callable[[float], None],
    every: float,
    worker_log: Path,
    log_url: str,
) -> None:
    process: subprocess.Popen[bytes] | None = None
    courier: Courier | None = None
    deadline: float | None = None
    delivery_seconds: float | None = None
    rental_deadline: datetime | None = None
    # Until start intent is published nothing has run, so an owned host's `end`
    # may stop setup at once; its log is still published below. Only the main
    # thread can install process signal handlers.
    owned_setup = bool(os.environ.get("ETUDE_STARTUP_CANCEL")) and (
        threading.current_thread() is threading.main_thread()
    )
    try:
        if owned_setup:
            signal.signal(signal.SIGTERM, _abort_setup)
        if until := os.environ.get("ETUDE_DEADLINE"):
            rental_deadline = datetime.fromisoformat(until)
            deadline = time.monotonic() + (rental_deadline - _now()).total_seconds()
        raw = None
        while raw is None:  # startup allowance and the independent rental guardian both apply
            startup_timeout()
            try:
                with limit_time(startup_timeout()):
                    raw = read(bootstrap_url, send)
            except StorageUnavailable as error:
                _diagnose("bootstrap read", error)
                raise  # GET owns retries; only a missing object remains pending here.
            if raw is None:
                sleep(every)
        write_log("bootstrap read", "received")
        bootstrap = Bootstrap.model_validate_json(raw)
        packet = bootstrap.packet
        delivery_seconds = packet.delivery_seconds
        if rental_deadline is not None:
            # Work stops delivery_seconds before the rental ends, leaving that time
            # for final delivery. The rental's own deadline is used because a
            # provider may shorten it after the packet was written (Colab on assign).
            work_deadline = rental_deadline - timedelta(seconds=delivery_seconds or 0)
            if packet.deadline is None or work_deadline < packet.deadline:
                packet = packet.model_copy(update={"deadline": work_deadline})
        os.environ["ETUDE_LOG_SECONDS"] = (
            str(packet.log_seconds) if packet.log_seconds is not None else ""
        )
        home = root.resolve() / packet.session
        home.mkdir(parents=True, exist_ok=True, mode=0o700)
        with (home / "courier-claim").open("x"):
            pass  # a restarted container must not run the session again
        courier = Courier(
            home, bootstrap.out, bootstrap.inbox_url, send, bootstrap.runs, worker_log
        )
        for folder in ("stop", "work"):
            (home / folder).mkdir(exist_ok=True)
        write_log("source fetch", "starting")
        # A packet of one work's files is that run's usage; shared machine bytes stay shared.
        only = packet.work[0] if len(packet.work) == 1 else None
        with limit_time(startup_timeout()):
            with attribute(
                run=None if only is None else only.run,
                attempt=None if only is None else only.attempt,
            ):
                courier.fetch(bootstrap.fetch)
            courier.restore(bootstrap.restore, packet.work)
            for work in packet.work:
                courier.prepare_work(work)
        write_log("source fetch", "completed")
        packet.place(home, bootstrap.server_grants)
        # Persist start intent before user code can run. A lost write reply must not
        # leave running code with no durable evidence that it might have started.
        startup_timeout()
        # From start intent until `pid` names the worker, a stop must wait for
        # that pid: ending here could leave a worker no journal can see.
        if owned_setup:
            signal.signal(signal.SIGTERM, _hold_setup)
        write_log("receipt upload", "publishing start intent")
        with limit_time(startup_timeout()):
            courier._out.write_bytes("receipt", str(os.getpid()).encode())
        startup_timeout()
        write_log("receipt upload", "confirmed")
        package_root = str(Path(__file__).resolve().parents[3])
        with (home / "session.log").open("wb") as log:
            process = subprocess.Popen(
                [sys.executable, "-m", "etude", "worker", str(home)],
                cwd=home,
                env={
                    **{
                        key: value
                        for key, value in os.environ.items()
                        if key != "ETUDE_BOOTSTRAP_URL"
                    },
                    "PYTHONPATH": package_root,
                },
                stdin=subprocess.DEVNULL,
                stdout=log,
                stderr=subprocess.STDOUT,
            )
        write(home / "pid", str(process.pid))
        if owned_setup:
            signal.signal(signal.SIGTERM, signal.SIG_DFL)
        for work in packet.work:
            courier.start_publication(work.attempt, work.run)
        while process.poll() is None:
            for step in (courier.bring_in, courier.carry_out):
                try:
                    with limit_time(_until_deadline()):
                        step()
                except (StorageUnavailable, OSError, ValueError) as error:
                    write_log(
                        "work delivery",
                        f"pending after {type(error).__name__}; see retained diagnostics",
                    )
            sleep(every)
    except BaseException as error:
        _diagnose("worker", error)
        raise
    finally:
        if owned_setup and process is None:
            signal.signal(signal.SIGTERM, _hold_setup)
        original_error = sys.exception()
        left = _allowance(deadline, delivery_seconds)
        collected, failure = False, None
        try:
            if process is not None:
                assert courier is not None
                _reap(courier, process, left)
                courier.release()
            write_log("cleanup", "finalizing worker output before cleanup")
            write_log("worker", CLOSED)
            collected = True
        except Exception as error:
            failure = error
            _diagnose("final collection", error)
            if courier is not None:
                try:
                    # Keep complete lines already available, without inventing EOF.
                    courier.carry_console()
                except Exception as console_error:
                    _diagnose("console collection", console_error)
            write_log("worker", "collection incomplete; final output unconfirmed")
        try:
            if courier is not None:
                ended = collected and process is not None  # a session ran, and its output is in
                if (
                    _deliver(courier, sleep, every, left, closed=collected, ended=ended)
                    and collected
                ):
                    courier.clean_session()
            elif log_url:
                publish(worker_log, log_url)  # no grant was read: the log goes whole, by its link
        except Exception as error:
            _diagnose("final delivery", error)
            failure = failure or error
        finally:
            if courier is not None:
                courier.close_publishers()
            if owned_setup:
                signal.signal(signal.SIGTERM, signal.SIG_DFL)
        if failure is not None and original_error is None:
            raise failure


def _abort_setup(signum: int, frame: FrameType | None) -> None:
    signal.signal(signal.SIGTERM, _hold_setup)  # end may signal again during final delivery
    raise SystemExit(128 + signum)


def _hold_setup(signum: int, frame: FrameType | None) -> None:
    """Defer stops while assigning a worker PID or delivering setup diagnostics.

    A handler rather than `SIG_IGN`, which the worker would inherit across exec.
    """


def _cache() -> Cache:
    """This machine's cache: half of what it holds plus the disk free when the session began.

    A rental's disk, not a fixed size, decides what fits, so its weights are
    held once rather than staged beside every session. Halving the sum, not
    only the free space, keeps the bound fixed across an owned host's sessions
    instead of ratcheting toward the whole disk; `prepared.py` bounds its
    directories the same way.
    """
    root = Cache().root
    root.mkdir(parents=True, exist_ok=True, mode=0o700)
    held = sum(p.stat().st_size for p in root.iterdir() if p.is_file())
    return Cache(root, max_bytes=(held + shutil.disk_usage(root).free) // 2)


def _allowance(deadline: float | None, seconds: float | None) -> Callable[[], float | None]:
    """Seconds left of the one monotonic allowance that shutdown and final delivery share:
    `seconds` from now, capped by the rental's deadline."""
    if seconds is not None:
        latest = time.monotonic() + seconds
        deadline = latest if deadline is None else min(latest, deadline)

    def left() -> float | None:
        return None if deadline is None else max(0.0, deadline - time.monotonic())

    return left


def _reap(
    courier: Courier, process: subprocess.Popen[bytes], left: Callable[[], float | None]
) -> None:
    """Reap the owned child and collect its console to EOF before this producer closes."""
    if process.poll() is None:
        write_log("worker stop", "requesting session shutdown")
        process.terminate()
        try:
            process.wait(timeout=left())
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait(timeout=left())
    write_log("worker exit", f"exit status {process.returncode}")
    courier.carry_console(final=True)


def _deliver(
    courier: Courier,
    sleep: Callable[[float], None],
    every: float,
    left: Callable[[], float | None],
    *,
    closed: bool,
    ended: bool,
) -> bool:
    """Deliver the session's last files and the tail of its log, then its end receipt.

    A machine may be deleted as soon as its end receipt is seen, so the
    receipt goes last, and only for a session that ran. A failed try is
    diagnosed in the log, which is closed again after it when its producer
    had closed it, and tried again within the allowance; an end receipt
    never sent leaves the end to the machine's cleanup or its deadline.
    Returns True only when final delivery (and the end receipt when `ended`)
    is confirmed.
    """
    note = courier._home / "ended"
    for _ in range(40):
        allowance = left()
        if allowance is not None and allowance <= 0:
            break
        try:
            # S3 transports already share this monotonic request allowance.
            with limit_time(allowance):
                courier.carry_out(final=True)
                if ended:
                    at = (note.read_text().strip() if note.exists() else "") or _now().isoformat()
                    courier._out.write_bytes("ended", at.encode())
            return True
        except (StorageUnavailable, OSError, ValueError) as error:
            _diagnose("final delivery", error)
            if closed:
                write_log("worker", CLOSED)
            pause = left()
            sleep(every if pause is None else min(every, pause))
    write_log("final delivery", "incomplete; final files or end receipt not confirmed")
    return False


def run(
    bootstrap_url: str,
    delete_self: Callable[[], None],
    root: Path = ROOT,
    send: Send = send_http,  # the bucket transport: the boundary fixtures replace
    every: float = 3.0,
) -> None:
    session = os.environ.get("ETUDE_SESSION")
    log = root / session / "worker.log" if session else root / "worker.log"
    url = os.environ.get("ETUDE_WORKER_LOG_URL", "")
    with log_to(log):
        try:
            write_log("worker entry", "client ready")
            _serve(bootstrap_url, root, send, time.sleep, every, log, url)
        finally:
            original_error = sys.exception()
            try:
                delete_self()
            except Exception as error:
                print("cleanup unconfirmed: " + explain(error), file=sys.stderr)
                if original_error is None:
                    raise
