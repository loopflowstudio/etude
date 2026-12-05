"""Apply a session's local outbox and deliver its bucket files, independent of its machine supplier.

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
from collections.abc import Callable, Iterator, Sequence
from concurrent.futures import FIRST_COMPLETED, Future, ThreadPoolExecutor, wait
from contextlib import contextmanager, suppress
from contextvars import copy_context
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import FrameType
from typing import IO

from pydantic import ValidationError

from etude.cache import Cache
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
from etude.launch.logging import Console, bounded, write_log
from etude.launch.records import Diagnostic
from etude.launch.schemas import (
    COURIER_DELIVERED,
    OUTBOX_PATH,
    AttemptRecord,
    Fetch,
    Finished,
    Outbox,
    Work,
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
    Denied,
    Grant,
    open_granted,
    post,
    read,
)
from etude.storage_timeout import StorageUnavailable
from etude.transport import Send, attribute, deliver, observe, send_http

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
    message = (
        "invalid session record" if isinstance(error, ValidationError) else bounded(explain(error))
    )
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
        self.grant, self._send = grant, send
        granted = grant.bucket
        self.bucket = None if granted is None else open_granted(granted, send)

    def write(self, key: str, stream: IO[bytes]) -> None:
        """Store one object from an open file, read from its start: in parts with keys."""
        bucket = self.bucket
        if bucket is not None:
            try:
                bucket.put_file(self.grant.prefix + key, stream)
                return
            except Denied:
                if self.grant.form is None:
                    raise  # R2: the keys were all there was
                self.bucket = None  # the keys have run out; the form has not
        assert self.grant.form is not None  # a grant holds keys or a form
        stream.seek(0)
        post(self.grant.form, self.grant.prefix + key, stream.read(), self._send)

    def write_bytes(self, key: str, body: bytes) -> None:
        self.write(key, io.BytesIO(body))

    def delete(self, key: str) -> bool:
        """Remove an object; False when these keys cannot, or no keys were granted."""
        if self.bucket is None:
            return False
        try:
            self.bucket.delete(self.grant.prefix + key)
        except Denied:
            self.bucket = None
            return False
        return True


class Courier:
    """Fetch verified work, then publish files and each run's delivery receipt."""

    def __init__(self, home: Path, runs: dict[str, Grant], send: Send = send_http) -> None:
        self._home, self._send = home, send
        self._runs = {run: _Folder(grant, send) for run, grant in runs.items()}
        # What this courier stored or restored, by run and key. Out files and
        # membership by content; other files by their size and mtime then.
        self._sent: dict[tuple[str, str], str | tuple[int, float]] = {}
        self._publishers: dict[str, AttemptPublisher] = {}
        self._console_position = 0
        self._console = Console("worker output")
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

    def fetch(self, fetch: Fetch) -> None:
        """Verify transport bytes before exposing inputs, including existing paths."""
        with observe(self._retain_transfer), attribute(session=self._home.name):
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
            files = {
                given.name: input_path(self._home, self._track_root, given) for given in inputs
            }
            seed_out(self._track_root / work.run / "out", inputs, files)
            self._track(work.run, done=False)

    def restore(
        self, links: dict[str, str], works: Sequence[Work], *, known: Sequence[Work] = ()
    ) -> None:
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
        wanted = {work.run for work in works if work.resumes}
        runs = sorted({work.run for work in (*works, *known)}, key=len, reverse=True)
        foreign = {work.run for work in works if work.run in work.read_from}
        for name, url in links.items():
            run = next((run for run in runs if name.startswith(run + "/")), None)
            if run is None:
                raise StorageUnavailable("restore path does not belong to assigned work")
            key = name[len(run) + 1 :]
            if run in wanted and run not in held:
                by_run.setdefault(run, {})[key] = url
        with observe(self._retain_transfer), attribute(session=self._home.name):
            with limit_time(_until_deadline()):
                for run, keys in sorted(by_run.items()):
                    self._restore(run, keys, already_sent=run not in foreign)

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
                self._track(work.run, done=False)
                if (folder / STORED).is_file():
                    with attribute(purpose="checkpoint"):
                        self._put(folder / STORED, work.run, STORED)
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

    def apply(self, outbox: Outbox, *, initial: bool = False) -> None:
        """Stage only unplaced work. Stop files precede work, and finish follows it."""
        storage = outbox.storage
        if storage is None:
            raise ValueError("courier outbox has no storage delivery")
        for attempt in outbox.stop:
            (self._home / "stop" / attempt).touch()
        works = (
            *(outbox.packet.work if initial else ()),
            *(
                work
                for work in outbox.work
                if not (self._home / "work" / f"{work.attempt}.json").exists()
            ),
        )
        if works:
            for work in works:
                grant = storage.runs[work.run]
                if work.run not in self._runs or self._runs[work.run].grant != grant:
                    self._runs[work.run] = _Folder(grant, self._send)
            only = works[0] if len(works) == 1 else None
            sources = {work.source_name for work in works}
            inputs = {given.sha256 for work in works for given in work.inputs}
            with attribute(
                run=None if only is None else only.run,
                attempt=None if only is None else only.attempt,
            ):
                self.fetch(
                    Fetch(
                        sources={
                            name: link
                            for name, link in storage.fetch.sources.items()
                            if name in sources
                        },
                        inputs=tuple(
                            link for link in storage.fetch.inputs if link.sha256 in inputs
                        ),
                    )
                )
            self.restore(storage.restore, works, known=(*outbox.packet.work, *outbox.work))
            for work in works:
                self.prepare_work(work)
            for work in outbox.work:
                if work in works:
                    work.place(self._home, outbox.grants.get(work.attempt))
                    self.start_publication(work.attempt, work.run)
        if outbox.finish:
            (self._home / "finish").touch()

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
        """Send changed files before their attempt's completion record."""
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
        if failure is not None:
            raise failure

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
        record = AttemptRecord(
            started_at=datetime.fromisoformat(claim.read_text()) if claim.exists() else None,
            result=read_result(outputs),
            exited=entry,
        )
        if done:
            # Before any file: what fails below must not hide how the job ended.
            self._note(run, attempt, record)
        delivery = self._track(run, done or final)
        membership = self._sent.get((run, MEMBERSHIP))
        if delivery.pointers and self._runs[run].bucket is None and isinstance(membership, str):
            # Upload-only keys cannot remove earlier saves. The provisioner verifies
            # this acknowledgement against membership using its own bucket access.
            mark = home / "prune-state"
            digest = hashlib.sha256(membership.encode()).hexdigest()
            if not mark.exists() or mark.read_text() != digest:
                write(mark, digest)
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
                if entry.name not in {"claim", "finished.json", "delivered", "run", "prune-state"}:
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


def run(home: Path, send: Send = send_http, every: float = 3.0) -> None:
    """Apply local dispatch independently of the join's heartbeat and reap our worker."""
    path = home / OUTBOX_PATH
    outbox, version = _read_outbox(path, None)
    assert outbox is not None
    packet = outbox.packet
    seconds = _until_deadline()
    deadline = None if seconds is None else time.monotonic() + seconds
    if seconds is not None:
        # Colab can shorten the provider deadline after the scheduler writes the packet.
        work_deadline = _now() + timedelta(seconds=seconds - (packet.delivery_seconds or 0))
        if packet.deadline is None or work_deadline < packet.deadline:
            packet = packet.model_copy(update={"deadline": work_deadline})
    outbox = outbox.model_copy(update={"packet": packet})
    stopping = False

    def stop(signum: int, frame: FrameType | None) -> None:
        nonlocal stopping
        stopping = True

    with _on_stop(stop):
        _serve(home, outbox, path, version, deadline, send, every, lambda: stopping)


@contextmanager
def _on_stop(stop: Callable[[int, FrameType | None], None]) -> Iterator[None]:
    if threading.current_thread() is not threading.main_thread():
        yield
        return
    previous = signal.signal(signal.SIGTERM, stop)
    try:
        yield
    finally:
        signal.signal(signal.SIGTERM, previous)


def _read_outbox(
    path: Path, version: tuple[int, int] | None
) -> tuple[Outbox | None, tuple[int, int]]:
    # The fingerprint and bytes refer to the same inode even across a replacement.
    with path.open("rb") as source:
        stat = os.fstat(source.fileno())
        stamp = (stat.st_ino, stat.st_mtime_ns)
        return (None if stamp == version else Outbox.model_validate_json(source.read()), stamp)


def _serve(
    home: Path,
    outbox: Outbox,
    path: Path,
    version: tuple[int, int],
    deadline: float | None,
    send: Send,
    every: float,
    stopping: Callable[[], bool],
) -> None:
    packet = outbox.packet
    process: subprocess.Popen[bytes] | None = None
    with (home / "courier-claim").open("x"):
        pass  # losing the courier cannot run the same work twice
    for folder in ("stop", "work"):
        (home / folder).mkdir(exist_ok=True)
    if outbox.storage is None:
        raise ValueError("courier outbox has no storage delivery")
    courier = Courier(home, outbox.storage.runs, send)
    try:
        write_log("source fetch", "starting")
        with limit_time(startup_timeout()):
            courier.apply(outbox, initial=True)
        startup_timeout()
        if stopping():
            return
        write_log("source fetch", "completed")
        packet.place(
            home,
            {
                w.attempt: outbox.grants[w.attempt]
                for w in packet.work
                if w.attempt in outbox.grants
            },
        )
        with (home / "session.log").open("wb") as log:
            process = subprocess.Popen(
                [sys.executable, "-m", "etude", "worker", str(home)],
                cwd=home,
                stdin=subprocess.DEVNULL,
                stdout=log,
                stderr=subprocess.STDOUT,
            )
        write(home / "pid", str(process.pid))
        for work in packet.work:
            courier.start_publication(work.attempt, work.run)
        pending: Outbox | None = None
        while not stopping() and process.poll() is None:
            seconds = None if deadline is None else deadline - time.monotonic()
            if seconds is not None and seconds <= 0:
                raise TimeoutError("rental deadline reached")
            with limit_time(seconds):
                try:
                    updated, version = _read_outbox(path, version)
                    if updated is not None:
                        pending = updated
                    if pending is not None:
                        courier.apply(pending)
                        pending = None
                except (StorageUnavailable, OSError, ValueError) as error:
                    _diagnose("work delivery", error)
                try:
                    courier.carry_out()
                except (StorageUnavailable, OSError, ValueError):
                    pass  # already diagnosed, retry only within the rental window
            time.sleep(every)
    finally:
        original_error = sys.exception()
        left = _allowance(deadline, packet.delivery_seconds)
        try:
            if process is not None:
                _reap(courier, process, left)
                if _deliver(courier, every, left):
                    (home / COURIER_DELIVERED).touch()
                    courier.clean_session()
        except (OSError, ValueError, subprocess.SubprocessError) as error:
            _diagnose("final collection", error)
            with suppress(OSError):
                courier.carry_console()  # retain complete lines, without claiming EOF
            if original_error is None:
                raise
        finally:
            courier.release()
            courier.close_publishers()
            if process is None or process.poll() is not None:
                if not (home / "ended").exists():
                    write(home / "ended", _now().isoformat())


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


def _deliver(courier: Courier, every: float, left: Callable[[], float | None]) -> bool:
    """Retry final file delivery within the worker's remaining allowance."""
    for _ in range(40):
        allowance = left()
        if allowance is not None and allowance <= 0:
            break
        try:
            with limit_time(allowance):
                courier.carry_out(final=True)
            return True
        except (StorageUnavailable, OSError, ValueError) as error:
            _diagnose("final delivery", error)
            pause = left()
            time.sleep(every if pause is None else min(every, pause))
    write_log("final delivery", "incomplete; local files retained")
    return False


if __name__ == "__main__":
    try:
        run(Path(sys.argv[1]))
    except Exception as error:
        _diagnose("courier", error)
        raise SystemExit(1) from None
