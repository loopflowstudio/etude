"""Publish attempt observations and sealed evidence from the attempt's host.

Local commands and session workers publish from disk.
Bucket evaluation blocks and outcomes follow canonical delivery.
"""

from __future__ import annotations

import os
import re
import secrets
import socket
import sys
import threading
import time
from collections.abc import Callable, Iterator
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime
from hashlib import sha256
from http.client import HTTPConnection, HTTPException, HTTPSConnection
from pathlib import Path
from tempfile import NamedTemporaryFile, TemporaryDirectory
from typing import BinaryIO
from urllib.parse import urlsplit

from etude.block_file import parse, select
from etude.carriage import Publication, open_directory, open_regular_file
from etude.deadline import call, limit_time, remaining
from etude.errors import explain, sanitize
from etude.push import (
    MAX_FILE_BYTES,
    AttemptContext,
    AttemptObservation,
    BlockObject,
    ConsoleObservation,
    SealedBlock,
    ServerGrantTarget,
    ServerSigner,
    evaluation_file,
    evaluation_object,
    loopback,
    member_folder,
    run_file,
    split_run_key,
)
from etude.records import Cause, Outcome, RunProgress, RunRecord, Tally, read_result
from etude.spec import Until

LOCAL_ATTEMPT = ".server-attempt"

_Version = tuple[int, int, int]  # inode, mtime_ns and size of one local file


class _InTransit(ValueError):
    """The server needs more evidence before it can accept this delivery."""


class SupersededAttempt(Exception):
    """The server has accepted a newer attempt for this run."""


class _Refused(ValueError):
    """The server refused this file version and may accept a rewrite."""


@dataclass(frozen=True)
class AttemptState:
    """One sample of the attempt's execution, job-owned progress and console."""

    started_at: datetime | None
    progress: RunProgress
    finished_at: datetime | None = None
    outcome: Outcome | None = None
    cause: Cause | None = None
    exit_code: int | None = None
    console: ConsoleObservation | None = None


class AttemptPublisher:
    """Publish live state and sealed files for one attempt, from one run folder."""

    def __init__(
        self,
        root: Path,
        target: Callable[[], ServerGrantTarget],
        read_state: Callable[[], AttemptState],
        *,
        courier: bool = False,
        claimed: Callable[[], bool] | None = None,
        halted: Callable[[], bool] | None = None,
    ) -> None:
        self._root = root
        self._target = target
        self._record: RunRecord | None = None
        # A file's version, or a block's index and objects; a block version is final.
        self._sent: dict[str, tuple[_Version, ...]] = {}
        # A refused version can only be retried after a rewrite.
        self._refused: dict[str, tuple[_Version, ...]] = {}
        self._failed = False
        self.read_state = read_state
        self.last: AttemptObservation | None = None
        self.heartbeat = 0.0
        self.sequence = 0
        self.courier = courier
        self.claimed = claimed
        self.halted = halted
        self._delivery: Publication | None = None
        self._acknowledged: Publication | None = None
        self._finish_by: float | None = None
        self._stop = threading.Event()
        self._wake = threading.Event()
        self._thread = threading.Thread(target=self.run, daemon=True, name="etude-server-publish")
        self._clocks: dict[str, float] = {}
        self._tally: Tally | None = None
        self._progress_at: float | None = None

    def _stopping(self) -> bool:
        # An owned host receives TERM on normal completion, while final evidence is in flight.
        return (
            self._stop.is_set()
            or self._finish_by is not None
            and time.monotonic() >= self._finish_by
            or self.halted is not None
            and self.halted()
        )

    def start(self) -> None:
        self._thread.start()

    def delivered(self, snapshot: Publication) -> None:
        self._delivery = snapshot
        self._wake.set()

    def close(self) -> None:
        self._stop.set()
        self._wake.set()

    def finish(self, seconds: float = 5) -> None:
        """Flush within both the closing allowance and the caller's remaining deadline."""
        try:
            allowance = remaining(seconds)
        except TimeoutError:
            self.close()
            return
        assert allowance is not None
        until = self._finish_by = time.monotonic() + allowance
        self._wake.set()
        try:
            while self._thread.is_alive() and not self._stopping():
                self._thread.join(min(0.1, max(0, until - time.monotonic())))
        finally:
            self.close()

    def run(self) -> None:
        # Only a claimed attempt can publish. A placed worker may never get a
        # slot, and a local recipe may fail before declaring its run.
        while self.claimed is not None:
            self._wake.clear()
            if self._stopping():
                return
            final = self._finish_by is not None
            try:
                claimed = self.claimed()
                self._diagnose(None)
                if claimed:
                    break
            except (OSError, ValueError) as error:
                self._diagnose(explain(error))
            if final:
                return
            self._wake.wait(0.25)
        delay = 1
        while not self._stopping():
            self._wake.clear()
            until = self._finish_by
            final = until is not None
            failure: str | None = None
            pending = False
            try:
                # Reuse the closing allowance for every file and the final observation.
                with limit_time(None if until is None else until - time.monotonic()):
                    pending, failure = self._publish(final)
            except SupersededAttempt:
                return
            except (OSError, ValueError, HTTPException) as error:
                failure = explain(error)
            self._diagnose(failure)
            if final and not failure and not pending:
                return
            delay = min(delay * 2, 30) if failure or pending else 1
            # The final flush retries within its allowance: a receiver restart must not
            # leave a finished run reading as running.
            self._wake.wait(0.25 if final else delay)

    def _publish(self, final: bool) -> tuple[bool, str | None]:
        state = self.read_state()
        done = state.finished_at is not None
        observation_failure = None
        try:
            self._observe(state)
        except (OSError, ValueError, HTTPException) as error:
            observation_failure = explain(error)
        delivery = self._delivery
        if not final and delivery is self._acknowledged:
            delivery = None
        root_outcome = None if delivery is None else delivery.outcome
        if done and not self._stopping():
            try:
                self._send("run.json", None)
            except FileNotFoundError:
                pass
            if not self.courier or (root_outcome is not None and final):
                try:
                    self._send("outcome.json", root_outcome)
                except FileNotFoundError:
                    pass
            if observation_failure:
                return False, observation_failure
        pending = False
        failure = None
        for key in self._keys(delivery=delivery):
            if self._stopping() or (not final and self._finish_by is not None):
                break
            try:
                self._send(key, root_outcome)
            except FileNotFoundError:
                # Files can disappear after selection when metrics compact.
                continue
            except _InTransit:
                pending = True
            except ValueError as error:
                failure = explain(error)
            except (OSError, HTTPException) as error:
                failure = explain(error)
                break
        if delivery is not None and not (pending or failure or self._stopping()):
            self._acknowledged = delivery
        return pending, failure or observation_failure

    def _keys(self, *, delivery: Publication | None) -> Iterator[str]:
        yield "run.json"
        record = self._record
        root = self._root
        members = tuple(filter(member_folder, record.members)) if record and record.members else ()
        for member in members:
            yield member + "/run.json"
            yield from (member + "/" + key for key in self._run_files(root / member))
        yield from self._run_files(root)
        if not self.courier:
            for member in members:
                yield from (member + "/" + key for key in self._local_closing_files(root / member))
            yield from self._local_closing_files(root)
        elif delivery is not None:
            if record and record.kind == "evaluation":
                yield from (
                    key for key in _delivered_keys(delivery.keys, members) if key != "outcome.json"
                )

    def _run_files(self, root: Path) -> Iterator[str]:
        yield "environment.json"
        yield "tournament.json"
        keys = ["metrics/" + name for name in _names(root / "metrics")]
        yield from sorted(key for key in keys if key.endswith(".json") and run_file(key))
        if root == self._root:
            for block in select(b for k in keys if run_file(k) and (b := parse(k))):
                yield block.key
            for folder in ("artifacts", "checkpoints"):
                yield from sorted(
                    key for name in _names(root / folder) if run_file(key := folder + "/" + name)
                )

    def _local_closing_files(self, root: Path) -> Iterator[str]:
        blocks = root / "blocks"
        # Prioritize the newest local seal in the final flush.
        for folder in sorted(_names(blocks), reverse=True):
            index = f"blocks/{folder}/block.json"
            if evaluation_file(index):
                yield index
        yield "outcome.json"

    def _observe(self, state: AttemptState) -> None:
        now = time.monotonic()
        progress = state.progress
        # Keep the last known position across unreadable results and HTTP failures.
        if (progress.writers or progress.clocks or progress.tally is not None) and (
            self._progress_at is None
            or progress.clocks != self._clocks
            or progress.tally != self._tally
        ):
            self._progress_at = now
            self._clocks = progress.clocks
            self._tally = progress.tally
        done = state.finished_at is not None
        observation = AttemptObservation(
            producer_seq=1,
            phase="done" if done else "running" if state.started_at else "setting_up",
            started_at=state.started_at,
            finished_at=state.finished_at,
            outcome=state.outcome,
            cause=state.cause,
            exit_code=state.exit_code,
            clocks=progress.clocks,
            tally=progress.tally,
            progress_idle_seconds=0 if self._progress_at is not None else None,
            context=self._target().context,
            console=state.console,
        )
        # The advancing idle duration alone does not trigger a push.
        if observation == self.last and now < self.heartbeat:
            return
        self.sequence += 1
        wire = observation.model_copy(
            update={
                "producer_seq": self.sequence,
                "progress_idle_seconds": None
                if self._progress_at is None
                else now - self._progress_at,
            }
        )
        post_evidence(
            self._target(),
            "/api/attempts",
            wire.model_dump_json().encode(),
            {"Content-Type": "application/json"},
        )
        self.last = observation
        self.heartbeat = time.monotonic() + 60

    def _diagnose(self, failure: str | None) -> None:
        if failure and not self._failed:
            print("Etude Server: " + failure, file=sys.stderr, flush=True)
        self._failed = failure is not None

    def _send(self, key: str, root_outcome: bytes | None) -> None:
        remaining()
        _, name = split_run_key(key)
        block = name.startswith("blocks/")
        if block and key in self._sent:
            return  # An acknowledged block is immutable.
        with ExitStack() as opened:

            def open_file(path: str) -> tuple[BinaryIO, os.stat_result]:
                stream = opened.enter_context(open_regular_file(self._root / path))
                return stream, os.fstat(stream.fileno())

            files = {key: open_file(key)}
            if block:
                folder = key.rsplit("/", 1)[0]
                sealed = name.rsplit("/", 1)[0]
                for filename in sorted(_names(self._root / folder)):
                    if evaluation_object(f"{sealed}/{filename}"):
                        path = f"{folder}/{filename}"
                        files[path] = open_file(path)

            # Fingerprint the same open files we send. A refused seal can be
            # retried when either its index or one of its objects changes.
            version = tuple(
                (stat.st_ino, stat.st_mtime_ns, stat.st_size) for _, stat in files.values()
            )
            if version in (self._sent.get(key), self._refused.get(key)):
                return
            stream, info = files.pop(key)
            try:
                if block and self._target().storage_root is None:
                    raise _Refused("no storage root for evaluation blocks")
                body = stream.read(MAX_FILE_BYTES + 1) if info.st_size <= MAX_FILE_BYTES else None
                if body is None or len(body) > MAX_FILE_BYTES:
                    if block:
                        raise _Refused("evaluation block index exceeds Etude Server limit")
                    raise _Refused("evidence exceeds Etude Server inline limit")
                if key == "outcome.json" and root_outcome is not None and body != root_outcome:
                    return  # A later bucket delivery owns the rewritten outcome.
                modified = datetime.fromtimestamp(info.st_mtime, UTC)
                if block:
                    self._send_block(key, body, modified, files)
                else:
                    self._send_file(key, body, modified)
            except _Refused as error:
                self._refused[key] = version
                print(f"Etude Server: skipped {key}: {explain(error)}", file=sys.stderr, flush=True)
                return
            self._sent[key] = version

    def _send_block(
        self,
        key: str,
        body: bytes,
        modified: datetime,
        objects: dict[str, tuple[BinaryIO, os.stat_result]],
    ) -> None:
        seal = SealedBlock(
            key=key,
            sha256=sha256(body).hexdigest(),
            modified_at=modified,
            body=body.decode(errors="replace"),
            objects=tuple(_locate(path, stream, stat) for path, (stream, stat) in objects.items()),
            requires_tournament="tournament.json" in _names((self._root / key).parents[2]),
        )
        post_evidence(
            self._target(),
            "/api/blocks",
            seal.model_dump_json().encode(),
            {"Content-Type": "application/json"},
        )

    def _send_file(self, key: str, body: bytes, modified: datetime) -> None:
        if key == "run.json":
            self._record = RunRecord.model_validate_json(body)
        post_file(self._target(), key, body, modified)


def post_file(
    target: ServerGrantTarget,
    key: str,
    body: bytes,
    modified: datetime,
    *,
    seconds: float | None = 5,
) -> None:
    post_evidence(
        target,
        "/api/files",
        body,
        {
            "Content-Type": "application/octet-stream",
            "X-Etude-Key": key,
            "X-Etude-Sha256": sha256(body).hexdigest(),
            "X-Etude-Modified-At": modified.isoformat(),
        },
        seconds=seconds,
    )


def post_evidence(
    target: ServerGrantTarget,
    route: str,
    body: bytes,
    headers: dict[str, str],
    *,
    seconds: float | None = 5,
) -> None:
    # Even a peer that slowly drips bytes cannot hold up final delivery.
    with limit_time(seconds):
        call(lambda: _exchange(target, route, body, headers))


def _exchange(target: ServerGrantTarget, route: str, body: bytes, headers: dict[str, str]) -> None:
    url = urlsplit(target.origin)
    assert url.hostname is not None
    connection = HTTPSConnection if url.scheme == "https" else HTTPConnection
    # A single exchange never follows a redirect carrying the grant.
    client = connection(url.hostname, url.port, timeout=remaining())
    try:
        client.request("POST", route, body, {**headers, "Authorization": "Bearer " + target.token})
        with client.getresponse() as response:
            if response.status == 200:
                return
            code = response.read(128).decode("ascii", errors="replace")
            if response.status == 409 and code in (
                "server_block_objects_undelivered",
                "server_block_prerequisites_pending",
            ):
                raise _InTransit(code)
            if response.status == 503 and code == "server_block_storage_unavailable":
                raise _InTransit(code)
            if response.status == 409 and code == "superseded_attempt":
                raise SupersededAttempt
            if response.status in (409, 413, 422):
                suffix = f", {code}" if re.fullmatch(r"[a-z][a-z0-9_]*", code) else ""
                raise _Refused(f"Etude Server refused {route} (HTTP {response.status}{suffix})")
            if response.status == 401:
                raise HTTPException(
                    "Etude Server rejected this attempt's grant (HTTP 401); "
                    "check that the public key of ETUDE_SERVER_KEY is enrolled and not revoked"
                )
            raise HTTPException(f"Etude Server returned HTTP {response.status}")
    finally:
        client.close()


def _delivered_keys(delivered: tuple[str, ...], members: tuple[str, ...]) -> list[str]:
    """The delivered block indexes, then the outcomes that close them."""
    scopes = {"", *members}
    indexes: list[str] = []
    outcomes: list[str] = []
    for key in delivered:
        member, _, name = key.rpartition("/")
        if name == "block.json":
            scope, separator, index = ("/" + key).rpartition("/blocks/")
            if separator and scope.lstrip("/") in scopes and evaluation_file(f"blocks/{index}"):
                indexes.append(key)
        elif member in scopes and name == "outcome.json":
            outcomes.append(key)
    # Send member outcomes first so the report can show their individual states.
    outcomes.sort(key=lambda key: key == "outcome.json")
    return indexes + outcomes


def _locate(key: str, stream: BinaryIO, stat: os.stat_result) -> BlockObject:
    if not stat.st_size:
        raise _Refused("empty sealed object")
    digest = sha256()
    while piece := stream.read(1024 * 1024):
        remaining()
        digest.update(piece)
    return BlockObject(
        key=key,
        sha256=digest.hexdigest(),
        size_bytes=stat.st_size,
        modified_at=datetime.fromtimestamp(stat.st_mtime, UTC),
    )


def _names(directory: Path) -> list[str]:
    try:
        with open_directory(directory) as fd, os.scandir(fd) as entries:
            return [entry.name for entry in entries if not entry.is_symlink()]
    except FileNotFoundError:
        return []


@contextmanager
def publish_local(
    signer: ServerSigner,
    run: str,
    root: Path,
    *,
    run_uid: str,
    storage_root: str | None = None,
    until: Until | None = None,
    source: str | None = None,
    config: str | None = None,
    stops: tuple[type[Exception], ...],
) -> Iterator[Path]:
    """Publish a CLI attempt from disk while its parent owns the signing key."""
    attempt = secrets.token_hex(16)
    started_at = datetime.now(UTC)
    storage_root = root.as_uri() if loopback(signer.origin) else storage_root
    context = AttemptContext(
        machine=socket.gethostname(),
        hardware=None,
        max_attempts=None,
        until=until,
        source=source,
        config=sanitize(config) if config else config,
    )

    def target() -> ServerGrantTarget:
        # The CLI can run indefinitely. Each request carries a short-lived grant
        # for the same attempt, including after a long receiver outage.
        return signer.issue(
            run=run,
            run_uid=run_uid,
            attempt=attempt,
            expires=int(time.time()) + 3600,
            context=context,
            storage_root=storage_root,
        )

    def declared() -> bool:
        try:
            with open_regular_file(root / "run.json") as stream:
                body = stream.read(MAX_FILE_BYTES + 1)
            if len(body) <= MAX_FILE_BYTES:
                if RunRecord.model_validate_json(body).uid != run_uid:
                    return False
                # Retain the unnumbered attempt's identity before its first push.
                with NamedTemporaryFile(dir=root, prefix=".server-", delete=False) as staged:
                    staged.write(attempt.encode())
                Path(staged.name).replace(root / LOCAL_ATTEMPT)
                return True
        except FileNotFoundError:
            return False
        except (OSError, ValueError):
            pass
        raise ValueError("could not read run.json for publication")

    with TemporaryDirectory(prefix="etude-progress-") as directory:
        outputs = Path(directory)
        final: AttemptState | None = None

        def read_state() -> AttemptState:
            # Read the terminal facts together so a sample cannot see a partial finish.
            return final or AttemptState(started_at, read_result(outputs))

        publisher = AttemptPublisher(root, target, read_state, claimed=declared)
        publisher.start()
        outcome: Outcome
        try:
            yield outputs
        except stops:
            outcome, exit_code = "stopped", 75
            raise
        except KeyboardInterrupt:
            outcome, exit_code = "stopped", 130
            raise
        except BaseException:
            outcome, exit_code = "failed", 1
            raise
        else:
            outcome, exit_code = "succeeded", 0
        finally:
            finished_at = datetime.now(UTC)
            final = AttemptState(
                started_at, read_result(outputs), finished_at, outcome, exit_code=exit_code
            )
            publisher.finish()
