"""Publish attempt observations and sealed evidence from the attempt's host.

Local commands and session workers publish from disk.
Bucket evaluation blocks, large training blocks and outcomes follow canonical delivery.
"""

from __future__ import annotations

import os
import re
import secrets
import socket
import sys
import threading
import time
from collections.abc import Callable, Iterable, Iterator
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime
from hashlib import sha256
from http.client import HTTPConnection, HTTPException, HTTPSConnection
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import BinaryIO, NoReturn
from urllib.parse import urlsplit

from etude.block_file import parse, select
from etude.carriage import Publication, immutable
from etude.deadline import call, limit_time, remaining
from etude.errors import explain, sanitize
from etude.local_files import open_directory, open_regular_file
from etude.observations import (
    MAX_FILE_BYTES,
    AttemptContext,
    AttemptObservation,
    BlockObservation,
    ConsoleObservation,
    EvidenceDelivery,
    EvidenceGap,
    ObjectObservation,
    ServerGrantTarget,
    ServerSigner,
    evaluation_file,
    evaluation_object,
    evidence_file,
    evidence_member,
    evidence_prerequisite,
    loopback,
    member_folder,
    required_evidence,
)
from etude.records import Cause, Outcome, RunOutcome, RunProgress, RunRecord, Tally, read_result
from etude.spec import Until

_Version = tuple[int, int, int]  # inode, mtime_ns and size of one local file


class _InTransit(ValueError):
    """The server needs more evidence before it can accept this delivery."""


class _Refused(ValueError):
    """The server refused this file version and may accept a rewrite."""


@dataclass(frozen=True)
class FilesSent:
    """What one publishing pass over a run's files left undone."""

    pending: bool  # A retry may still deliver a file, so keep retrying soon.
    delivery: EvidenceDelivery
    failure: str | None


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


class EvidencePublisher:
    """Send one attempt's sealed evidence, remembering each acknowledged version."""

    def __init__(self, root: Path, target: Callable[[], ServerGrantTarget]) -> None:
        self.root = root
        self._target = target
        self.record: RunRecord | None = None
        self.superseded = False
        # A file's version, or a block's index and objects; a block version is final.
        self._sent: dict[str, tuple[_Version, ...]] = {}
        # A refused version can only be retried after a rewrite.
        self._refused: dict[str, tuple[_Version, ...]] = {}
        self._failed = False

    @property
    def target(self) -> ServerGrantTarget:
        return self._target()

    def _diagnose(self, failure: str | None) -> None:
        if failure and not self._failed:
            print("Etude Server: " + failure, file=sys.stderr, flush=True)
        self._failed = failure is not None

    def _send(
        self,
        key: str,
        root_outcome: bytes | None,
        state: AttemptState,
        canonical: frozenset[str] | None,
    ) -> None:
        remaining()
        if key.endswith("/block.json"):
            return self._send_block(key)
        with open_regular_file(self.root / key) as stream:
            info = os.fstat(stream.fileno())
            version = (info.st_ino, info.st_mtime_ns, info.st_size)
            if self._sent.get(key) == (version,):
                return
            if self._refused.get(key) == (version,):
                raise _Refused("refused earlier")
            try:
                if not self._send_open(key, stream, info, root_outcome, state, canonical):
                    return
            except _Refused as error:
                self._refuse(key, (version,), error)
        self._sent[key] = (version,)

    def _send_block(self, key: str) -> None:
        """Send a sealed evaluation block's index with every object in its folder, in one request.

        A sealed folder is never rewritten; the server checks its objects against the
        index's own list and probes storage for them, so one still uploading is `_InTransit`.
        """
        if key in self._sent:
            return  # An acknowledged block is immutable.
        folder = key.rsplit("/", 1)[0]
        sealed = "blocks/" + folder.rpartition("blocks/")[2]
        names = sorted(
            name for name in _names(self.root / folder) if evaluation_object(f"{sealed}/{name}")
        )
        with ExitStack() as files:
            opened = [
                (path, files.enter_context(open_regular_file(self.root / path)))
                for path in (key, *(f"{folder}/{name}" for name in names))
            ]
            stats = [os.fstat(stream.fileno()) for _, stream in opened]
            version = tuple((s.st_ino, s.st_mtime_ns, s.st_size) for s in stats)
            if self._refused.get(key) == version:
                raise _Refused("refused earlier")
            try:
                if self.target.storage_root is None:
                    raise _Refused("no storage root for evaluation blocks")
                index, *objects = opened
                body = index[1].read(MAX_FILE_BYTES + 1)
                if len(body) > MAX_FILE_BYTES:
                    raise _Refused("evaluation block index exceeds Etude Server limit")
                block = BlockObservation(
                    key=key,
                    sha256=sha256(body).hexdigest(),
                    modified_at=datetime.fromtimestamp(stats[0].st_mtime, UTC),
                    body=body.decode(errors="replace"),
                    objects=tuple(
                        _locate(object_key, stream, stat)
                        for (object_key, stream), stat in zip(objects, stats[1:], strict=True)
                    ),
                    requires_tournament="tournament.json"
                    in _names((self.root / folder).parents[1]),
                )
                self.post(
                    "/api/observations/block",
                    block.model_dump_json().encode(),
                    {"Content-Type": "application/json"},
                )
            except _Refused as error:
                self._refuse(key, version, error)
        self._sent[key] = version

    def _refuse(self, key: str, version: tuple[_Version, ...], error: _Refused) -> NoReturn:
        """Remember a refused version so it is reported once and never retried."""
        self._refused[key] = version
        print(f"Etude Server: skipped {key}: {explain(error)}", file=sys.stderr, flush=True)
        raise error

    def _send_open(
        self,
        key: str,
        stream: BinaryIO,
        info: os.stat_result,
        root_outcome: bytes | None,
        state: AttemptState,
        canonical: frozenset[str] | None,
    ) -> bool:
        """Post the open file; False when this version is not the attempt's to send."""
        body = b"" if info.st_size > MAX_FILE_BYTES else stream.read(MAX_FILE_BYTES + 1)
        if info.st_size > MAX_FILE_BYTES or len(body) > MAX_FILE_BYTES:
            root = self.target.storage_root
            if parse(key) is None or root is None:
                raise _Refused("evidence exceeds Etude Server inline limit")
            if canonical is not None and key not in canonical:
                raise _InTransit("waiting for canonical metric block")
            stream.seek(0)
            self.post(
                "/api/observations/block",
                _locate(key, stream, info).model_dump_json().encode(),
                {"Content-Type": "application/json"},
            )
            return True
        modified = datetime.fromtimestamp(info.st_mtime, UTC)
        if key == "outcome.json":
            if root_outcome is not None and body != root_outcome:
                return False  # The local outcome advanced after delivery selected its blocks.
            outcome = RunOutcome.model_validate_json(body)
            # A restored root may still hold a previous attempt's outcome.
            if outcome.writer is not None:
                if all(writer.writer != outcome.writer for writer in state.progress.writers):
                    return False
            elif state.started_at is None or modified <= state.started_at:
                return False
        if key == "run.json":
            self.record = RunRecord.model_validate_json(body)
        self.post(
            "/api/observations/file",
            body,
            {
                "Content-Type": "application/octet-stream",
                "X-Etude-Key": key,
                "X-Etude-Sha256": sha256(body).hexdigest(),
                "X-Etude-Modified-At": modified.isoformat(),
            },
        )
        return True

    def post(self, route: str, body: bytes, headers: dict[str, str]) -> None:
        # Even a peer that slowly drips bytes cannot hold up final delivery.
        with limit_time(5):
            call(lambda: self._exchange(route, body, headers))

    def _exchange(self, route: str, body: bytes, headers: dict[str, str]) -> None:
        target = self.target
        url = urlsplit(target.origin)
        assert url.hostname is not None
        connection = HTTPSConnection if url.scheme == "https" else HTTPConnection
        # A single exchange never follows a redirect carrying the grant.
        client = connection(url.hostname, url.port, timeout=remaining(5))
        try:
            client.request(
                "POST", route, body, {**headers, "Authorization": "Bearer " + target.token}
            )
            with client.getresponse() as response:
                if response.status != 200:
                    code = response.read(128).decode("ascii", errors="replace")
                    if response.status == 409 and code in (
                        "server_block_objects_undelivered",
                        "server_block_prerequisites_pending",
                        "server_block_receipt_changed",
                    ):
                        raise _InTransit(code)
                    if response.status == 503 and code == "server_block_storage_unavailable":
                        raise _InTransit(code)
                    if response.status == 409 and code == "superseded_attempt":
                        self.superseded = True
                        return
                    if response.status in (409, 413, 422):
                        suffix = f", {code}" if re.fullmatch(r"[a-z][a-z0-9_]*", code) else ""
                        raise _Refused(
                            f"Etude Server refused observation (HTTP {response.status}{suffix})"
                        )
                    if response.status == 401:
                        raise HTTPException(
                            "Etude Server rejected this attempt's grant (HTTP 401); "
                            "check that ETUDE_SERVER_SECRET matches the server's"
                        )
                    raise HTTPException(f"Etude Server returned HTTP {response.status}")
        finally:
            client.close()

    def publish(
        self,
        keys: Iterable[str],
        state: AttemptState,
        stopping: Callable[[], bool] | None = None,
        *,
        root_outcome: bytes | None = None,
        canonical: frozenset[str] | None = None,
    ) -> FilesSent:
        """Send selected files and keep retryable and refused seals visible."""
        pending = False
        selected = False
        missing: dict[str, EvidenceGap] = {}
        failure = None
        for key in keys:
            if self.superseded and not (
                immutable(key) or evidence_prerequisite(evidence_member(key)[1])
            ):
                continue
            if stopping is not None and stopping():
                break
            required = required_evidence(key)
            try:
                self._send(key, root_outcome, state, canonical)
            except (FileNotFoundError, _InTransit) as error:
                # A metric file may have folded into a wider block since selection.
                if required:
                    missing[key] = EvidenceGap(key=key)
                pending |= required or isinstance(error, _InTransit)
            except _Refused:
                if required:
                    missing[key] = EvidenceGap(key=key, refused=True)
            except ValueError as error:
                if required:
                    missing[key] = EvidenceGap(key=key, refused=True)
                failure = explain(error)
            except (OSError, HTTPException) as error:
                if required:
                    missing[key] = EvidenceGap(key=key)
                failure = explain(error)
                break
        else:
            selected = True
        return FilesSent(
            pending, EvidenceDelivery(selected=selected, missing=tuple(missing.values())), failure
        )


def _evaluation_evidence(delivered: tuple[str, ...], members: tuple[str, ...]) -> list[str]:
    """The delivered block indexes, then the outcomes that close them."""
    scopes = {"", *members}
    indexes: list[str] = []
    outcomes: list[str] = []
    for key in delivered:
        if (
            key.endswith("/block.json")
            and required_evidence(key)
            and evidence_member(key)[0] in scopes
        ):
            indexes.append(key)
        member, _, name = key.rpartition("/")
        if member in scopes and name == "outcome.json":
            outcomes.append(key)
    # Send member outcomes first so the report can show their individual states.
    outcomes.sort(key=lambda key: key == "outcome.json")
    return indexes + outcomes


def _locate(key: str, stream: BinaryIO, stat: os.stat_result) -> ObjectObservation:
    if not stat.st_size:
        raise _Refused("empty sealed object")
    digest = sha256()
    while piece := stream.read(1024 * 1024):
        remaining()
        digest.update(piece)
    return ObjectObservation(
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


class AttemptPublisher:
    def __init__(
        self,
        evidence: EvidencePublisher,
        read_state: Callable[[], AttemptState],
        *,
        courier: bool = False,
        claimed: Callable[[], bool] | None = None,
        halted: Callable[[], bool] | None = None,
    ) -> None:
        self.evidence = evidence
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

    def _files(self, *, final: bool, delivery: Publication | None) -> Iterator[str]:
        yield "run.json"
        record = self.evidence.record
        root = self.evidence.root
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
                    key
                    for key in _evaluation_evidence(delivery.keys, members)
                    if final or key != "outcome.json"
                )
            elif final and "outcome.json" in delivery.keys:
                yield "outcome.json"

    def _run_files(self, root: Path) -> Iterator[str]:
        yield "environment.json"
        yield "tournament.json"
        keys = ["metrics/" + name for name in _names(root / "metrics")]
        yield from sorted(key for key in keys if key.endswith(".json") and evidence_file(key))
        if root == self.evidence.root:
            for block in select(b for k in keys if evidence_file(k) and (b := parse(k))):
                yield block.key
            for folder in ("artifacts", "checkpoints"):
                yield from sorted(
                    key
                    for name in _names(root / folder)
                    if evidence_file(key := folder + "/" + name)
                )

    def _local_closing_files(self, root: Path) -> Iterator[str]:
        blocks = root / "blocks"
        # Prioritize the newest local seal in the final flush.
        for folder in sorted(_names(blocks), reverse=True):
            index = f"blocks/{folder}/block.json"
            if evaluation_file(index) and "block.json" in _names(blocks / folder):
                yield index
        yield "outcome.json"

    def _observe(self, state: AttemptState, *, delivery: EvidenceDelivery | None = None) -> None:
        if self.evidence.superseded and delivery is None:
            return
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
            context=self.evidence.target.context,
            console=state.console,
            delivery=delivery,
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
        self.evidence.post(
            "/api/observations",
            wire.model_dump_json().encode(),
            {"Content-Type": "application/json"},
        )
        self.last = observation
        self.heartbeat = time.monotonic() + 60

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
            if self.claimed():
                break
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
            except (OSError, ValueError, HTTPException) as error:
                failure = explain(error)
            self.evidence._diagnose(failure)
            if final and not failure and not pending:
                return
            delay = min(delay * 2, 30) if failure or pending else 1
            # The final flush retries within its allowance: a receiver restart must not
            # leave a finished run reading as running.
            self._wake.wait(0.25 if final else delay)

    def _publish(self, final: bool) -> tuple[bool, str | None]:
        state = self.read_state()
        done = state.finished_at is not None
        failure = None
        if not done or self.last is None or self.last.phase != "done":
            try:
                self._observe(state)
            except (OSError, ValueError, HTTPException) as error:
                failure = explain(error)
        canonical = self._delivery
        delivery = canonical
        if not final and delivery is self._acknowledged:
            delivery = None
        sent = self.evidence.publish(
            self._files(final=final, delivery=delivery),
            state,
            self._stopping,
            root_outcome=None if delivery is None else delivery.outcome,
            canonical=(frozenset(canonical.keys) if canonical else frozenset())
            if self.courier
            else None,
        )
        if delivery is not None and not (sent.pending or sent.failure or self._stopping()):
            self._acknowledged = delivery
        failure = sent.failure or failure
        if done and not self._stopping():
            selected = sent.delivery.selected and (
                not self.courier or final and canonical is not None
            )
            confirmation = sent.delivery.model_copy(update={"selected": selected})
            self._observe(state, delivery=confirmation)
        return sent.pending, failure


@contextmanager
def publish_local(
    signer: ServerSigner,
    run: str,
    root: Path,
    *,
    run_uid: str,
    attempt_number: int,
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
            attempt_number=attempt_number,
            expires=int(time.time()) + 3600,
            context=context,
            storage_root=storage_root,
        )

    evidence = EvidencePublisher(root, target)

    def declared() -> bool:
        try:
            with open_regular_file(root / "run.json") as stream:
                body = stream.read(MAX_FILE_BYTES + 1)
            if len(body) <= MAX_FILE_BYTES:
                record = RunRecord.model_validate_json(body)
                evidence._diagnose(None)
                return record.uid == run_uid and record.attempt_number >= attempt_number
        except FileNotFoundError:
            return False
        except (OSError, ValueError):
            pass
        evidence._diagnose("could not read run.json for publication")
        return False

    with TemporaryDirectory(prefix="etude-progress-") as directory:
        outputs = Path(directory)
        final: AttemptState | None = None

        def read_state() -> AttemptState:
            # Read the terminal facts together so a sample cannot see a partial finish.
            terminal = final
            return terminal or AttemptState(started_at, read_result(outputs))

        publisher = AttemptPublisher(evidence, read_state, claimed=declared)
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
