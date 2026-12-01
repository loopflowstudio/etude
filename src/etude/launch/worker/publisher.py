"""Publish attempt observations and sealed evidence from the attempt's host.

Directory workers and bucket couriers publish live evidence from disk.
Bucket evaluation blocks and outcomes follow canonical delivery.
"""

from __future__ import annotations

import os
import re
import sys
import threading
import time
from collections import deque
from collections.abc import Callable, Iterable, Iterator
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime
from hashlib import sha256
from http.client import HTTPConnection, HTTPException, HTTPSConnection
from pathlib import Path
from typing import BinaryIO, NoReturn
from urllib.parse import urlsplit

from etude.block_file import parse, select
from etude.carriage import Publication
from etude.deadline import call, limit_time, remaining
from etude.errors import explain
from etude.launch.logging import LIMIT, TRUNCATED, Console
from etude.launch.logs import ConsoleTail
from etude.launch.schemas import Progress, read_progress
from etude.local_files import open_directory, open_regular_file
from etude.observations import (
    MAX_FILE_BYTES,
    AttemptObservation,
    BlockObservation,
    ConsoleObservation,
    ObjectObservation,
    ServerGrantTarget,
    evaluation_file,
    evaluation_object,
    evidence_file,
    member_folder,
)
from etude.records import RunOutcome, RunRecord, Tally

_Version = tuple[int, int, int]  # inode, mtime_ns and size of one local file


class _InTransit(ValueError):
    """The view will accept a block once its objects reach storage."""


class _Refused(ValueError):
    """The view will never accept this version of a file; a rewrite may be accepted."""


class _Superseded(ValueError):
    """A newer attempt owns the run, so this attempt has nothing left to publish."""


@dataclass(frozen=True)
class FilesSent:
    """What one publishing pass over a run's files left undone."""

    pending: bool  # A retry may still deliver a file, so keep retrying soon.
    outcome_blocked: bool  # A refused eval block withheld outcome.json; retries cannot help.
    failure: str | None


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
        while self.size > LIMIT or len(self.lines) > ConsoleTail.max_lines:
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


class EvidencePublisher:
    """Send one attempt's sealed evidence, remembering each acknowledged version."""

    def __init__(self, root: Path, target: ServerGrantTarget, journal: Path) -> None:
        self.root = root
        self.journal = journal
        self.target = target
        self.record: RunRecord | None = None
        # A file's version, or a block's index and objects; a block version is final.
        self._sent: dict[str, tuple[_Version, ...]] = {}
        # Versions the view refused. Retrying them would hold back the run's outcome.
        self._refused: dict[str, tuple[_Version, ...]] = {}
        self._missing_root = False
        self._failed = False

    @classmethod
    def open(cls, session: Path, attempt: str, run: str) -> EvidencePublisher | None:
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
        return cls(track / run, target, session / "attempts" / attempt)

    def _diagnose(self, failure: str | None) -> None:
        if failure and not self._failed:
            print("Etude Server: " + failure, file=sys.stderr, flush=True)
        self._failed = failure is not None

    def _send(self, key: str, root_outcome: bytes | None) -> None:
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
                if not self._send_open(key, stream, info, root_outcome):
                    return
            except _Refused as error:
                self._refuse(key, (version,), error)
        self._sent[key] = (version,)

    def _send_block(self, key: str) -> None:
        """Send a sealed evaluation block's index with every object in its folder, in one request.

        A sealed folder is never rewritten; the view checks its objects against the
        index's own list and probes storage for them, so one still uploading is `_InTransit`.
        """
        if key in self._sent:
            return  # An acknowledged block is immutable.
        if self.target.storage_root is None:
            if not self._missing_root:
                print(
                    "Etude Server: no storage root for evaluation blocks",
                    file=sys.stderr,
                    flush=True,
                )
                self._missing_root = True
            return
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
                index, *objects = opened
                body = index[1].read(MAX_FILE_BYTES + 1)
                if len(body) > MAX_FILE_BYTES:
                    raise _Refused("evaluation block index exceeds Etude Server limit")
                sent = []
                for (object_key, stream), stat in zip(objects, stats[1:], strict=True):
                    if not stat.st_size:
                        raise _Refused("empty evaluation object")
                    digest = sha256()
                    while piece := stream.read(1024 * 1024):
                        remaining()
                        digest.update(piece)
                    sent.append(
                        ObjectObservation(
                            key=object_key,
                            sha256=digest.hexdigest(),
                            size_bytes=stat.st_size,
                            modified_at=datetime.fromtimestamp(stat.st_mtime, UTC),
                        )
                    )
                block = BlockObservation(
                    key=key,
                    sha256=sha256(body).hexdigest(),
                    modified_at=datetime.fromtimestamp(stats[0].st_mtime, UTC),
                    body=body.decode(errors="replace"),
                    objects=tuple(sent),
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
        self, key: str, stream: BinaryIO, info: os.stat_result, root_outcome: bytes | None
    ) -> bool:
        """Post the open file; False when this version is not the attempt's to send."""
        body = b"" if info.st_size > MAX_FILE_BYTES else stream.read(MAX_FILE_BYTES + 1)
        if info.st_size > MAX_FILE_BYTES or len(body) > MAX_FILE_BYTES:
            raise _Refused("training evidence exceeds Etude Server limit")
        modified = datetime.fromtimestamp(info.st_mtime, UTC)
        if key == "outcome.json":
            if root_outcome is not None and body != root_outcome:
                return False  # The local outcome advanced after delivery selected its blocks.
            outcome = RunOutcome.model_validate_json(body)
            progress = read_progress(self.journal)
            # A restored root may still hold a previous attempt's outcome.
            if outcome.writer is not None:
                if all(writer.writer != outcome.writer for writer in progress.writers):
                    return False
            elif progress.started_at is None or modified <= progress.started_at:
                return False
        record = RunRecord.model_validate_json(body) if key == "run.json" else None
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
        if record is not None:
            self.record = record
        return True

    def post(self, route: str, body: bytes, headers: dict[str, str]) -> None:
        # Even a peer that slowly drips bytes cannot hold up final delivery.
        with limit_time(5):
            call(lambda: self._exchange(route, body, headers))

    def _exchange(self, route: str, body: bytes, headers: dict[str, str]) -> None:
        url = urlsplit(self.target.origin)
        assert url.hostname is not None
        connection = HTTPSConnection if url.scheme == "https" else HTTPConnection
        # A single exchange never follows a redirect carrying the grant.
        client = connection(url.hostname, url.port, timeout=remaining(5))
        try:
            client.request(
                "POST", route, body, {**headers, "Authorization": "Bearer " + self.target.token}
            )
            with client.getresponse() as response:
                if response.status != 200:
                    code = response.read(128).decode("ascii", errors="replace")
                    if response.status == 409 and code == "server_block_objects_undelivered":
                        raise _InTransit(code)
                    if response.status == 409 and code == "superseded_attempt":
                        raise _Superseded(code)
                    if response.status in (409, 413, 422):
                        suffix = f", {code}" if re.fullmatch(r"[a-z][a-z0-9_]*", code) else ""
                        raise _Refused(
                            f"Etude Server refused observation (HTTP {response.status}{suffix})"
                        )
                    raise HTTPException(f"Etude Server returned HTTP {response.status}")
        finally:
            client.close()

    def publish(
        self,
        keys: Iterable[str],
        stopping: Callable[[], bool] | None = None,
        *,
        root_outcome: bytes | None = None,
    ) -> FilesSent:
        """Send each file once.

        A refused evaluation block withholds this pass's outcome but is not retried:
        its version is remembered, so the run never closes without its scores.
        """
        pending = False
        blocked_outcome = False
        failure = None
        for key in keys:
            if stopping is not None and stopping():
                break
            if (pending or blocked_outcome or failure) and key.rpartition("/")[2] == "outcome.json":
                continue  # Do not close a run before the evidence this pass selected.
            is_block = key.endswith("/block.json")
            try:
                self._send(key, root_outcome)
            except FileNotFoundError:
                pending |= is_block  # An eval outcome cannot overtake a missing seal.
                continue  # A training file may have folded into a wider block.
            except _InTransit:
                pending = True
            except _Superseded:
                raise
            except _Refused:
                blocked_outcome |= is_block
            except ValueError as error:
                # One refused record must not starve later sealed blocks.
                failure = explain(error)
            except (OSError, HTTPException) as error:
                return FilesSent(pending, blocked_outcome, explain(error))
        return FilesSent(pending, blocked_outcome, failure)


def _evaluation_evidence(delivered: tuple[str, ...], members: tuple[str, ...]) -> list[str]:
    """The delivered block indexes, then the outcomes that close them."""
    scopes = {"", *(member for member in members if member_folder(member))}
    indexes: list[str] = []
    outcomes: list[str] = []
    for key in delivered:
        member, _, name = key.rpartition("/blocks/")
        if member in scopes and name.endswith("/block.json"):
            if evaluation_file("blocks/" + name if member else key):
                indexes.append(key)
        member, _, name = key.rpartition("/")
        if member in scopes and name == "outcome.json":
            outcomes.append(key)
    # The root outcome closes the evaluation only after all selected evidence.
    outcomes.sort(key=lambda key: key == "outcome.json")
    return indexes + outcomes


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
        *,
        courier: bool = False,
        halt: threading.Event | None = None,
    ) -> None:
        self.evidence = evidence
        self.journal = evidence.journal
        self.console = _JobConsole()
        self.last: AttemptObservation | None = None
        self.heartbeat = 0.0
        self.sequence = 0
        self.courier = courier
        self.halt = halt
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
        members = tuple(
            member for member in (record.members or () if record else ()) if member_folder(member)
        )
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

    def _observe(self, progress: Progress, *, awaiting_delivery: bool = False) -> None:
        now = time.monotonic()
        # Keep the last known position across unreadable results and HTTP failures.
        if (progress.writers or progress.clocks or progress.tally is not None) and (
            self._progress_at is None
            or progress.clocks != self._clocks
            or progress.tally != self._tally
        ):
            self._progress_at = now
            self._clocks = progress.clocks
            self._tally = progress.tally
        done = progress.finished_at is not None
        observation = AttemptObservation(
            producer_seq=1,
            phase="done" if done else "running" if progress.started_at else "setting_up",
            started_at=progress.started_at,
            finished_at=progress.finished_at,
            outcome=progress.outcome,
            cause=progress.cause,
            exit_code=progress.exit_code,
            clocks=progress.clocks,
            tally=progress.tally,
            progress_idle_seconds=0 if self._progress_at is not None else None,
            context=self.evidence.target.context,
            console=self.console.collect(self.journal / "log", done),
            awaiting_delivery=awaiting_delivery,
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
            or self.halt is not None
            and self.halt.is_set()
            and not (self.journal / "finished.json").exists()
        )

    @classmethod
    def start(
        cls,
        session: Path,
        attempt: str,
        run: str,
        *,
        courier: bool = False,
        halt: threading.Event | None = None,
    ) -> AttemptPublisher | None:
        evidence = EvidencePublisher.open(session, attempt, run)
        if evidence is None:
            return None
        publisher = cls(evidence, courier=courier, halt=halt)
        publisher._thread.start()
        return publisher

    def delivered(self, snapshot: Publication) -> None:
        self._delivery = snapshot
        self._wake.set()

    def close(self) -> None:
        self._stop.set()
        self._wake.set()

    def finish(self, seconds: float) -> None:
        until = self._finish_by = time.monotonic() + seconds
        self._wake.set()
        try:
            while self._thread.is_alive() and not self._stopping():
                self._thread.join(min(0.1, max(0, until - time.monotonic())))
        finally:
            self.close()

    def run(self) -> None:
        # A placed attempt may never get a slot. Only the session worker can
        # start it, and a push would supersede the run's previous attempt.
        while self.courier and not (self.journal / "run").exists():
            self._wake.clear()
            if self._stopping() or self._finish_by is not None:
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
            except _Superseded:
                print("Etude Server: a newer attempt owns this run", file=sys.stderr, flush=True)
                return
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
        progress = read_progress(self.journal)
        succeeded = progress.outcome == "succeeded"
        awaiting_delivery = succeeded and self.courier and not final
        failure = None
        if not succeeded or awaiting_delivery:
            try:
                self._observe(progress, awaiting_delivery=awaiting_delivery)
            except _Superseded:
                raise
            except ValueError as error:
                failure = explain(error)
        delivery = self._delivery
        if not final and delivery is self._acknowledged:
            delivery = None
        sent = self.evidence.publish(
            self._files(final=final, delivery=delivery),
            self._stopping,
            root_outcome=None if delivery is None else delivery.outcome,
        )
        if delivery is not None and not (sent.pending or sent.failure or self._stopping()):
            self._acknowledged = delivery
        failure = sent.failure or failure
        if (
            succeeded
            and not awaiting_delivery
            and not (sent.pending or failure or self._stopping())
        ):
            # Without its outcome the view must not read the run as finished; the
            # observation still closes the console.
            self._observe(progress, awaiting_delivery=sent.outcome_blocked)
        return sent.pending, failure


@contextmanager
def publish_attempt(
    session: Path, attempt: str, run: str, halt: threading.Event, deadline: datetime | None
) -> Iterator[None]:
    if (session / "courier-claim").exists():
        yield
        return
    publisher = AttemptPublisher.start(session, attempt, run, halt=halt)
    if publisher is None:
        yield
        return
    try:
        yield
    finally:
        publisher.finish(
            min(5, max(0, (deadline - datetime.now(UTC)).total_seconds())) if deadline else 5
        )
