"""Publish attempt observations and sealed evidence from the attempt's host.

Directory workers publish from disk. Bucket couriers publish from successful
delivery snapshots and observe the attempt journal independently of uploads.
"""

from __future__ import annotations

import os
import re
import stat
import sys
import threading
import time
from collections import deque
from collections.abc import Callable, Iterable, Iterator
from contextlib import contextmanager
from datetime import UTC, datetime
from hashlib import sha256
from http.client import HTTPConnection, HTTPException, HTTPSConnection
from pathlib import Path
from urllib.parse import urlsplit

from etude.block_file import parse, select
from etude.carriage import Publication
from etude.deadline import call, limit_time, remaining
from etude.errors import explain
from etude.launch.logging import LIMIT, TRUNCATED, Console
from etude.launch.logs import ConsoleTail
from etude.launch.schemas import Progress, read_progress
from etude.observations import (
    MAX_FILE_BYTES,
    AttemptObservation,
    ConsoleObservation,
    ObjectObservation,
    ViewGrantTarget,
    evaluation_file,
    evaluation_object,
    evidence_file,
    member_folder,
)
from etude.records import RunOutcome, RunRecord, Tally


class _InTransit(ValueError):
    """The view will accept an index once its objects reach storage."""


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

    def __init__(self, root: Path, target: ViewGrantTarget, journal: Path) -> None:
        self.root = root
        self.journal = journal
        self.target = target
        self.record: RunRecord | None = None
        self._sent: dict[str, tuple[int, int, int]] = {}
        self._missing_root = False
        self._failed = False

    @classmethod
    def open(cls, session: Path, attempt: str, run: str) -> EvidencePublisher | None:
        private = session / ".view" / (attempt + ".json")
        try:
            target = ViewGrantTarget.model_validate_json(private.read_bytes())
        except FileNotFoundError:
            return None
        except (OSError, ValueError):
            print("hosted view: cannot read attempt grant", file=sys.stderr, flush=True)
            return None
        return cls(session.parent.parent / "track" / run, target, session / "attempts" / attempt)

    def _diagnose(self, failure: str | None) -> None:
        if failure and not self._failed:
            print("hosted view: " + failure, file=sys.stderr, flush=True)
        self._failed = failure is not None

    def _send(self, key: str, root_outcome: bytes | None) -> None:
        remaining()
        is_object = key.endswith((".parquet", "/blobs.zip"))
        is_index = key.endswith("/block.json")
        if is_object or is_index:
            if key in self._sent:
                return  # An acknowledged eval block file is immutable.
            if self.target.storage_root is None:
                if not self._missing_root:
                    print(
                        "hosted view: no storage root for evaluation blocks",
                        file=sys.stderr,
                        flush=True,
                    )
                    self._missing_root = True
                return
        path = self.root / key
        info = path.stat(follow_symlinks=False)
        version = (info.st_ino, info.st_mtime_ns, info.st_size)
        if not stat.S_ISREG(info.st_mode) or self._sent.get(key) == version:
            return
        if not is_object and info.st_size > MAX_FILE_BYTES:
            raise ValueError("training evidence exceeds hosted view limit")
        if path.resolve().parent != path.parent.absolute():
            return
        with os.fdopen(os.open(path, os.O_NOFOLLOW | os.O_RDONLY | os.O_NONBLOCK), "rb") as stream:
            opened = os.fstat(stream.fileno())
            if (
                not stat.S_ISREG(opened.st_mode)
                or (opened.st_ino, opened.st_mtime_ns, opened.st_size) != version
            ):
                return
            if is_object:
                digest = sha256()
                while piece := stream.read(1024 * 1024):
                    remaining()
                    digest.update(piece)
                object_ = ObjectObservation(
                    key=key,
                    sha256=digest.hexdigest(),
                    size_bytes=info.st_size,
                    modified_at=datetime.fromtimestamp(info.st_mtime, UTC),
                )
                self.post(
                    "/api/observations/object",
                    object_.model_dump_json().encode(),
                    {"Content-Type": "application/json"},
                )
                self._sent[key] = version
                return
            body = stream.read(MAX_FILE_BYTES + 1)
        if len(body) > MAX_FILE_BYTES:
            raise ValueError("training evidence exceeds hosted view limit")
        modified = datetime.fromtimestamp(info.st_mtime, UTC)
        if key == "outcome.json":
            if root_outcome is not None and body != root_outcome:
                return  # The local outcome advanced after bucket delivery selected its blocks.
            outcome = RunOutcome.model_validate_json(body)
            progress = read_progress(self.journal)
            # A restored root may still hold a previous attempt's outcome.
            if outcome.writer is not None:
                if all(writer.writer != outcome.writer for writer in progress.writers):
                    return
            elif progress.started_at is None or modified <= progress.started_at:
                return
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
        self._sent[key] = version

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
                    if response.status == 409 and code == "view_block_objects_undelivered":
                        raise _InTransit(code)
                    if response.status in (409, 413, 422):
                        suffix = f", {code}" if re.fullmatch(r"[a-z][a-z0-9_]*", code) else ""
                        raise ValueError(
                            f"hosted view refused observation (HTTP {response.status}{suffix})"
                        )
                    raise HTTPException(f"hosted view returned HTTP {response.status}")
        finally:
            client.close()

    def publish(
        self,
        keys: Iterable[str],
        stopping: Callable[[], bool] | None = None,
        *,
        root_outcome: bytes | None = None,
    ) -> tuple[bool, str | None]:
        pending = False
        failure = None
        for key in keys:
            if stopping is not None and stopping():
                break
            if (pending or failure) and key.rsplit("/", 1)[-1] == "outcome.json":
                continue  # Do not close a run before the evidence this pass selected.
            try:
                self._send(key, root_outcome)
            except FileNotFoundError:
                if key.endswith(("/block.json", ".parquet", "/blobs.zip")):
                    pending = True  # An eval outcome cannot overtake a missing seal.
                continue  # A training file may have folded into a wider block.
            except _InTransit:
                pending = True
            except ValueError as error:
                # One refused record must not starve later sealed blocks.
                failure = explain(error)
            except (OSError, HTTPException) as error:
                return pending, explain(error)
        return pending, failure


def _evaluation_evidence(delivered: tuple[str, ...], members: tuple[str, ...]) -> list[str]:
    scopes = {"", *(member for member in members if member_folder(member))}
    objects: dict[str, list[str]] = {}
    indexes: list[str] = []
    # Include declarations and writers even for members with no new block.
    keys: list[str] = []
    outcomes: list[str] = []
    for key in delivered:
        member, _, name = key.rpartition("/blocks/")
        if member in scopes:
            name = "blocks/" + name if member else key
            if evaluation_object(name):
                objects.setdefault(key.rsplit("/", 1)[0], []).append(key)
            elif name.endswith("/block.json") and evaluation_file(name):
                indexes.append(key)
        member, _, name = key.rpartition("/")
        if member in scopes and name == "outcome.json":
            outcomes.append(key)
        elif member in scopes and name in ("run.json", "environment.json", "tournament.json"):
            if key != "run.json":
                keys.append(key)
        elif member == "metrics" or member.endswith("/metrics"):
            scope, _, _ = member.rpartition("/")
            if scope in scopes and evaluation_file("metrics/" + name):
                keys.append(key)
    for index in indexes:
        keys.extend(objects.get(index.rsplit("/", 1)[0], ()))
        keys.append(index)
    # The root outcome closes the evaluation only after all selected evidence.
    outcomes.sort(key=lambda key: key == "outcome.json")
    return keys + outcomes


class AttemptPublisher:
    def __init__(
        self,
        evidence: EvidencePublisher,
        halt: threading.Event | None,
    ) -> None:
        self.evidence = evidence
        self.journal = evidence.journal
        self.console = _JobConsole()
        self.last: AttemptObservation | None = None
        self.heartbeat = 0.0
        self.sequence = 0
        self.halt = halt
        self.courier = halt is None  # the courier owns its shutdown; the worker shares its halt
        self._delivery: Publication | None = None
        self._acknowledged: Publication | None = None
        self._finish_by: float | None = None
        self._stop = threading.Event()
        self._wake = threading.Event()
        self._thread = threading.Thread(target=self.run, daemon=True, name="etude-view-publish")
        self._clocks: dict[str, float] = {}
        self._tally: Tally | None = None
        self._progress_at: float | None = None

    def _files(self) -> Iterator[str]:
        yield "run.json"
        record = self.evidence.record
        for member in record.members or () if record else ():
            if not member_folder(member):
                continue
            root = self.evidence.root / member
            if root.resolve() == root.absolute():
                yield member + "/run.json"
                yield from (member + "/" + key for key in self._run_files(root))
        yield from self._run_files(self.evidence.root)

    def _run_files(self, root: Path) -> Iterator[str]:
        yield "environment.json"
        yield "tournament.json"
        metrics = root / "metrics"
        if metrics.is_dir() and not metrics.is_symlink():
            keys = ["metrics/" + p.name for p in metrics.iterdir() if not p.is_symlink()]
            yield from sorted(key for key in keys if key.endswith(".json") and evidence_file(key))
            if root == self.evidence.root:
                for block in select(b for k in keys if evidence_file(k) and (b := parse(k))):
                    yield block.key
        if root == self.evidence.root:
            for folder in ("artifacts", "checkpoints"):
                directory = root / folder
                if directory.is_dir() and not directory.is_symlink():
                    yield from sorted(
                        key
                        for path in directory.glob("*.json")
                        if evidence_file(key := folder + "/" + path.name)
                    )
        blocks = root / "blocks"
        if blocks.is_dir() and not blocks.is_symlink():
            # Prioritize the newest local seal in the final flush.
            for index in sorted(blocks.glob("*/block.json"), reverse=True):
                name = index.relative_to(root).as_posix()
                if evidence_file(name) and not index.parent.is_symlink():
                    for path in sorted(index.parent.iterdir()):
                        if evaluation_object(key := path.relative_to(root).as_posix()):
                            yield key
                    yield name
        yield "outcome.json"

    def _delivered_files(self, keys: tuple[str, ...], final: bool) -> Iterator[str]:
        if "run.json" not in keys:
            return
        yield "run.json"
        if (record := self.evidence.record) is None:
            return
        if record.kind == "evaluation":
            yield from (
                key
                for key in _evaluation_evidence(keys, record.members or ())
                if final or key != "outcome.json"
            )
            return
        for key in keys:
            if key not in ("run.json", "outcome.json") and evidence_file(key) and not parse(key):
                yield key
        for block in select(block for key in keys if (block := parse(key))):
            yield block.key
        if final and "outcome.json" in keys:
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
        cls, session: Path, attempt: str, run: str, halt: threading.Event | None = None
    ) -> AttemptPublisher | None:
        evidence = EvidencePublisher.open(session, attempt, run)
        if evidence is None:
            return None
        publisher = cls(evidence, halt)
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
        progress = read_progress(self.journal)
        succeeded = progress.outcome == "succeeded"
        awaiting_delivery = succeeded and self.courier and not final
        failure = None
        if not succeeded or awaiting_delivery:
            try:
                self._observe(progress, awaiting_delivery=awaiting_delivery)
            except ValueError as error:
                failure = explain(error)
        pending = False
        file_failure = None
        if not self.courier:
            pending, file_failure = self.evidence.publish(self._files(), self._stopping)
        elif (delivery := self._delivery) is not None and (
            final or delivery is not self._acknowledged
        ):
            pending, file_failure = self.evidence.publish(
                self._delivered_files(delivery.keys, final),
                self._stopping,
                root_outcome=delivery.outcome,
            )
            if not final and not (pending or file_failure or self._stopping()):
                self._acknowledged = delivery
        failure = file_failure or failure
        if succeeded and not awaiting_delivery and not (pending or failure or self._stopping()):
            self._observe(progress)
        return pending, failure


@contextmanager
def publish_attempt(
    session: Path, attempt: str, run: str, halt: threading.Event, deadline: datetime | None
) -> Iterator[None]:
    if (session / "courier-claim").exists():
        yield
        return
    publisher = AttemptPublisher.start(session, attempt, run, halt)
    if publisher is None:
        yield
        return
    try:
        yield
    finally:
        publisher.finish(
            min(5, max(0, (deadline - datetime.now(UTC)).total_seconds())) if deadline else 5
        )
