"""Publish attempt observations and sealed evidence from the attempt's host.

Local commands and workers publish from disk. Courier outcomes follow canonical delivery.
"""

from __future__ import annotations

import os
import secrets
import socket
import sys
import threading
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from tempfile import NamedTemporaryFile, TemporaryDirectory

from etude.block_file import parse, select
from etude.carriage import EVAL_BLOCK_INDEX, Publication, open_directory, open_regular_file
from etude.deadline import limit_time, remaining
from etude.errors import explain, sanitize
from etude.push import (
    MAX_FILE_BYTES,
    REPORT_FILE,
    AttemptContext,
    AttemptObservation,
    ConsoleObservation,
    EvidencePending,
    EvidenceRefused,
    ServerGrantTarget,
    ServerSigner,
    SupersededAttempt,
    evaluation_file,
    evaluation_table,
    member_folder,
    post_evidence,
    post_file,
    run_file,
    split_run_key,
)
from etude.records import Cause, Outcome, RunProgress, RunRecord, Tally, read_result
from etude.spec import Until

LOCAL_ATTEMPT = ".server-attempt"

_Version = tuple[int, int, int]  # inode, mtime_ns and size of one local file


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
        self._report_sent = False
        self._sent: dict[str, _Version] = {}
        # A refused version can only be retried after a rewrite.
        self._refused: dict[str, _Version] = {}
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
            except (OSError, ValueError) as error:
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
        except (OSError, ValueError) as error:
            observation_failure = explain(error)
        delivery = self._delivery
        if not final and delivery is self._acknowledged:
            delivery = None
        root_outcome = None if delivery is None else delivery.outcome
        # A final courier pass can have delivered the run's outcome before an exit was recorded.
        send_outcome = final and root_outcome is not None if self.courier else done
        if (done or send_outcome) and not self._stopping():
            try:
                self._send("run.json", None)
            except FileNotFoundError:
                pass
            if send_outcome:
                try:
                    self._send("outcome.json", root_outcome)
                except FileNotFoundError:
                    pass
            if observation_failure:
                return False, observation_failure
        pending = False
        failure = None
        skipped: set[str] = set()
        for key in self._keys(delivery=delivery):
            if self._stopping() or (not final and self._finish_by is not None):
                break
            folder, _, name = key.rpartition("/")
            if name == EVAL_BLOCK_INDEX and folder in skipped:
                continue
            try:
                sent = self._send(key, root_outcome)
                if sent and key == "run.json" and not self._report_sent:
                    self._send_report()
                if not sent and name.endswith(".parquet"):
                    skipped.add(folder)
            except FileNotFoundError:
                # Files can disappear after selection when metrics compact.
                continue
            except EvidencePending:
                pending = True
            except ValueError as error:
                failure = explain(error)
            except OSError as error:
                failure = explain(error)
                break
        if delivery is not None and not (pending or failure or self._stopping()):
            self._acknowledged = delivery
        return pending, failure or observation_failure

    def _send_report(self) -> None:
        target = self._target()
        if target.report_json is not None:
            try:
                post_file(target, REPORT_FILE, target.report_json.encode(), datetime.now(UTC))
            except EvidenceRefused as error:
                print(
                    f"Etude Server: skipped {REPORT_FILE}: {explain(error)}",
                    file=sys.stderr,
                    flush=True,
                )
        self._report_sent = True

    def _keys(self, *, delivery: Publication | None) -> Iterator[str]:
        yield "run.json"
        record = self._record
        root = self._root
        members = tuple(filter(member_folder, record.members)) if record and record.members else ()
        for member in members:
            yield member + "/run.json"
            yield from (member + "/" + key for key in self._run_files(root / member))
        yield from self._run_files(root)
        if record and record.kind == "evaluation":
            for member in members:
                yield from self._blocks(member)
            yield from self._blocks("")
            for member in members:
                outcome = member + "/outcome.json"
                if not self.courier or (delivery is not None and outcome in delivery.keys):
                    yield outcome
        if not self.courier:
            yield "outcome.json"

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

    def _blocks(self, member: str) -> Iterator[str]:
        blocks = self._root / member / "blocks"
        scope = member + "/" if member else ""
        # Prioritize the newest seal. An acknowledged index covers all its tables.
        for folder in sorted(_names(blocks), reverse=True):
            prefix = f"blocks/{folder}/"
            index = scope + prefix + EVAL_BLOCK_INDEX
            if index in self._sent or not evaluation_file(prefix + EVAL_BLOCK_INDEX):
                continue
            files = _names(blocks / folder)
            if EVAL_BLOCK_INDEX in files:
                yield from sorted(
                    scope + prefix + name for name in files if evaluation_table(prefix + name)
                )
                yield index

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
        target = self._target()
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
            context=target.context,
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
            target,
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

    def _send(self, key: str, root_outcome: bytes | None) -> bool:
        remaining()
        _, name = split_run_key(key)
        if name.startswith("blocks/") and key in self._sent:
            return True  # Acknowledged evaluation evidence is immutable.
        with open_regular_file(self._root / key) as stream:
            info = os.fstat(stream.fileno())
            version = (info.st_ino, info.st_mtime_ns, info.st_size)
            if version == self._sent.get(key):
                return True
            if version == self._refused.get(key):
                return False
            body = stream.read(MAX_FILE_BYTES + 1) if info.st_size <= MAX_FILE_BYTES else None
        try:
            if body is None or len(body) > MAX_FILE_BYTES:
                raise EvidenceRefused(
                    f"exceeds the Etude Server's {MAX_FILE_BYTES // 2**20} MiB file limit"
                )
            if key == "outcome.json" and root_outcome is not None and body != root_outcome:
                return False  # A later bucket delivery owns the rewritten outcome.
            if key == "run.json":
                self._record = RunRecord.model_validate_json(body)
            post_file(self._target(), key, body, datetime.fromtimestamp(info.st_mtime, UTC))
        except EvidenceRefused as error:
            self._refused[key] = version
            print(f"Etude Server: skipped {key}: {explain(error)}", file=sys.stderr, flush=True)
            return False
        self._sent[key] = version
        return True


def _names(directory: Path) -> list[str]:
    try:
        with open_directory(directory) as fd, os.scandir(fd) as entries:
            return [entry.name for entry in entries if not entry.is_symlink()]
    except FileNotFoundError:
        return []


@dataclass(frozen=True)
class LocalPublication:
    signer: ServerSigner
    report_json: str | None = None


@contextmanager
def publish_local(
    server: LocalPublication,
    run: str,
    root: Path,
    *,
    run_uid: str,
    until: Until | None = None,
    source: str | None = None,
    config: str | None = None,
    stops: tuple[type[Exception], ...],
) -> Iterator[Path]:
    """Publish a CLI attempt from disk while its parent owns the issuer key."""
    attempt = secrets.token_hex(16)
    started_at = datetime.now(UTC)
    context = AttemptContext(
        machine=socket.gethostname(),
        hardware=None,
        max_attempts=None,
        until=until,
        source=source,
        config=sanitize(config) if config else config,
    )
    issued: ServerGrantTarget | None = None
    renew_at = 0

    def target() -> ServerGrantTarget:
        # The CLI may run indefinitely, including through a receiver outage.
        nonlocal issued, renew_at
        now = int(time.time())
        if issued is None or now >= renew_at:
            issued = server.signer.issue(
                run=run,
                run_uid=run_uid,
                attempt=attempt,
                expires=now + 3600,
                context=context,
                report_json=server.report_json,
            )
            renew_at = now + 1800
        return issued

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
