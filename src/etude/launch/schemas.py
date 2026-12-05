"""Messages between the launcher, its worker sessions and the hosted view.

One packet goes out per session; one journal entry per attempt comes back. The
service never decides anything about jobs. The `session` key and service
arguments identify one working session, on added and rented machines alike.
"""

from __future__ import annotations

import re
from collections import deque
from datetime import datetime
from decimal import Decimal
from pathlib import Path
from typing import Annotated, Literal

from pydantic import ConfigDict, Field, field_validator, model_validator

from etude.cache import Content
from etude.errors import LauncherError, sanitize
from etude.identity import SAFE_NAME
from etude.launch.logging import LIMIT, TRUNCATED, Console
from etude.launch.records import (
    BootstrapLinks,
    Diagnostic,
    ExperimentLimit,
    ExperimentSpend,
    Limit,
    MachineStatus,
    Offer,
    OnDemand,
    Output,
    Pool,
    Prepared,
    Provider,
    Quote,
    Rental,
    RunAttempt,
    Session,
    Storage,
    Target,
)
from etude.launch.storage.download import Download
from etude.launch.storage.files import write
from etude.launch.usage import Transfer
from etude.push import (
    AttemptContext,
    AttemptExit,
    ConsoleObservation,
    ExperimentCapture,
    MachineHardware,
    MachineText,
    ServerGrantTarget,
)
from etude.records import (
    Cause,
    Outcome,
    RunProgress,
    RunRecord,
    RunUid,
    RunWriter,
    Tally,
    read_result,
)
from etude.s3 import Grant
from etude.spec import Input, Preparation, Record, RunRequest, Runtime, Until, Variable


class Work(Record):
    """One attempt as the session sees it."""

    setup: str | None = None
    cleanup: str | None = None
    stop_seconds: float | None = Field(default=None, gt=0, allow_inf_nan=False)
    cleanup_seconds: float | None = Field(default=None, gt=0, allow_inf_nan=False)
    runtime: Runtime | None = None
    prepare: Preparation | None = None
    attempt: str
    command: str
    limit_seconds: int
    limit_kind: Limit  # Already running workers may still require this in newly delivered work.
    seed: int | None
    until: Until | None  # the job's target; crosses as "clock=value"
    config: str | None
    repo: str | None
    commit: str | None
    archive: Content | None = Field(default=None, exclude_if=lambda archive: archive is None)
    run: str  # names the run's folder in storage, shared by all its attempts
    run_uid: RunUid | None = Field(default=None, exclude_if=lambda uid: uid is None)
    # A retry: restore its run's records and out files before starting. When
    # its latest attempt ran on this machine (`here`), the folder there is
    # newer than storage and is restored only if it is gone: a wiped disk, or
    # another machine behind the same address.
    resumes: bool = False
    here: bool = False
    # Producer run -> source storage when its files are in another bucket.
    read_from: dict[str, str] = Field(default_factory=dict, exclude_if=lambda sources: not sources)
    job: str | None = None
    job_name: str | None = None
    experiment: str | None = None
    inputs: tuple[Input, ...] = ()  # delivered to SESSION/inputs/SHA256
    environment: tuple[Variable, ...] = ()

    @property
    def source_name(self) -> str | None:
        return self.commit if self.archive is None else self.archive.sha256

    def place(self, session: Path, grant: ServerGrantTarget | None) -> None:
        """Publish kept work only after its private grant is in place."""
        if grant:
            grant.place(session, self.attempt)
        write(session / "work" / f"{self.attempt}.json", self.model_dump_json())

    @field_validator("commit")
    @classmethod
    def _valid_commit(cls, value: str | None) -> str | None:
        if value is not None and (
            not re.fullmatch(r"[A-Za-z0-9._-]+", value) or value in (".", "..")
        ):
            raise ValueError(f"invalid commit {value!r}")
        return value


class Packet(Record):
    delivery_seconds: float | None = Field(default=None, gt=0, allow_inf_nan=False)
    log_seconds: float | None = Field(default=None, gt=0, allow_inf_nan=False)
    startup_deadline: datetime | None = None
    session: str  # the session's id, which also names its journal folder
    deadline: datetime | None
    work: tuple[Work, ...]
    kept: bool = False  # stay until the deadline and take work as it is added
    autorun: bool = False
    cap_usd: Decimal = Decimal(0)
    cap_units: Decimal | None = None
    max_units_per_hour: Decimal | None = None
    slots: int = Field(default=1, ge=1)  # attempts the worker runs at once

    def place(self, session: Path, grants: dict[str, ServerGrantTarget]) -> None:
        """Make the packet executable after installing its grants outside the packet."""
        for attempt, grant in grants.items():
            grant.place(session, attempt)
        write(session / "packet.json", self.model_dump_json())


class Progress(Record):
    """The journal for one attempt, as far as it has been written."""

    attempt: str
    started_at: datetime | None
    finished_at: datetime | None
    outcome: Outcome | None
    cause: Cause | None
    clocks: dict[str, float]
    outputs: tuple[Output, ...]
    exit_code: int | None
    prepared: Prepared | None = None
    tally: Tally | None = None
    writers: tuple[RunWriter, ...] = ()
    # False when the job's end is known but its files are not confirmed stored:
    # the launcher waits for them while the machine lives, and settles without them after.
    delivered: bool = True
    # Bytes of the job's log stored so far, so a reader fetches only when it grew.
    log_bytes: int = 0

    @classmethod
    def running(
        cls,
        attempt: str,
        started_at: datetime | None,
        result: RunProgress,
        *,
        log_bytes: int = 0,
    ) -> Progress:
        """An unfinished attempt's progress from its claim, job-owned result and log size."""
        return cls(
            attempt=attempt,
            started_at=started_at,
            finished_at=None,
            outcome=None,
            cause=None,
            clocks=result.clocks,
            outputs=(),
            exit_code=None,
            tally=result.tally,
            writers=result.writers,
            log_bytes=log_bytes,
        )


class Observation(Record):
    alive: bool  # False once the session can write nothing more
    progress: tuple[Progress, ...]
    transfers: tuple[Transfer, ...] = ()
    start_unknown: bool = False  # durable startup intent, but attempt claims may not have arrived


class Finished(Record):
    """Terminal execution facts, stored by the worker in `attempts/<attempt>/finished.json`.

    Its journal entry without the attempt and start time, which its folder and
    claim supply (`progress`).
    """

    finished_at: datetime
    outcome: Outcome
    cause: Cause | None
    clocks: dict[str, float]
    outputs: tuple[Output, ...]
    exit_code: int | None
    prepared: Prepared | None = None
    tally: Tally | None = None
    writers: tuple[RunWriter, ...] = ()

    def progress(
        self,
        attempt: str,
        started_at: datetime | None,
        *,
        delivered: bool = True,
        log_bytes: int = 0,
    ) -> Progress:
        return Progress(
            attempt=attempt,
            started_at=started_at,
            finished_at=self.finished_at,
            outcome=self.outcome,
            cause=self.cause,
            clocks=self.clocks,
            outputs=self.outputs,
            exit_code=self.exit_code,
            prepared=self.prepared,
            tally=self.tally,
            writers=self.writers,
            delivered=delivered,
            log_bytes=log_bytes,
        )


def describe_attempt(session: Session, run: RunRecord) -> AttemptContext:
    """Display context shared by the hosted grant and the controller's exit."""
    spec = run.launch.spec
    return AttemptContext(
        machine=session.machine,
        hardware=str(session.hardware) if session.hardware else None,
        max_attempts=spec.max_attempts,
        until=spec.until,
        source=spec.revision,
        config=sanitize(spec.config) if spec.config else spec.config,
    )


class ConsoleTail:
    """Retain the latest whole sanitized lines for a hosted attempt's console."""

    def __init__(self, *, max_bytes: int | None = LIMIT) -> None:
        self.position = 0
        self._max_bytes = max_bytes
        self._gaps = self._skip_partial = False
        self._lines: deque[str] = deque()
        self._size = 0
        self._offset = 0
        self._console = Console("job", retain=self._append)

    def skip_to(self, position: int) -> None:
        """Jump over an unscanned prefix without treating raw bytes as sanitized text."""
        self.position = position
        self._offset += sum(map(len, self._lines)) + 1  # one position marks the unknown gap
        self._lines.clear()
        self._size = 0
        self._gaps = self._skip_partial = True
        self._console = Console("job", retain=self._append)

    def _append(self, line: str) -> None:
        # A live snapshot ends at a line boundary, including its newline.
        line += "\n"
        self._lines.append(line)
        self._size += len(line.encode())
        self._gaps |= TRUNCATED in line
        while len(self._lines) > 500 or (
            self._max_bytes is not None and self._size > self._max_bytes
        ):
            removed = self._lines.popleft()
            self._size -= len(removed.encode())
            self._offset += len(removed)
            self._gaps = True

    def write(self, body: bytes) -> None:
        self.position += len(body)
        if self._skip_partial:
            # Starting inside a line could expose the rest of a credential.
            _, newline, body = body.partition(b"\n")
            self._skip_partial = not newline
        self._console.write(body)

    def observation(self, *, complete: bool) -> ConsoleObservation:
        if complete:
            self._console.write(b"", final=True)
        return ConsoleObservation(
            position=self.position,
            body="".join(self._lines),
            gaps=self._gaps,
            complete=complete,
            text_offset=self._offset,
        )


def build_exit(
    attempt: RunAttempt,
    facts: Finished | RunAttempt,
    context: AttemptContext,
    *,
    started_at: datetime | None = None,
    console: ConsoleObservation | None = None,
) -> AttemptExit:
    """Combine terminal facts with the allocation and any retained console."""
    if facts.finished_at is None or facts.outcome is None:
        raise LauncherError(f"{attempt.run} has an active attempt with no recorded exit")
    return AttemptExit(
        started_at=attempt.started_at or started_at,
        finished_at=facts.finished_at,
        outcome=facts.outcome,
        cause=facts.cause,
        exit_code=facts.exit_code,
        clocks=facts.clocks,
        tally=facts.tally,
        context=context,
        console=console,
    )


def read_progress(home: Path) -> Progress:
    """Read the attempt journal, preferring the final result as soon as it exists."""
    claim, finished, log = home / "claim", home / "finished.json", home / "log"
    started = datetime.fromisoformat(claim.read_text()) if claim.exists() else None
    if not finished.exists():
        return Progress.running(
            home.name,
            started,
            read_result(home / "outputs"),
            log_bytes=log.stat().st_size if log.exists() else 0,
        )
    return Finished.model_validate_json(finished.read_text()).progress(home.name, started)


class Fetch(Record):
    """Read links to the files a session's work needs before it runs, each verified by digest."""

    # Each placed at SESSION/sources/WORK_SOURCE_NAME.tar.
    sources: dict[str, Download] = Field(default_factory=dict)
    # Each placed at SESSION/inputs/SHA256, shared by the attempts given it.
    inputs: tuple[Download, ...] = ()


# Bootstrap starts the version that wrote it. An inbox can receive work from
# a newer scheduler while that worker is still running.
class Bootstrap(Record):
    server_grants: dict[str, ServerGrantTarget] = Field(default_factory=dict, repr=False)
    packet: Packet
    out: Grant  # the session's own folder: its receipt, usage and end note
    runs: dict[str, Grant] = Field(default_factory=dict)  # each run's folder, for the packet's work
    inbox_url: str
    fetch: Fetch = Field(default_factory=Fetch)
    restore: dict[str, str] = Field(default_factory=dict, repr=False)  # see Delivery


class Delivery(Record):
    server_grant: ServerGrantTarget | None = Field(default=None, repr=False)
    work: Work
    access: Grant  # the run's folder
    fetch: Fetch = Field(default_factory=Fetch)
    # Read links to what storage holds of a resumed run's folder, by RUN/KEY.
    # Objects are written whole, so a mutable file longer than when it was
    # listed is a newer version; HTTP lengths and checkpoint records verify reads.
    restore: dict[str, str] = Field(default_factory=dict, repr=False)


class AttemptRecord(Record):
    """`<run>/attempts/<attempt>.json`: one attempt as far as it has got.

    Rewritten as it moves: started, reporting progress, exited, delivered.
    `exited` holds the worker's final journal entry from the moment it exists,
    before any file is sent, so a delivery that never completes cannot hide
    how the job ended; `delivered` says the attempt's files are stored, and an
    attempt is complete when both hold. `log_ends` names the
    stored pieces of what the job printed (`log_piece`) by where each ends, in
    bytes; it is None until the job's log exists. A piece is stored before the
    record that names it, so a reader of the record finds every piece it names.
    """

    started_at: datetime | None = None
    result: RunProgress = Field(default_factory=RunProgress)
    exited: Finished | None = None
    delivered: bool = False
    log_ends: tuple[int, ...] | None = None

    def log_pieces(self, attempt: str) -> tuple[str, ...]:
        """The keys, in the run's folder, of the log's pieces in order."""
        return log_pieces(attempt_log(attempt), self.log_ends or ())


class WorkerLog(Record):
    """`sessions/SESSION/out/worker-log.json`: where the stored pieces of the worker's log end.

    The worker's log goes to its session's folder as an attempt's goes to its
    run's: in pieces (`log_piece`) stored before the record naming them. A
    worker that never read its bootstrap has no grant for them, and sends its
    log whole, once, to `out/worker.log` by the link it was started with.
    """

    ends: tuple[int, ...] = ()

    def pieces(self) -> tuple[str, ...]:
        """The keys, in the session's `out/` folder, of the log's pieces in order."""
        return log_pieces(WORKER_LOG, self.ends)


WORKER_LOG = "worker.log"


def attempt_log(attempt: str) -> str:
    """The key, in its run's folder, under which an attempt's log pieces are kept."""
    return f"attempts/{attempt}.log"


def log_piece(log: str, start: int) -> str:
    """Where the piece of `log` that starts at byte `start` is kept.

    Pieces are sealed once and never rewritten. Named, as Kafka names log
    segments, by their first offset, zero-padded so names sort in log order.
    """
    return f"{log}/{start:020d}"


def log_pieces(log: str, ends: tuple[int, ...]) -> tuple[str, ...]:
    """The keys of `log`'s pieces in order, given where each ends."""
    return tuple(log_piece(log, start) for start in (0, *ends[:-1]))


class Inbox(Record):
    stop: tuple[str, ...] = ()
    work: tuple[Delivery, ...] = ()
    # No more work will come: the session ends once its work is done, after
    # delivering its final files and its end receipt.
    finish: bool = False


# A joined machine's sessions travel over its heartbeat: the scheduler writes
# each session's `Outbox` through the provisioner, Web relays it in the reply,
# and the host lays it out as a session folder for `etude worker` and reports
# that folder back as a `SessionReport`.


class Outbox(Record):
    """Everything a joined machine's session should hold so far.

    Cumulative, so the host applies the whole of it on every heartbeat and a
    lost reply costs nothing.
    """

    packet: Packet
    grants: dict[str, ServerGrantTarget] = Field(default_factory=dict, repr=False)
    # A storage-backed pool's session: the host runs a courier from these links,
    # and its work, stops and finish travel through storage, not this outbox.
    bootstrap: BootstrapLinks | None = Field(default=None, repr=False)
    work: tuple[Work, ...] = ()  # added after the packet
    stop: tuple[str, ...] = ()
    finish: bool = False  # no more work will come
    end: bool = False  # stop the worker now


class SessionReport(Record):
    """A joined session's folder as its host last read it."""

    observation: Observation
    started: bool  # the worker process was spawned
    ended_at: datetime | None = None


class MachineHeartbeat(Record):
    """Current hardware, labels and sessions from a joined machine.

    A final heartbeat marks a clean stop.
    """

    labels: tuple[MachineText, ...] = ()
    hardware: MachineHardware
    ended: bool = False
    sessions: dict[str, SessionReport] = Field(default_factory=dict)


class MachineReply(Record):
    """The heartbeat's answer: the outbox of each session the machine still holds."""

    sessions: tuple[Outbox, ...] = ()


# Operator requests and replies of Etude Server's launch, quote, cancel and limit routes.

_Name = Annotated[str, Field(pattern=SAFE_NAME.pattern)]


class QuoteRequest(Record):
    """Runs for one experiment on a pool, an on-demand, both, or the default target."""

    model_config = ConfigDict(extra="forbid")

    experiment: _Name
    pool: _Name | None = None
    rent: _Name | None = None
    runs: tuple[RunRequest, ...] = Field(min_length=1)

    @model_validator(mode="after")
    def _one_experiment(self) -> QuoteRequest:
        if any(run.job.experiment != self.experiment for run in self.runs):
            raise ValueError("every job must name the request's experiment")
        return self


class LaunchOrder(QuoteRequest):
    source_archive: str | None = Field(default=None, min_length=1, repr=False)
    declaration: ExperimentCapture | None = None
    require_ceiling: bool = False

    @model_validator(mode="after")
    def _declares_the_experiment(self) -> LaunchOrder:
        if self.declaration is not None and self.declaration.experiment != self.experiment:
            raise ValueError("the declaration must name the request's experiment")
        return self


class ControlQuote(Quote):
    experiment: str
    ask_usd: Decimal
    observed_at: datetime
    offer_observed_at: datetime | None  # None when the quote rents nothing


class ControlRun(Record):
    uid: str
    address: str
    experiment: str
    pool: str | None = None
    rent: str | None
    state: Literal["queued", "renting", "setting_up", "running", "stopping"]
    attempt: str | None = None
    machine: str | None = None
    cancel_requested_at: datetime | None = None


class Limits(Record):
    """Spending ceilings and their commitments, read once and stamped with when."""

    observed_at: datetime
    limits: tuple[ExperimentLimit, ...]


class ControlRental(Rental):
    ondemand: str
    session: str
    terminate_requested_at: datetime | None


class TerminationRequest(Record):
    cancel_requested_runs: tuple[str, ...]


class RentalOrder(Record):
    """`etude rent`: hold a machine from an on-demand for `hours`, ending sooner at `max_usd`."""

    hours: float = Field(gt=0)
    max_usd: Decimal | None = Field(default=None, ge=0)


class RentalRequest(RentalOrder):
    """A rental asked of Etude Server; its provisioner settles it with a machine or a refusal."""

    id: str
    ondemand: str
    requested_at: datetime
    machine: str | None = None
    refusal: str | None = None


class ControlOnDemand(OnDemand):
    offer: Offer | None
    offer_observed_at: datetime | None
    wait: str | None


class ControlSpend(ExperimentSpend):
    experiment: str
    max_usd: Decimal | None
    set_at: datetime | None

    def format_committed(self) -> str:
        total = self.format_commitment(self.max_usd)
        return total + ", no limit" if self.max_usd is None else total


class ControlStatus(Record):
    observed_at: datetime
    provisioner_last_pass_at: datetime | None
    warning: str | None
    storages: tuple[Storage, ...]
    providers: tuple[Provider, ...]
    ondemands: tuple[ControlOnDemand, ...]
    spending: tuple[ControlSpend, ...]
    runs: tuple[ControlRun, ...]
    rentals: tuple[ControlRental, ...]
    diagnostics: tuple[Diagnostic, ...]
    default_target: Target
    pools: tuple[Pool, ...]
    machines: tuple[MachineStatus, ...]  # held machines; `GET /api/machines?all=1` adds ended ones
    rental_requests: tuple[RentalRequest, ...]  # waiting, or refused in the last day


class MachineStatuses(Record):
    observed_at: datetime
    machines: tuple[MachineStatus, ...]


class ObservationRequest(Record):
    """Watched stream offsets by run; `None` watches each unfinished run from its start."""

    experiment: str
    positions: dict[str, dict[str, int]] | None = None


class LaunchAdmission(Record):
    id: str
    runs: tuple[ControlRun, ...]
