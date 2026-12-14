"""Messages between the launcher, its worker sessions and the hosted view.

One packet goes out per session; one journal entry per attempt comes back. The
service never decides anything about jobs. The `session` key and service
arguments identify one working session, on added and rented machines alike.
"""

from __future__ import annotations

import re
from collections import deque
from contextlib import suppress
from datetime import datetime
from decimal import Decimal
from pathlib import Path
from typing import Annotated, Literal

from pydantic import ConfigDict, Field, field_validator, model_validator

from etude.cache import Content
from etude.identity import SAFE_NAME
from etude.launch.logging import LIMIT, TRUNCATED, Console
from etude.launch.records import (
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
    Session,
    Storage,
    Target,
)
from etude.launch.storage.download import Download
from etude.launch.storage.files import write
from etude.launch.usage import Transfer
from etude.push import (
    MAX_LAUNCH_REQUEST_BYTES,
    AttemptContext,
    ConsoleObservation,
    ExperimentCapture,
    MachineHardware,
    MachineText,
    ServerGrantTarget,
    Telemetry,
)
from etude.records import (
    Cause,
    Digest,
    Outcome,
    RunProgress,
    RunUid,
    RunWriter,
    Tally,
    read_result,
)
from etude.s3 import Grant
from etude.spec import (
    Input,
    Job,
    Preparation,
    Record,
    Resources,
    RunRequest,
    Runtime,
    Until,
    Variable,
)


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
    resources: Resources | None = None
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

    def place(self, session: Path, grants: dict[str, ServerGrantTarget]) -> None:
        """Make the packet executable after installing its grants outside the packet."""
        for work in self.work:
            if grant := grants.get(work.attempt):
                grant.place(session, work.attempt)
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
    prune_state: str | None = Field(default=None, exclude_if=lambda digest: digest is None)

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


def describe_attempt(session: Session, spec: Job) -> AttemptContext:
    """Describe the placement and source. The server already holds the config in the spec."""
    return AttemptContext(
        machine=session.machine,
        hardware=str(session.hardware) if session.hardware else None,
        max_attempts=spec.max_attempts,
        until=spec.until,
        source=spec.revision,
        config=None,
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


def read_progress(home: Path, *, require_delivered: bool = False) -> Progress:
    """Read the attempt journal, using the courier's receipt when storage owns delivery."""
    claim, finished, log = home / "claim", home / "finished.json", home / "log"
    started = datetime.fromisoformat(claim.read_text()) if claim.exists() else None
    if not finished.exists():
        size = 0
        with suppress(FileNotFoundError):
            size = log.stat().st_size  # final delivery may have just removed the log
        progress = Progress.running(
            home.name,
            started,
            read_result(home / "outputs"),
            log_bytes=size,
        )
        if require_delivered:
            progress = progress.model_copy(update={"delivered": False})
    else:
        progress = Finished.model_validate_json(finished.read_text()).progress(
            home.name, started, delivered=not require_delivered or (home / "delivered").exists()
        )
    if require_delivered:
        with suppress(FileNotFoundError):
            return progress.model_copy(update={"prune_state": (home / "prune-state").read_text()})
    return progress


class Fetch(Record):
    """Read links to the files a session's work needs before it runs, each verified by digest."""

    # Each placed at SESSION/sources/WORK_SOURCE_NAME.tar.
    sources: dict[str, Download] = Field(default_factory=dict)
    # Each placed at SESSION/inputs/SHA256, shared by the attempts given it.
    inputs: tuple[Download, ...] = ()


class StorageDelivery(Record):
    """Bucket access for an outbox's sources, inputs, resumed state and run outputs."""

    runs: dict[str, Grant] = Field(default_factory=dict, repr=False)
    fetch: Fetch = Field(default_factory=Fetch, repr=False)
    restore: dict[str, str] = Field(default_factory=dict, repr=False)


class AttemptRecord(Record):
    """`<run>/attempts/<attempt>.json`: one attempt as far as it has got.

    Rewritten as it moves: started, reporting progress, exited, delivered.
    `exited` holds the worker's final journal entry from the moment it exists,
    before any file is sent, so a delivery that never completes cannot hide
    how the job ended; `delivered` says the attempt's files are stored, and an
    attempt is complete when both hold. Older receipts can include log offsets.
    """

    started_at: datetime | None = None
    result: RunProgress = Field(default_factory=RunProgress)
    exited: Finished | None = None
    delivered: bool = False
    log_ends: tuple[int, ...] | None = None


OUTBOX_PATH = Path(".storage/outbox.json")
COURIER_DELIVERED = OUTBOX_PATH.with_name("delivered")


class Outbox(Record):
    """Everything a joined machine's session should hold so far.

    Cumulative, so a host can apply the latest outbox without earlier replies.
    """

    packet: Packet
    grants: dict[str, ServerGrantTarget] = Field(default_factory=dict, repr=False)
    storage: StorageDelivery | None = Field(default=None, repr=False)
    work: tuple[Work, ...] = ()  # added after the packet
    stop: tuple[str, ...] = ()
    finish: bool = False  # no more work will come
    end: bool = False  # stop the worker now

    @property
    def all_work(self) -> tuple[Work, ...]:
        return self.packet.work + self.work


class SessionReport(Record):
    """A joined session's folder as its host last read it."""

    observation: Observation
    started: bool  # the worker process was spawned
    ended_at: datetime | None = None
    outbox: str | None = None  # last body applied by the host, not just received


class MachineHeartbeat(Record):
    """Current hardware, labels, utilization and sessions from a joined machine.

    A final heartbeat marks a clean stop.
    """

    labels: tuple[MachineText, ...] = ()
    hardware: MachineHardware
    telemetry: Telemetry | None = None
    ended: bool = False
    sessions: dict[str, SessionReport] = Field(default_factory=dict)


class MachineReply(Record):
    """Open sessions, with outbox bodies only where the host has not applied them."""

    sessions: tuple[Outbox, ...] = ()
    unchanged: tuple[str, ...] = ()
    digest: str | None = None  # Web's version of the single changed outbox
    usage_accepted: str | None = None  # session whose transfer batch Web retained


# Control-plane requests and replies of Etude Server's launch, quote, cancel and limit routes.

_Name = Annotated[str, Field(pattern=SAFE_NAME.pattern)]
_SourceSize = Annotated[int, Field(strict=True, ge=1, le=MAX_LAUNCH_REQUEST_BYTES)]


class SourceUploadRequest(Record):
    """Plan staging in one named storage or in the storages a launch can use."""

    model_config = ConfigDict(extra="forbid")

    sha256: Digest
    size_bytes: _SourceSize
    pool: _Name | None = None
    rent: _Name | None = None
    storage: _Name | None = None

    @model_validator(mode="after")
    def _one_target(self) -> SourceUploadRequest:
        if self.storage is not None and (self.pool is not None or self.rent is not None):
            raise ValueError("storage cannot be combined with pool or rent")
        return self


class SourceUploadTarget(Record):
    """One storage's existing object or the signed PUT needed to stage it."""

    storage: _Name
    key: str
    present: bool
    upload_url: str | None = Field(default=None, min_length=1, repr=False)
    headers: dict[str, str] = Field(default_factory=dict, repr=False)
    expires_at: datetime | None = None

    @model_validator(mode="after")
    def _needs_upload(self) -> SourceUploadTarget:
        if self.present == (self.upload_url is not None):
            raise ValueError("only a missing source needs an upload URL")
        return self


class SourceUploadPlan(Record):
    """Every storage that needs the archive. An empty list asks for inline staging."""

    sha256: Digest
    size_bytes: _SourceSize
    uploads: tuple[SourceUploadTarget, ...]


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
    source_archive: str | None = Field(
        default=None, min_length=1, repr=False, exclude_if=lambda archive: archive is None
    )
    # Older servers forbid unknown fields, even when they are null.
    source_archive_sha256: Digest | None = Field(default=None, exclude_if=lambda v: v is None)
    source_archive_size_bytes: _SourceSize | None = Field(
        default=None, exclude_if=lambda v: v is None
    )
    declaration: ExperimentCapture | None = None
    require_ceiling: bool = False

    @model_validator(mode="after")
    def _declares_the_experiment(self) -> LaunchOrder:
        if self.declaration is not None and self.declaration.experiment != self.experiment:
            raise ValueError("the declaration must name the request's experiment")
        return self

    @model_validator(mode="after")
    def _one_archive(self) -> LaunchOrder:
        digest, size = self.source_archive_sha256, self.source_archive_size_bytes
        if (digest is None) != (size is None):
            raise ValueError("a staged source needs both its digest and size")
        if digest is not None and self.source_archive is not None:
            raise ValueError("a launch cannot carry both an inline and a staged source archive")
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


class ReportCatalogEntry(Record):
    """One structured report record returned by `GET /api/reports` and public catalog reads."""

    experiment: str
    title: str
    summary: str | None = None
    tier: Literal["milestone", "experiment"] = "experiment"
    authorship: Literal["agent", "human"] | None = None
    published_at: datetime | None = None
    verdict: str | None = None
    inquiries: tuple[str, ...] = ()
    tags: tuple[str, ...] = ()
    sources: tuple[str, ...] = ()
    summarized_by: tuple[str, ...] = ()
    revisit: tuple[str, ...] = ()
    has_narrative: bool = False
    state: Literal["open", "completed"]
    built_at: datetime | None = None
    declared_at: datetime | None = None
    owner: str | None = None
    headline: str | None = None
    runs_label: str | None = None
    report_url: str
    colab_url: str | None = None

    @field_validator("tier", mode="before")
    @classmethod
    def _normalize_tier(cls, value: object) -> object:
        if isinstance(value, str) and value.strip().lower() in {"milestone", "digest", "paper"}:
            return "milestone"
        return value

    @field_validator("authorship", mode="before")
    @classmethod
    def _normalize_authorship(cls, value: object) -> object:
        if value is None:
            return None
        if isinstance(value, str):
            cleaned = value.strip().lower()
            if cleaned == "human":
                return "human"
            if cleaned in {"agent", "human-edited"}:
                return "agent"
        return value


class ReportCatalog(Record):
    """Structured query result across experiments' reports and revisit triggers."""

    generated_at: datetime
    reports: tuple[ReportCatalogEntry, ...]


type InquiryStatus = Literal["active", "answered", "parked"]
type QueueStatus = Literal["queued", "running", "done", "dropped"]
type FindingStanding = Literal[
    "hypothesis", "reported", "supported", "qualified", "inconclusive", "refuted", "superseded"
]
type FindingResult = Literal["positive", "negative", "inconclusive", "mixed"]
type EvidenceStance = Literal["supports", "qualifies", "refutes"]
type PaperIdentityKind = Literal["arxiv", "doi", "url"]


class InquiryView(Record):
    model_config = ConfigDict(extra="ignore")

    slug: str
    title: str
    statement: str = ""
    scope: str = ""
    useful_evidence: str = ""
    body: str = ""
    body_authorship: Literal["agent", "human"] = "agent"
    body_updated_at: datetime | None = None
    parent: str | None = None
    refines: tuple[str, ...] = ()
    status: InquiryStatus = "active"
    owner: str | None = None
    compute_budget_usd: Decimal | None = None
    agent_budget_usd: Decimal | None = None
    compute_spent_usd: Decimal = Decimal("0.00")
    agent_spent_usd: Decimal = Decimal("0.00")
    queued_count: int = 0
    running_count: int = 0
    experiment_count: int = 0
    milestone_count: int = 0
    finding_count: int = 0
    paper_count: int = 0
    updated_at: datetime

    @property
    def total_spent_usd(self) -> Decimal:
        return self.compute_spent_usd + self.agent_spent_usd


class InquiryList(Record):
    model_config = ConfigDict(extra="ignore")

    generated_at: datetime
    inquiries: tuple[InquiryView, ...] = ()


class QueueEntry(Record):
    model_config = ConfigDict(extra="ignore")

    id: str
    inquiry: str | None = None
    title: str
    hypothesis: str = ""
    ref: str | None = None
    est_usd: Decimal | None = None
    rank: int
    status: QueueStatus = "queued"
    owner: str | None = None
    compute: str | None = None
    experiment: str | None = None
    note: str = ""
    created_by: str
    created_at: datetime
    updated_at: datetime
    compute_spent_usd: Decimal = Decimal("0.00")
    agent_spent_usd: Decimal = Decimal("0.00")

    @property
    def runnable(self) -> bool:
        return self.ref is not None and bool(self.ref.strip())


class QueueBoard(Record):
    model_config = ConfigDict(extra="ignore")

    generated_at: datetime
    inquiries: tuple[InquiryView, ...] = ()
    entries: tuple[QueueEntry, ...] = ()


class AgentSpendReceipt(Record):
    model_config = ConfigDict(extra="ignore")

    id: int
    inquiry: str | None = None
    queue_entry_id: str | None = None
    owner: str | None = None
    usd: Decimal
    tokens: int | None = None
    note: str = ""
    recorded_at: datetime


class FindingEvidence(Record):
    model_config = ConfigDict(extra="ignore")

    experiment: str
    stance: EvidenceStance = "supports"
    locator: str = ""
    note: str = ""


class FindingView(Record):
    model_config = ConfigDict(extra="ignore")

    id: str
    statement: str
    standing: FindingStanding = "reported"
    result: FindingResult = "inconclusive"
    scope: str = ""
    limitations: str = ""
    uncertainty: str = ""
    revisit_when: tuple[str, ...] = ()
    authorship: Literal["agent", "human"] = "agent"
    created_by: str = ""
    reviewed_by: str | None = None
    reviewed_at: datetime | None = None
    inquiries: tuple[str, ...] = ()
    evidence: tuple[FindingEvidence, ...] = ()
    created_at: datetime
    updated_at: datetime


class FindingList(Record):
    model_config = ConfigDict(extra="ignore")

    generated_at: datetime
    findings: tuple[FindingView, ...] = ()


class PaperPlacement(Record):
    model_config = ConfigDict(extra="ignore")

    inquiry: str
    reports: str = ""
    transfer_limit: str = ""


class PaperView(Record):
    model_config = ConfigDict(extra="ignore")

    id: str
    identity_kind: PaperIdentityKind
    identity_value: str
    title: str
    authors: tuple[str, ...] = ()
    year: int | None = None
    venue: str = ""
    url: str = ""
    placements: tuple[PaperPlacement, ...] = ()
    created_by: str = ""
    created_at: datetime
    updated_at: datetime


class PaperList(Record):
    model_config = ConfigDict(extra="ignore")

    generated_at: datetime
    papers: tuple[PaperView, ...] = ()
