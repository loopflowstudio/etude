"""A provider that exists only in memory and runs on a clock the test moves.

Every attempt takes `seconds` of clock time from the moment its session was
created, as many at once as its packet's slots, in the order they were given.
The session ends at its deadline whether or not anyone looks.
"""

from __future__ import annotations

import hashlib
import threading
import time
from base64 import b64encode
from collections import Counter
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from unittest.mock import patch

import psycopg

from etude.launch.commands import ProviderKind
from etude.launch.errors import Refused
from etude.launch.executor import ProviderService
from etude.launch.logs import snapshot_stream
from etude.launch.provisioner.machines import Allocation, Bill, JoinBootstrap, Safeguards
from etude.launch.records import (
    GPU,
    ExperimentCeiling,
    ExperimentLimit,
    Image,
    LogStream,
    Machine,
    MachineTemplate,
    Offer,
    OnDemand,
    Output,
    Pool,
    Provider,
    Session,
    Storage,
)
from etude.launch.scheduler.loop import Scheduler, StageSources
from etude.launch.schemas import (
    OUTBOX_PATH,
    ControlQuote,
    LaunchOrder,
    Observation,
    Outbox,
    Packet,
    Progress,
    QuoteRequest,
    SessionReport,
    Work,
    read_progress,
)
from etude.launch.source import freeze, source_archive
from etude.launch.storage.bucket import BucketStorage
from etude.launch.storage.files import write
from etude.launch.worker import courier
from etude.push import ExperimentCapture, ServerGrantTarget
from etude.records import Outcome, RunRecord
from etude.s3 import Bucket
from etude.server.control import PostgresLauncherStore, SpendingRefused
from etude.server.journal import PostgresJournal, open_outbox
from etude.server.keys import EncryptionKeyring, generate_encryption_key
from etude.server.provisioner import _stage
from etude.spec import Job, RunRequest, expand_runs
from etude.transport import Send
from tests.postgres import fresh_database

L4 = MachineTemplate(
    provider="fake",
    gpu="NVIDIA L4",
    vcpus=6,
    memory_gb=48,
    image=Image(requested="test:fixture", resolved="test@sha256:" + "a" * 64),
)


class Clock:
    def __init__(self) -> None:
        self.now = datetime(2026, 10, 11, 12, 0, tzinfo=UTC)

    def __call__(self) -> datetime:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += timedelta(seconds=seconds)


def _order(
    runs: Job | RunRequest | Sequence[Job | RunRequest], pool: str | None, rent: str | None
) -> QuoteRequest:
    requests = expand_runs(runs)
    experiments = {label for run in requests if (label := run.job.experiment) is not None}
    (experiment,) = experiments or {"fixture"}
    return QuoteRequest(
        experiment=experiment,
        pool=pool,
        rent=rent,
        runs=tuple(
            run
            if run.job.experiment
            else run.model_copy(
                update={"job": run.job.model_copy(update={"experiment": experiment})}
            )
            for run in requests
        ),
    )


def launch_order(
    runs: Job | RunRequest | Sequence[Job | RunRequest],
    pool: str | None = None,
    *,
    rent: str | None = None,
    declaration: ExperimentCapture | None = None,
) -> LaunchOrder:
    order = _order(runs, pool, rent)
    frozen = tuple(freeze(run) for run in order.runs)
    sources = {(run.job.repo, run.job.revision) for run in frozen if run.job.repo is not None}
    archive = None
    if sources:
        ((repo, revision),) = sources
        assert revision is not None
        archive = b64encode(source_archive(repo, revision)).decode()
    return LaunchOrder(
        experiment=order.experiment,
        pool=pool,
        rent=rent,
        runs=frozen,
        source_archive=archive,
        declaration=declaration,
    )


def submit(
    scheduler: Scheduler,
    runs: Job | RunRequest | Sequence[Job | RunRequest],
    pool: str | None = None,
    *,
    rent: str | None = None,
    declaration: ExperimentCapture | None = None,
    place: bool = False,
) -> tuple[str, ...]:
    store = scheduler._store
    assert isinstance(store, PostgresLauncherStore)
    reply = store.submit_request(launch_order(runs, pool, rent=rent, declaration=declaration))
    if isinstance(reply, SpendingRefused):
        raise reply
    if place:
        scheduler.tick()
    return tuple(run.address for run in reply.runs)


def quote_runs(
    scheduler: Scheduler,
    runs: Sequence[RunRequest],
    pool: str | None = None,
    *,
    rent: str | None = None,
) -> ControlQuote:
    store = scheduler._store
    assert isinstance(store, PostgresLauncherStore)
    scheduler.refresh_offers(store.offers_due, store.record_ondemand_offer)
    return store.quote_request(_order(runs, pool, rent), scheduler.now())


def set_ceiling(scheduler: Scheduler, experiment: str, max_usd: Decimal) -> ExperimentLimit:
    store = scheduler._store
    assert isinstance(store, PostgresLauncherStore)
    now = scheduler.now()
    store.set_limit(ExperimentCeiling(experiment=experiment, max_usd=max_usd, set_at=now))
    (limit,) = store.measured_limits(now, experiment).limits
    return limit


def stage_archives(store: PostgresLauncherStore, bucket: Callable[[str], Bucket]) -> StageSources:
    """Keep the real source-upload receipt path, with an in-memory bucket transport."""

    def stage(name: str, runs: Sequence[RunRecord]) -> None:
        with patch("etude.server.provisioner.open_bucket", return_value=bucket(name)):
            _stage(store, name, runs)

    return stage


def claimed_session(id: str, provider_id: str, at: datetime) -> Session:
    return Session(
        id=id,
        supply="test",
        machine=f"test-{id}",
        planned_at=at,
        claimed_at=at,
        provider_id=provider_id,
        started_at=None,
        refused_at=None,
        ended_at=None,
        version=0,
    )


@dataclass
class FakeSession:
    packet: Packet
    created_at: datetime
    killed_at: datetime | None = None
    told_to_finish: bool = False
    stops: dict[str, datetime] = field(default_factory=dict)
    added: list[tuple[Work, datetime]] = field(default_factory=list)

    def work(self) -> list[tuple[Work, datetime]]:
        """Every piece of work with the time it arrived."""
        return [(work, self.created_at) for work in self.packet.work] + self.added


class FakeService:
    def __init__(self, clock: Clock, usd_per_hour: str = "0.59", seconds: int = 600) -> None:
        self.calls: Counter[str] = Counter()
        self.delay_seconds = 0.0
        self.clock = clock
        self.usd_per_hour = Decimal(usd_per_hour)
        self.seconds = seconds
        self.outcome: Callable[[Work], Outcome] = lambda work: "succeeded"
        self.refuse = 0  # how many of the next creates the provider turns down
        self.lose_reply = 0  # how many of the next creates succeed but never answer
        # A session told to finish ends this long after, running nothing added since.
        self.finish_seconds = 0.0
        self.offers = 0
        self.billing_requests: list[datetime] = []
        self.creates = 0
        self.sessions: dict[str, FakeSession] = {}
        self.most_live = 0
        self.staged: list[tuple[str, int]] = []  # each staged commit, with creates before it

    def _call(self, boundary: str) -> None:
        self.calls[boundary] += 1
        if self.delay_seconds:
            time.sleep(self.delay_seconds)

    def started(self, session_id: str) -> bool:
        self._call("bucket")
        return session_id in self.sessions

    def allocation(self, session_id: str) -> Allocation | None:
        self._call("provider")
        return Allocation(
            id=session_id, address=None, usd_per_hour=self.usd_per_hour, created_at=self.clock()
        )

    def bill(self, session: Session, now: datetime) -> Bill | None:
        self.billing_requests.append(now)
        self._call("provider")
        return None

    def offer(self) -> Offer:
        self.offers += 1
        self._call("provider")
        hardware = GPU(id="NVIDIA L4", min_vcpus=6, min_memory_gb=48)
        return Offer(hardware=hardware, usd_per_hour=self.usd_per_hour, available=True)

    def create(
        self, packet: Packet, server_grants: dict[str, ServerGrantTarget] | None = None
    ) -> str:
        self._call("provider")
        self.creates += 1
        if self.refuse:
            self.refuse -= 1
            raise Refused("no capacity")
        self.sessions[packet.session] = FakeSession(packet, self.clock())
        self.most_live = max(self.most_live, sum(self._alive(p) for p in self.sessions.values()))
        if self.lose_reply:
            self.lose_reply -= 1
            raise ConnectionError("the reply never arrived")
        return f"provider-{packet.session}"

    def stage(self, repo: str, commit: str) -> None:
        self._call("bucket")
        self.staged.append((commit, self.creates))

    def add(
        self,
        session_id: str,
        work: Work,
        server_grant: ServerGrantTarget | None = None,
        *,
        finish: bool = False,
    ) -> None:
        self._call("bucket")
        held = self.sessions[session_id]
        if held.told_to_finish:
            return  # its worker has stopped taking work
        if all(work.attempt != known.attempt for known, _ in held.work()):
            held.added.append((work, self.clock()))
        if finish:
            held.told_to_finish = True

    def find(self, session_id: str) -> str | None:
        self._call("provider")
        return f"provider-{session_id}" if session_id in self.sessions else None

    def observe(self, session_id: str) -> Observation:
        self._call("bucket")
        held = self.sessions[session_id]
        return Observation(alive=self._alive(held), progress=self._progress(held))

    def stop(self, session_id: str, attempt: str) -> None:
        self._call("bucket")
        self.sessions[session_id].stops.setdefault(attempt, self.clock())

    def end(self, session_id: str) -> datetime | None:
        self._call("provider")
        held = self.sessions[session_id]
        if self._alive(held):
            held.killed_at = self.clock()
        return self._ended_at(held)

    def finish(self, session_id: str) -> datetime | None:
        # Its work is done, so it ends once it has delivered everything.
        self._call("bucket")
        held = self.sessions[session_id]
        if self._alive(held) and not held.told_to_finish:
            held.told_to_finish = True
            held.killed_at = self.clock() + timedelta(seconds=self.finish_seconds)
        return self._ended_at(held) if not self._alive(held) else None

    def kill(self, session_id: str) -> None:
        self.sessions[session_id].killed_at = self.clock()

    def logs(
        self, session_id: str, attempt: str | None = None, *, producer: str = "job"
    ) -> LogStream:
        self._call("bucket")
        held = self.sessions.get(session_id)
        closed = held is not None and not self._alive(held)
        raw = f"log of {attempt}\n".encode() if attempt else b"startup\n"
        return snapshot_stream(session_id, attempt, producer, raw, closed)

    def _ended_at(self, session: FakeSession) -> datetime:
        """When the session stopped: killed, out of work, or at its deadline."""
        limit = self._limit(session)
        if session.packet.kept and (not session.told_to_finish or session.killed_at is not None):
            return limit
        progress = self._progress(session, limit)
        done = [p.finished_at for p in progress if p.finished_at is not None]
        whole = len(done) == len(session.work())
        finished = max(done) + timedelta(seconds=self.finish_seconds) if whole and done else limit
        return min(finished, limit)

    def _limit(self, session: FakeSession) -> datetime:
        deadline = session.packet.deadline or datetime.max.replace(tzinfo=UTC)
        return min(session.killed_at or deadline, deadline)

    def _alive(self, session: FakeSession) -> bool:
        return self.clock() < self._ended_at(session)

    def _progress(self, session: FakeSession, at: datetime | None = None) -> tuple[Progress, ...]:
        now = min(at or self.clock(), self._limit(session))
        at_deadline = session.packet.deadline is not None and now >= session.packet.deadline
        # When each slot is next free; a running attempt holds its slot past now.
        free = [session.created_at] * session.packet.slots
        busy = datetime.max.replace(tzinfo=UTC)
        progress: list[Progress] = []
        for work, arrived in session.work():
            slot = min(range(len(free)), key=free.__getitem__)
            cursor = max(free[slot], arrived)
            stop = session.stops.get(work.attempt)
            if stop is not None and stop <= cursor:
                progress.append(self._finished(work, None, cursor, "cancelled"))
                continue
            if cursor >= now:
                break
            natural = cursor + timedelta(seconds=min(self.seconds, work.limit_seconds))
            end = natural if stop is None else min(natural, stop)
            if end > now and not at_deadline:
                progress.append(
                    Progress(
                        attempt=work.attempt,
                        started_at=cursor,
                        finished_at=None,
                        outcome=None,
                        cause=None,
                        clocks={},
                        outputs=(),
                        exit_code=None,
                    )
                )
                free[slot] = busy
                continue
            if end > now:
                outcome: Outcome = "out_of_time"
                end = now
            elif stop is not None and stop <= natural:
                outcome = "cancelled"
            elif self.seconds > work.limit_seconds:
                outcome = "out_of_time"
            else:
                outcome = self.outcome(work)
            progress.append(self._finished(work, cursor, end, outcome))
            free[slot] = end
        return tuple(progress)

    @staticmethod
    def _finished(work: Work, started: datetime | None, at: datetime, outcome: Outcome) -> Progress:
        if outcome != "succeeded":
            return Progress(
                attempt=work.attempt,
                started_at=started,
                finished_at=at,
                outcome=outcome,
                cause="setup_failed" if outcome == "lost" else None,
                clocks={},
                outputs=(),
                exit_code=1,
            )
        data = f"weights after {work.attempt}".encode()
        clocks = {} if work.until is None else {work.until.clock: work.until.value}
        output = Output(
            name="weights.pt", sha256=hashlib.sha256(data).hexdigest(), size_bytes=len(data)
        )
        return Progress(
            attempt=work.attempt,
            started_at=started,
            finished_at=at,
            outcome=outcome,
            cause=None,
            clocks=clocks,
            outputs=(output,),
            exit_code=0,
        )


@dataclass
class Bench:
    clock: Clock
    service: FakeService
    scheduler: Scheduler
    store: PostgresLauncherStore
    url: str

    def run(self, seconds: float) -> None:
        """Let time pass and let the launcher look once."""
        self.clock.advance(seconds)
        self.scheduler.tick()

    def join(
        self,
        name: str,
        pool: str | None = None,
        *,
        cost_usd: Decimal = Decimal(0),
        expires_at: datetime | None = None,
    ) -> None:
        join(self.store, name, pool, cost_usd=cost_usd, expires_at=expires_at)


def bench(
    *,
    max_machines: int = 4,
    usd_per_hour: str = "0.59",
    slots: int = 1,
    startup_seconds: int = 0,
    reservation_hours: int = 0,
) -> Bench:
    clock = Clock()
    service = FakeService(clock, usd_per_hour)
    url = fresh_database()
    store = open_store(url, clock=clock)
    free = FakeService(clock, "0")
    kind: ProviderKind = "lium" if reservation_hours else "runpod"
    scheduler = Scheduler(
        store,
        {
            kind: ProviderService(
                lambda held: service,
                Safeguards(reservation_hours=reservation_hours),
                startup_seconds=startup_seconds,
            ),
            "joined": lambda held: free,
        },
        clock=clock,
        sleep=clock.advance,
    )
    scheduler.add_storage(
        Storage(name="test", bucket="bucket", prefix="prefix", provider="s3", region="us-west-2")
    )
    scheduler.set_provider(Provider(name="fake", kind=kind, registry="", storage="test"))
    scheduler.add_ondemand(
        OnDemand(
            name="l4",
            template=L4,
            max_machines=max_machines,
            slots=slots,
            startup_seconds=startup_seconds or None,
        )
    )
    return Bench(clock, service, scheduler, store, url)


def open_store(
    url: str | None = None, *, clock: Callable[[], datetime] = lambda: datetime.now(UTC)
) -> PostgresLauncherStore:
    """The launcher store over `url`, or over a fresh empty database."""
    return PostgresLauncherStore(
        psycopg.connect(url or fresh_database(), autocommit=True), owner="fixture", clock=clock
    )


def join(
    store: PostgresLauncherStore,
    name: str,
    pool: str | None = None,
    *,
    cost_usd: Decimal = Decimal(0),
    expires_at: datetime | None = None,
) -> None:
    """Enroll a machine as `etude machine join` would and heartbeat once, just now.

    Without a pool, the machine gets a pool of its own name.
    """
    if pool is None:
        store.add_pool(Pool(name=name))
    held = pool or name
    store.add_machine(
        Machine(
            name=name,
            pool=held,
            kind="joined",
            storage=store.pool(held).storage,  # a joined machine reads its pool's
            cost_usd=cost_usd,
            expires_at=expires_at,
        )
    )
    store._db.execute("UPDATE machines SET seen_at=now() WHERE name=%s", (name,))


def fixture_join(session: str, expires_at: datetime) -> JoinBootstrap:
    """A boot environment for tests that never enroll the machine."""
    return JoinBootstrap(origin="https://etude.example.invalid", token=f"etudejoin_{session}")


def fixture_journal(store: PostgresLauncherStore, storage: BucketStorage) -> PostgresJournal:
    keyring = EncryptionKeyring(generate_encryption_key())
    return PostgresJournal(store._db, lambda: keyring, storage, owned=False)


def dispatch(journal: PostgresJournal, session: str) -> Outbox:
    machine, sealed, closed = journal._outbox_row(session)
    assert sealed is not None and not closed
    return open_outbox(journal._keyring(), session, machine, sealed)


def report_session(db: psycopg.Connection, session: str, report: SessionReport) -> None:
    db.execute(
        "UPDATE sessions SET report=%s, reported_at=now() WHERE id=%s",
        (report.model_dump_json(), session),
    )


def drive_courier(journal: PostgresJournal, root: Path, env: dict[str, str], send: Send) -> None:
    """Relay retained reports in provider fixtures that do not start Web."""
    session = env["ETUDE_SESSION"]
    home = root / "sessions" / session
    path = home / OUTBOX_PATH
    path.parent.mkdir(parents=True)
    with psycopg.connect(journal._db.info.dsn, autocommit=True) as db:

        def report(ended: bool) -> None:
            attempts = home / "attempts"
            observation = Observation(
                alive=not ended,
                progress=tuple(
                    read_progress(p, require_delivered=True) for p in sorted(attempts.iterdir())
                )
                if attempts.exists()
                else (),
            )
            report_session(
                db,
                session,
                SessionReport(
                    observation=observation,
                    started=(home / "pid").exists(),
                    ended_at=datetime.now(UTC) if ended else None,
                ),
            )

        def outbox() -> bytes:
            row = db.execute(
                "SELECT machine,outbox FROM sessions WHERE id=%s", (session,)
            ).fetchone()
            assert row is not None
            return (
                open_outbox(journal._keyring(), session, row[0], row[1]).model_dump_json().encode()
            )

        first = outbox()
        path.write_bytes(first)
        errors: list[Exception] = []

        def run() -> None:
            try:
                courier.run(home, send, 0.05)
            except Exception as error:
                errors.append(error)

        worker = threading.Thread(target=run, daemon=True)
        worker.start()
        try:
            while worker.is_alive():
                current = outbox()
                if current != first:
                    write(path, current.decode())
                    first = current
                report(False)
                worker.join(0.05)
        finally:
            if worker.is_alive():
                pending = Outbox.model_validate_json(first)
                (home / "stop").mkdir(exist_ok=True)
                for work in (*pending.packet.work, *pending.work):
                    (home / "stop" / work.attempt).touch()
                (home / "finish").touch()
                worker.join(5)
        if errors:
            raise errors[0]
        url = env["ETUDE_BOOTSTRAP_LOG_URL"]
        ended = datetime.now(UTC)
        send("PUT", url, f"{ended.isoformat()} bootstrap: [producer closed]\n".encode(), {})
        report(True)
