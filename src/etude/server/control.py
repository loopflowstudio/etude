"""Postgres launcher persistence and the database operations behind the control-plane API.

Allocation and evidence share a run UID. Launcher attempts own the allocation
lifecycle, while pushed attempts retain worker evidence under that same UID.
The caller owns the connection and may use one transaction for an entire ask.
"""

from base64 import b64decode
from binascii import Error as Base64Error
from collections.abc import Callable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from hashlib import sha256
from typing import Annotated, Literal
from uuid import uuid4

from psycopg import Connection, Cursor, sql
from psycopg.errors import UniqueViolation
from psycopg.pq import TransactionStatus
from psycopg.rows import DictRow, TupleRow, dict_row
from psycopg.types.json import Jsonb
from pydantic import BaseModel, Field

from etude.cache import Content
from etude.errors import EtudeError, LauncherError
from etude.experiment_declaration import ExperimentDeclaration
from etude.identity import SAFE_NAME
from etude.launch.logging import bounded
from etude.launch.records import (
    RETRYABLE,
    TRY_EXEMPT,
    Diagnostic,
    ExperimentCeiling,
    ExperimentLimit,
    Hardware,
    Launch,
    LaunchRequest,
    LogChunk,
    LogSelection,
    LogSnapshot,
    LogStream,
    Machine,
    Offer,
    OnDemand,
    PlacementWait,
    Pool,
    Provider,
    Rental,
    RentalSupply,
    RentalTerms,
    RunAttempt,
    RunFiles,
    RunObservation,
    RunStandings,
    Session,
    Stale,
    Standing,
    Storage,
    Supply,
    Target,
    require_spending_limit,
)
from etude.launch.scheduler.costs import Place
from etude.launch.scheduler.loop import Scheduler
from etude.launch.scheduler.placement import validate_rental_job
from etude.launch.scheduler.resources import UsageVector, effective_capacity, resolve_allocation
from etude.launch.schemas import (
    ControlOnDemand,
    ControlQuote,
    ControlRental,
    ControlRun,
    ControlSpend,
    ControlStatus,
    Finished,
    LaunchAdmission,
    LaunchOrder,
    Limits,
    MachineStatuses,
    ObservationRequest,
    QuoteRequest,
    RentalOrder,
    RentalRequest,
    TerminationRequest,
    describe_attempt,
)
from etude.launch.source import address_runs, resubmitted_run, submitted_run, validate_commit
from etude.launch.storage.bucket import longest_grant
from etude.launch.store import LauncherStore
from etude.launch.usage import Transfer, Usage
from etude.push import AttemptExit, AttemptStatus, ConsoleObservation, ExperimentCapture
from etude.records import RunRecord, RunWriter, Tally
from etude.server.billing import billing_hours
from etude.server.keys import retire_rental_join
from etude.server.projection import AttemptProgress
from etude.server.schema import check
from etude.spec import Input, Job, Record, Resources

_LEASE = timedelta(minutes=5)
_RUNS = """SELECT r.*, e.uid, e.experiment,
    CASE WHEN COALESCE(r.source_archive_size_bytes,a.size_bytes) IS NOT NULL
        THEN jsonb_build_object('sha256',r.source_archive_sha256,
            'size_bytes',COALESCE(r.source_archive_size_bytes,a.size_bytes)) END AS archive
    FROM launcher_runs r JOIN runs e ON e.uid = r.run_uid
    LEFT JOIN source_archives a ON a.sha256=r.source_archive_sha256"""
_SESSIONS = """SELECT w.*, COALESCE(m.pool, m.ondemand) AS supply
    FROM sessions w JOIN machines m ON m.name = w.machine"""
# A joined machine is online while its host heartbeats; `etude.join` sends one at
# least every 30 seconds, so 120 seconds of silence means it is gone.
# A joined machine keeps runs where its pool does.
_MACHINES = """SELECT m.name, m.pool, m.ondemand, m.kind, m.cost_usd, m.expires_at,
    m.provider, m.address, COALESCE(m.storage, p.storage) AS storage, m.image, w.claimed_at,
    w.provider_id,
    w.started_at, w.hardware, w.refused_at, w.ended_at AS deleted_at, m.off,
    NULLIF(m.hardware, '{}'::jsonb) AS observed_hardware,
    (m.kind <> 'joined' OR (m.ended_at IS NULL
        AND m.seen_at > statement_timestamp() - interval '120 seconds')) AS online
    FROM machines m LEFT JOIN sessions w ON w.machine=m.name AND m.kind='rented'
    LEFT JOIN pools p ON p.name=m.pool AND m.kind='joined'"""
_OPEN_SESSION_MACHINES = (
    "SELECT machine FROM sessions WHERE ended_at IS NULL AND refused_at IS NULL"
)
_OPEN_ATTEMPT = "EXISTS (SELECT FROM launcher_attempts a WHERE a.run = r.id AND a.outcome IS NULL)"
# Keep the probe on the selected run's attempt index instead of joining all attempt history.
_WAITING = """r.cancel_requested_at IS NULL AND (
    SELECT true FROM launcher_attempts a WHERE a.run = r.id AND a.number > r.resume_after
      AND (a.outcome IS NULL OR (a.outcome <> 'stopped'
           AND (a.outcome <> 'lost' OR NOT COALESCE(a.cause = ANY(%s), false))))
    LIMIT 1) IS NULL"""
_TRIES = """(SELECT count(*) FROM launcher_attempts a WHERE a.run = r.id
    AND (a.cause IS NULL OR a.cause <> ALL(%s)))"""
_QUEUED = f"({_WAITING} AND {_TRIES} < (r.spec ->> 'max_attempts')::bigint)"
_UNFINISHED = f"({_OPEN_ATTEMPT} OR {_QUEUED})"
# Probe references by digest instead of joining all launcher history before LIMIT.
_UNREFERENCED_ARCHIVE = f"""(
    SELECT true FROM launcher_runs r WHERE r.source_archive_sha256=a.sha256 AND {_UNFINISHED}
    LIMIT 1) IS NULL"""
# Keep bills after run deletion, and only reserve the unspent part of each unfinished run's cap.
_COMMITMENTS = f"""SELECT run, coalesce(billed.usd,0) AS spent,
       greatest(held.cap,coalesce(billed.usd,0)) AS committed,
       billed.estimated AND (held.cap IS NULL OR billed.usd>=held.cap) AS estimated
    FROM (
        SELECT r.run_uid AS run,(r.spec ->> 'max_usd')::numeric AS cap
        FROM runs e JOIN launcher_runs r ON r.run_uid=e.uid
        WHERE e.experiment=scope.experiment AND r.rent IS NOT NULL AND {_UNFINISHED}
    ) held FULL JOIN (
        SELECT run,sum(usd) AS usd,bool_or(estimated) AS estimated
        FROM billing_hours WHERE experiment=scope.experiment GROUP BY run
    ) billed USING (run)"""
_ACTIVE_STATE = """CASE WHEN a.id IS NULL THEN 'queued'
    WHEN r.cancel_requested_at IS NOT NULL THEN 'stopping'
    WHEN s.provider_id IS NULL AND EXISTS (SELECT FROM rentals WHERE machine=a.machine)
         THEN 'renting'
    WHEN a.started_at IS NULL THEN 'setting_up' ELSE 'running' END"""
# Read the last allocation by (run, number), independently of any pushed evidence.
RUN_PLACEMENT_JOIN = """LEFT JOIN launcher_runs r ON r.run_uid=e.uid
    LEFT JOIN LATERAL (
        SELECT id,number,session,machine,started_at,outcome,cause FROM launcher_attempts
        WHERE run=r.id ORDER BY number DESC LIMIT 1
    ) a ON true
    LEFT JOIN sessions s ON s.id=a.session"""
RUN_PLACEMENT_COLUMNS = f"""CASE WHEN r.id IS NOT NULL THEN
    CASE WHEN a.outcome IS NULL AND a.id IS NOT NULL THEN {_ACTIVE_STATE}
         WHEN {_QUEUED} THEN 'queued'
         WHEN r.cancel_requested_at IS NOT NULL AND a.id IS NULL THEN 'cancelled'
         ELSE a.outcome END END AS launcher_state,
    r.cancel_requested_at, a.number AS launcher_attempt, a.cause AS launcher_cause"""
_DIAGNOSTIC_BODY = "body || jsonb_build_object('last_seen_at',last_seen_at)"
RETRY_CAUSES = (sorted(RETRYABLE), list(TRY_EXEMPT))
_PASS_SETTING = "provisioner_last_pass_at"
_WAITS_SETTING = "provisioner_placement_waits"
# A resume asks only for the increase over the same ledger snapshot.
_SPEND = f"""CROSS JOIN LATERAL (
    WITH commitments AS MATERIALIZED ({_COMMITMENTS}),
    totals AS (
        SELECT coalesce(sum(committed-spent),0) AS reserved_usd,
               coalesce(sum(committed),0) AS committed_usd,
               coalesce(bool_or(estimated),false) AS estimated FROM commitments
    ), additions AS (
        SELECT coalesce(sum(greatest((a.body ->> 'ask_usd')::numeric-coalesce(c.committed,0),0)),0)
               AS ask_usd
        FROM jsonb_array_elements(%s) a(body) LEFT JOIN launcher_runs r
          ON a.body ->> 'resume_version' IS NOT NULL AND r.id=a.body ->> 'run'
        LEFT JOIN commitments c ON c.run=r.run_uid
        WHERE a.body ->> 'experiment'=scope.experiment
    )
    SELECT totals.*, additions.ask_usd FROM totals, additions
) spend"""

_Name = Annotated[str, Field(pattern=SAFE_NAME.pattern)]
_PASS_STALE = timedelta(seconds=30)
PLACEMENT_WAITS_SQL = f"""SELECT value::jsonb AS snapshot FROM launcher_settings
    WHERE name='{_WAITS_SETTING}'
    AND (value::jsonb ->> 'observed_at')::timestamptz >= coalesce(%s, statement_timestamp())
        - interval '{_PASS_STALE.total_seconds()} seconds'"""


class _PlacementPass(Record):
    observed_at: datetime
    waits: dict[str, PlacementWait]


class ProvisionerStatus(Record):
    last_pass_at: datetime | None
    warning: str | None


class _Spending(ControlSpend):
    ask_usd: Decimal = Field(exclude=True)

    def limit(self) -> ExperimentLimit | None:
        return None if self.max_usd is None else ExperimentLimit.model_validate(self.model_dump())


class SpendingRefused(EtudeError):
    def __init__(self, limit: ExperimentLimit, ask: Decimal) -> None:
        super().__init__(
            "experiment_limit_exceeded",
            409,
            detail=limit.explain_refusal(ask),
        )
        self.limit = limit
        self.ask = ask


@dataclass(frozen=True)
class _Order:
    """The target and run records of a checked quote or launch."""

    target: Target
    records: tuple[RunRecord, ...]
    requests: tuple[LaunchRequest, ...]
    demand: OnDemand | None
    account: Provider | None


def order_archive(order: LaunchOrder) -> bytes | Content | None:
    """The launch's source archive, checked against its runs' one repository and revision."""
    sources = {(run.job.repo, run.job.revision) for run in order.runs if run.job.repo is not None}
    digest, size = order.source_archive_sha256, order.source_archive_size_bytes
    if not sources and order.source_archive is None and digest is None:
        return None
    if len(sources) != 1 or (order.source_archive is None and digest is None):
        raise ValueError("one source archive must match the launch's repository and revision")
    ((_, revision),) = sources
    if revision is None:
        raise ValueError("archived source must name its revision")
    validate_commit(revision)
    if any(run.source is not None and run.source.commit != run.job.revision for run in order.runs):
        raise ValueError("source metadata must match the job revision")
    if digest is not None and size is not None:
        return Content(sha256=digest, size_bytes=size)
    if order.source_archive is None:
        raise ValueError("a staged source needs both its digest and size")
    try:
        return b64decode(order.source_archive, validate=True)
    except Base64Error:
        raise ValueError("source_archive must be base64") from None


def _pool_row(pool: Pool) -> tuple[object, ...]:
    return (
        pool.name,
        pool.off,
        pool.startup_seconds,
        pool.delivery_seconds,
        pool.log_seconds,
        _json(pool.capacity),
        pool.storage,
    )


def _json(record: BaseModel | None) -> Jsonb | None:
    return None if record is None else Jsonb(record.model_dump(mode="json"))


def _writers(attempt: RunAttempt, writers: tuple[RunWriter, ...]) -> Jsonb:
    return Jsonb([writer.model_dump(mode="json") for writer in attempt.merge_writers(writers)])


def _missing_managed_run(address: str) -> EtudeError:
    return EtudeError(
        "run_not_found",
        404,
        detail=f"no run named {address!r}; for a run started with etude train, "
        "use etude checkpoints or etude report FILE",
    )


def store_declaration(
    db: Connection[TupleRow], declaration: ExperimentDeclaration, owner: str, digest: str
) -> bool:
    """Keep the latest declaration of an experiment's report; False when a later one is kept."""
    record = declaration.model_dump(mode="json")
    return bool(
        db.execute(
            """INSERT INTO experiments(experiment,declared_at,owner,sha256,report,origin,tournaments)
               VALUES (%s,%s,%s,%s,%s,%s,%s)
               ON CONFLICT(experiment) DO UPDATE SET declared_at=excluded.declared_at,
               owner=excluded.owner,sha256=excluded.sha256,report=excluded.report,origin=excluded.origin,
               tournaments=excluded.tournaments
               WHERE experiments.declared_at<excluded.declared_at""",
            (
                declaration.experiment,
                declaration.declared_at,
                owner,
                digest,
                Jsonb(record["report"]) if declaration.report is not None else None,
                declaration.origin,
                Jsonb(record["tournaments"]),
            ),
        ).rowcount
    )


def begin_attempt(db: Connection, uid: str, number: int, attempt: str) -> bool:
    """Register newer evidence under the caller's run lock and fence stale projections."""
    db.execute(
        "INSERT INTO attempts(run_uid,number,attempt_id) VALUES (%s,%s,%s)",
        (uid, number, attempt),
    )
    # Fence in-flight projections. A root checkpoint descriptor can share the outcome basename.
    pending = db.execute(
        """WITH cleared AS (
               DELETE FROM run_files WHERE run_uid=%s
               AND (key='outcome.json' OR right(key,13)='/outcome.json')
               AND key<>'checkpoints/outcome.json'
           )
           UPDATE runs SET latest_attempt_number=%s,last_push_at=now(),
               last_progress_at=NULL,attempt_state=NULL,machine=NULL,attempt_progress=NULL,
               accepted_rev=accepted_rev+(accepted_rev>0)::int,
               projection_rev=projection_rev+(projection_rev>published_rev)::int,
               file_state=NULL WHERE uid=%s
           RETURNING projection_rev>published_rev""",
        (uid, number, uid),
    ).fetchone()
    assert pending is not None
    return bool(pending[0])


def attempt_summary(number: int, status: AttemptStatus) -> str:
    context = status.context
    label = (
        f"Attempt {number} of {context.max_attempts}"
        if context.max_attempts is not None
        else f"Attempt {number}"
    )
    return " · ".join(
        part for part in (label, context.machine, context.hardware, status.cause) if part
    )


class PostgresLauncherStore(LauncherStore):
    """Schedule against a caller-owned connection, normally in autocommit mode."""

    def __init__(
        self,
        db: Connection[TupleRow],
        *,
        owner: str | None = None,
        own_runs_only: bool = False,
        clock: Callable[[], datetime] = lambda: datetime.now(UTC),
    ) -> None:
        self._db = db
        self._owner = owner
        self._own_runs_only = own_runs_only
        self._clock = clock
        self._locks: dict[str, tuple[str, Callable[[], datetime]]] = {}

    @property
    def db(self) -> Connection[TupleRow]:
        return self._db

    def _query(self, statement: str, *args: object) -> Cursor[DictRow]:
        return self._db.cursor(row_factory=dict_row).execute(statement, args)

    def _records[T: BaseModel](
        self, model: type[T], statement: str, *args: object
    ) -> tuple[T, ...]:
        return tuple(model.model_validate(row) for row in self._query(statement, *args))

    def _record[T: BaseModel](self, model: type[T], statement: str, *args: object) -> T | None:
        row = self._query(statement, *args).fetchone()
        return None if row is None else model.model_validate(row)

    def _require[T](self, record: T | None, label: str, name: str) -> T:
        if record is None:
            raise LauncherError(f"no {label} named {name!r}")
        return record

    def _body[T: BaseModel](self, model: type[T], statement: str, *args: object) -> T | None:
        row = self._db.execute(statement, args).fetchone()
        return None if row is None else model.model_validate(row[0])

    def check_schema(self) -> None:
        check(self._db)

    @contextmanager
    def reading(self) -> Iterator[None]:
        if self._db.info.transaction_status != TransactionStatus.IDLE:
            yield
            return
        with self._db.transaction():
            self._db.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            yield

    @contextmanager
    def lock(self, supply: str, clock: Callable[[], datetime]) -> Iterator[bool]:
        """Keep placement authority through provider I/O without a database transaction."""
        now, owner = clock(), uuid4().hex
        acquired = (
            self._db.execute(
                """INSERT INTO locks(supply, owner, expires_at) VALUES (%s,%s,%s)
               ON CONFLICT(supply) DO UPDATE SET owner=excluded.owner, expires_at=excluded.expires_at
               WHERE locks.expires_at <= %s""",
                (supply, owner, now + _LEASE, now),
            ).rowcount
            == 1
        )
        if not acquired:
            yield False
            return
        self._locks[supply] = owner, clock
        try:
            yield True
        finally:
            del self._locks[supply]
            self._db.execute("DELETE FROM locks WHERE supply=%s AND owner=%s", (supply, owner))

    def check_lock(self, supply: str) -> datetime:
        held = self._locks.get(supply)
        if held is None:
            raise Stale(f"{supply!r} has no placement lock")
        owner, clock = held
        now = clock()
        changed = self._db.execute(
            """UPDATE locks SET expires_at=%s WHERE supply=%s AND owner=%s AND expires_at>%s""",
            (now + _LEASE, supply, owner, now),
        ).rowcount
        if changed != 1:
            raise Stale(f"{supply!r} placement lock expired")
        return now

    def _change(
        self,
        table: Literal["launcher_runs", "sessions", "launcher_attempts"],
        id: str,
        version: int,
        **facts: object,
    ) -> None:
        assignments = sql.SQL(", ").join(
            [sql.SQL("{} = %s").format(sql.Identifier(name)) for name in facts]
            + [sql.SQL("version = version + 1")]
        )
        statement = sql.SQL("UPDATE {} SET {} WHERE id = %s AND version = %s").format(
            sql.Identifier(table), assignments
        )
        if self._db.execute(statement, (*facts.values(), id, version)).rowcount != 1:
            raise Stale(f"{table} {id!r} changed")

    def set_provider(self, provider: Provider) -> None:
        with self._db.transaction():
            self._db.execute(
                "SELECT pg_advisory_xact_lock(hashtext('etude:provider:' || %s))", (provider.name,)
            )
            if (
                self._record(Storage, "SELECT * FROM storages WHERE name=%s", provider.storage)
                is None
            ):
                raise EtudeError("storage_not_found", 404)
            previous = self._record(
                Provider, "SELECT * FROM providers WHERE name=%s FOR UPDATE", provider.name
            )
            if previous == provider:
                return
            if (
                previous is not None
                and previous.kind != provider.kind
                and self._db.execute(
                    "SELECT FROM ondemands WHERE provider=%s LIMIT 1", (provider.name,)
                ).fetchone()
                is not None
            ):
                raise EtudeError("provider_in_use", 409)
            self._db.execute(
                """INSERT INTO providers(name,kind,registry,storage,usd_per_unit)
               VALUES (%s,%s,%s,%s,%s)
               ON CONFLICT(name) DO UPDATE SET kind=excluded.kind, registry=excluded.registry,
                   storage=excluded.storage, usd_per_unit=excluded.usd_per_unit, updated_at=now()""",
                (
                    provider.name,
                    provider.kind,
                    provider.registry,
                    provider.storage,
                    provider.usd_per_unit,
                ),
            )

    def find_provider(self, name: str) -> Provider | None:
        return self._record(Provider, "SELECT * FROM providers WHERE name=%s", name)

    def providers(self) -> tuple[Provider, ...]:
        return self._records(Provider, "SELECT * FROM providers ORDER BY created_at,name")

    def add_storage(self, storage: Storage) -> None:
        with self._db.transaction():
            self._db.execute(
                """INSERT INTO storages(name,bucket,prefix,provider,region)
                   VALUES (%s,%s,%s,%s,%s) ON CONFLICT(name) DO NOTHING""",
                (storage.name, storage.bucket, storage.prefix, storage.provider, storage.region),
            )
            if self.storage(storage.name) != storage:
                raise LauncherError(f"storage {storage.name!r} already exists with other settings")

    def storage(self, name: str) -> Storage:
        return self._require(
            self._record(Storage, "SELECT * FROM storages WHERE name=%s", name), "storage", name
        )

    def set_storage(self, storage: Storage) -> None:
        with self._db.transaction():
            self._db.execute(
                "SELECT pg_advisory_xact_lock(hashtext('etude:storage:' || %s))", (storage.name,)
            )
            previous = self._record(
                Storage, "SELECT * FROM storages WHERE name=%s FOR UPDATE", storage.name
            )
            if previous is None:
                self.add_storage(storage)
            elif previous != storage:
                if (
                    self._db.execute(
                        "SELECT FROM sessions WHERE storage=%s LIMIT 1",
                        (storage.name,),
                    ).fetchone()
                    is not None
                ):
                    raise EtudeError("storage_in_use", 409)
                self._db.execute(
                    """UPDATE storages SET bucket=%s,prefix=%s,provider=%s,region=%s,
                       updated_at=now() WHERE name=%s""",
                    (
                        storage.bucket,
                        storage.prefix,
                        storage.provider,
                        storage.region,
                        storage.name,
                    ),
                )
                self._db.execute("DELETE FROM source_uploads WHERE storage=%s", (storage.name,))

    def storages(self) -> tuple[Storage, ...]:
        return self._records(Storage, "SELECT * FROM storages ORDER BY created_at,name")

    def input_storage(self, given: Input) -> str | None:
        """Find a configured bucket that contains an explicitly located producer file."""
        if given.run is None or given.uri is None:
            return None
        provider, _, address = given.uri.partition("://")
        if provider not in ("s3", "r2"):
            return None
        bucket, _, _ = address.partition("/")
        for storage in self._records(
            Storage,
            "SELECT * FROM storages WHERE provider=%s AND bucket=%s ORDER BY length(prefix) DESC,name",
            provider,
            bucket,
        ):
            if storage.input_key(given) is not None:
                return storage.name
        return None

    def _supply_namespace(self, name: str) -> None:
        self._db.execute("SELECT pg_advisory_xact_lock(hashtext('etude:supply:' || %s))", (name,))

    def add_pool(self, pool: Pool, *, if_absent: bool = False) -> None:
        with self._db.transaction():
            self._supply_namespace(pool.name)
            if (
                self._db.execute("SELECT FROM ondemands WHERE name=%s", (pool.name,)).fetchone()
                is not None
            ):
                raise LauncherError(f"{pool.name!r} already names an on-demand")
            self._require_storage(pool.storage)
            self._db.execute(
                """INSERT INTO pools(name,off,startup_seconds,delivery_seconds,log_seconds,capacity,
                       storage)
                   VALUES (%s,%s,%s,%s,%s,%s,%s) ON CONFLICT(name) DO NOTHING""",
                _pool_row(pool),
            )
            if not if_absent and self.pool(pool.name) != pool:
                raise LauncherError(f"pool {pool.name!r} already exists with other settings")

    def pool(self, name: str) -> Pool:
        return self._require(
            self._record(Pool, "SELECT * FROM pools WHERE name=%s", name), "pool", name
        )

    def pools(self) -> tuple[Pool, ...]:
        return self._records(Pool, "SELECT * FROM pools ORDER BY created_at,name")

    def add_ondemand(self, ondemand: OnDemand) -> None:
        with self._db.transaction():
            self._supply_namespace(ondemand.name)
            if (
                self._db.execute("SELECT FROM pools WHERE name=%s", (ondemand.name,)).fetchone()
                is not None
            ):
                raise LauncherError(f"{ondemand.name!r} already names a pool")
            self._db.execute(
                """INSERT INTO ondemands(name,body) VALUES (%s,%s)
                   ON CONFLICT(name) DO NOTHING""",
                (ondemand.name, _json(ondemand)),
            )
            if self.ondemand(ondemand.name) != ondemand:
                raise LauncherError(
                    f"on-demand {ondemand.name!r} already exists with other settings"
                )

    def change_ondemand(self, ondemand: OnDemand) -> None:
        if not self._db.execute(
            """UPDATE ondemands SET body=%s, offer=NULL, offer_observed_at=NULL, wait=NULL,
               updated_at=now() WHERE name=%s""",
            (_json(ondemand), ondemand.name),
        ).rowcount:
            raise LauncherError(f"no on-demand named {ondemand.name!r}")

    def set_ondemand(self, ondemand: OnDemand) -> OnDemand:
        with self._db.transaction():
            self._supply_namespace(ondemand.name)
            account = self._record(
                Provider,
                "SELECT * FROM providers WHERE name=%s FOR SHARE",
                ondemand.template.provider,
            )
            if account is None:
                raise EtudeError("provider_not_found", 404)
            if refusal := ondemand.template.refusal(account.kind):
                raise LauncherError(refusal)
            previous = self._body(
                OnDemand, "SELECT body FROM ondemands WHERE name=%s FOR UPDATE", ondemand.name
            )
            storage_name = ondemand.storage or account.storage
            if self._record(Storage, "SELECT * FROM storages WHERE name=%s", storage_name) is None:
                raise EtudeError("storage_not_found", 404)
            ondemand = ondemand.model_copy(update={"storage": storage_name})
            if previous is None:
                self.add_ondemand(ondemand)
            elif previous != ondemand:
                if (previous.template.provider, previous.storage) != (account.name, storage_name):
                    if (
                        self._db.execute(
                            f"""SELECT FROM machines m WHERE m.ondemand=%s
                            AND m.name IN ({_OPEN_SESSION_MACHINES}) LIMIT 1""",
                            (ondemand.name,),
                        ).fetchone()
                        is not None
                    ):
                        raise EtudeError("ondemand_in_use", 409)
                self.change_ondemand(ondemand)
            return ondemand

    def ondemand(self, name: str) -> OnDemand:
        return self._require(
            self._body(OnDemand, "SELECT body FROM ondemands WHERE name=%s", name),
            "on-demand",
            name,
        )

    def rental_supply(self, name: str) -> RentalSupply:
        row = self._db.execute(
            """SELECT o.body,p.kind FROM ondemands o JOIN providers p ON p.name=o.provider
               WHERE o.name=%s""",
            (name,),
        ).fetchone()
        if row is None:
            raise LauncherError(f"no on-demand named {name!r}")
        return RentalSupply(ondemand=OnDemand.model_validate(row[0]), provider_kind=row[1])

    def ondemands(self) -> tuple[OnDemand, ...]:
        return tuple(
            OnDemand.model_validate(body)
            for (body,) in self._db.execute("SELECT body FROM ondemands ORDER BY created_at,name")
        )

    def supply(self, name: str) -> Supply:
        demand = self._body(OnDemand, "SELECT body FROM ondemands WHERE name=%s", name)
        return self.pool(name) if demand is None else demand

    def set_pool_startup(self, name: str, seconds: float | None) -> None:
        pool = self.pool(name)
        checked = Pool.model_validate({**pool.model_dump(), "startup_seconds": seconds})
        self._db.execute(
            "UPDATE pools SET startup_seconds=%s WHERE name=%s", (checked.startup_seconds, name)
        )

    def set_pool(self, pool: Pool) -> Pool:
        """Create a pool or change its settings; its machines and their sessions stay."""
        with self._db.transaction():
            self._supply_namespace(pool.name)
            named = self._db.execute("SELECT FROM ondemands WHERE name=%s", (pool.name,))
            if named.fetchone() is not None:
                raise EtudeError("ondemand_name_in_use", 409)
            self._require_storage(pool.storage)
            previous = self._db.execute(
                "SELECT storage FROM pools WHERE name=%s FOR UPDATE", (pool.name,)
            ).fetchone()
            if (
                previous is not None
                and previous[0] != pool.storage
                and self._db.execute(
                    f"""SELECT FROM machines m WHERE m.pool=%s
                        AND m.name IN ({_OPEN_SESSION_MACHINES}) LIMIT 1""",
                    (pool.name,),
                ).fetchone()
                is not None
            ):
                # An open session speaks the journal it started with.
                raise EtudeError("pool_in_use", 409, detail="its machines hold open sessions")
            self._db.execute(
                """INSERT INTO pools(name,off,startup_seconds,delivery_seconds,log_seconds,capacity,
                       storage)
                   VALUES (%s,%s,%s,%s,%s,%s,%s) ON CONFLICT(name) DO UPDATE SET
                   off=excluded.off,startup_seconds=excluded.startup_seconds,
                   delivery_seconds=excluded.delivery_seconds,log_seconds=excluded.log_seconds,
                   capacity=excluded.capacity,storage=excluded.storage""",
                _pool_row(pool),
            )
        return pool

    def _require_storage(self, name: str | None) -> None:
        if name is not None and (
            self._db.execute("SELECT FROM storages WHERE name=%s", (name,)).fetchone() is None
        ):
            raise EtudeError("storage_not_found", 404)

    def turn_machine(self, name: str, *, off: bool) -> None:
        """Keep new work off a joined machine, or let it take work again."""
        if self._db.execute(
            "UPDATE machines SET off=%s WHERE name=%s AND kind='joined'", (off, name)
        ).rowcount:
            return
        if self._db.execute("SELECT FROM machines WHERE name=%s", (name,)).fetchone() is None:
            raise EtudeError("machine_not_found", 404)
        raise EtudeError("machine_not_joined", 409)

    def turn_pool(self, name: str, *, off: bool) -> None:
        if not self._db.execute("UPDATE pools SET off=%s WHERE name=%s", (off, name)).rowcount:
            raise LauncherError(f"no pool named {name!r}")

    def default_target(self) -> Target:
        values: dict[str, str] = dict(
            self._db.execute(
                "SELECT name,value FROM launcher_settings WHERE name IN ('default_pool','default_rent')"
            )
        )
        return Target(
            pool=values.get("default_pool") or None, rent=values.get("default_rent") or None
        )

    def set_default_target(self, target: Target, *, if_unset: bool = False) -> None:
        with self._db.transaction():
            # Bootstrap's read and both default rows form one choice, even when
            # another operator writes a default concurrently.
            self._db.execute("SELECT pg_advisory_xact_lock(hashtext('etude:default-target'))")
            if if_unset and self.default_target() != Target():
                return
            if target.pool is not None:
                self.pool(target.pool)
            if target.rent is not None:
                self.ondemand(target.rent)
            self._db.execute(
                """INSERT INTO launcher_settings(name,value) VALUES ('default_pool',%s),('default_rent',%s)
                   ON CONFLICT(name) DO UPDATE SET value=excluded.value""",
                (target.pool or "", target.rent or ""),
            )

    def add_machine(self, machine: Machine) -> None:
        with self._db.transaction():
            self._db.execute(
                """INSERT INTO machines(name,kind,pool,ondemand,cost_usd,expires_at,provider,
                   address,storage,image) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
                   ON CONFLICT(name) DO NOTHING""",
                (
                    machine.name,
                    machine.kind,
                    machine.pool,
                    machine.ondemand,
                    machine.cost_usd,
                    machine.expires_at,
                    machine.provider,
                    machine.address,
                    machine.storage,
                    _json(machine.image),
                ),
            )
            if self.machine(machine.name) != machine:
                raise LauncherError(f"machine {machine.name!r} already exists with other settings")

    def machine(self, name: str) -> Machine:
        return self._require(
            self._record(Machine, f"{_MACHINES} WHERE m.name=%s", name),
            "machine",
            name,
        )

    def machines(
        self, supply: str | None = None, *, held_only: bool = False
    ) -> tuple[Machine, ...]:
        # A joined machine belongs to the scheduler only once a join token put it in a pool.
        where = ["(m.kind <> 'joined' OR m.pool IS NOT NULL)"]
        args: tuple[str, ...] = ()
        if supply is not None:
            where.append("(m.pool=%s OR m.ondemand=%s)")
            args = (supply, supply)
        if held_only:
            where.append(f"(m.pool IS NOT NULL OR m.name IN ({_OPEN_SESSION_MACHINES}))")
        selection = " AND ".join(where)
        return self._records(
            Machine, f"{_MACHINES} WHERE {selection} ORDER BY m.joined_at,m.name", *args
        )

    def set_limit(self, limit: ExperimentCeiling) -> None:
        with self._db.transaction():
            self._lock_experiment(limit.experiment)
            self._db.execute(
                """INSERT INTO limits(experiment,max_usd,set_at) VALUES (%s,%s,%s)
                   ON CONFLICT(experiment) DO UPDATE SET max_usd=excluded.max_usd,
                   set_at=excluded.set_at""",
                (limit.experiment, limit.max_usd, limit.set_at),
            )

    def unset_limit(self, experiment: str) -> None:
        with self._db.transaction():
            self._lock_experiment(experiment)
            if not self._db.execute(
                "DELETE FROM limits WHERE experiment=%s", (experiment,)
            ).rowcount:
                raise EtudeError(
                    "limit_not_found",
                    404,
                    detail=f"experiment {experiment!r} has no spending limit",
                )

    def limit(self, experiment: str) -> ExperimentCeiling | None:
        return self._record(
            ExperimentCeiling,
            "SELECT experiment,max_usd,set_at FROM limits WHERE experiment=%s",
            experiment,
        )

    def _lock_experiment(self, experiment: str) -> None:
        self._db.execute(
            "SELECT pg_advisory_xact_lock(hashtext('etude:limit:' || %s))", (experiment,)
        )

    def experiment_spending(self, experiment: str | None = None) -> tuple[ControlSpend, ...]:
        return self._spending(experiment)

    def measured_limits(self, at: datetime, experiment: str | None = None) -> Limits:
        """Spending ceilings with their commitments, one experiment's or all of them."""
        return Limits(
            observed_at=at,
            limits=tuple(
                limit
                for spend in self._spending(experiment, limited=True)
                if (limit := spend.limit()) is not None
            ),
        )

    def _spending(
        self,
        experiment: str | None,
        *,
        limited: bool = False,
        requests: Sequence[LaunchRequest] = (),
    ) -> tuple[_Spending, ...]:
        args: tuple[str, ...] = ()
        if experiment is not None:
            labels = "VALUES (%s::text)"
            args = (experiment,)
        elif limited:
            labels = "SELECT experiment FROM limits"
        else:
            labels = """SELECT experiment FROM limits
                UNION SELECT experiment FROM billing_hours
                UNION SELECT e.experiment FROM runs e
                      JOIN launcher_runs r ON r.run_uid=e.uid WHERE r.rent IS NOT NULL"""
        where = "WHERE l.experiment IS NOT NULL" if limited else ""
        return self._records(
            _Spending,
            f"""SELECT scope.experiment,l.max_usd,l.set_at,spend.*
                FROM ({labels}) scope(experiment) LEFT JOIN limits l USING (experiment)
                {_SPEND} {where} ORDER BY scope.experiment""",
            *args,
            *RETRY_CAUSES,
            Jsonb([request.model_dump(mode="json") for request in requests]),
        )

    def _check_spending(self, experiment: str, requests: Sequence[LaunchRequest]) -> Decimal:
        if not any(req.ask_usd for req in requests):
            return Decimal(0)
        (measured,) = self._spending(experiment, requests=requests)
        ask = measured.ask_usd
        if (limit := measured.limit()) is not None and not limit.allows(limit.committed_usd, ask):
            raise SpendingRefused(limit, ask)
        return ask

    def _prepare_order(self, order: QuoteRequest, at: datetime) -> _Order:
        """Check the runs against their target; resumed runs read their prior record."""
        scheduler = Scheduler(self, {}, clock=lambda: at)
        target = scheduler.target(order.pool, order.rent)
        pool = None if target.pool is None else self.pool(target.pool)
        if pool is not None and pool.off:
            raise LauncherError(f"pool {target.pool!r} is turned off")
        demand = account = None
        if target.rent is not None:
            demand = self.ondemand(target.rent)
            account = self.find_provider(demand.template.provider)
            if account is None:
                raise RuntimeError("on-demand has no provider")
            longest = longest_grant(self.storage(demand.storage or account.storage))
            startup = demand.startup_reserve(RentalTerms.for_provider(account.kind).startup_seconds)
        supplies = tuple(supply for supply in (pool, demand) if supply is not None)
        for run in order.runs:
            fits = [
                resolve_allocation(
                    run.job.resources, effective_capacity(supply.capacity), supply_name=supply.name
                )
                for supply in supplies
            ]
            if fits and all(isinstance(fit, PlacementWait) for fit in fits):
                raise EtudeError(
                    "capacity_exceeded",
                    409,
                    detail="; ".join(fit.message for fit in fits if isinstance(fit, PlacementWait)),
                )
            if run.seed is not None and not -(2**63) <= run.seed < 2**63:
                raise ValueError("seed is outside the supported range")
            if run.job.max_attempts >= 2**63:
                raise ValueError("max_attempts is outside the supported range")
            if run.resume and run.id is None:
                raise ValueError("resume needs the existing run id")
            if target.pool is not None:
                run.job.require_hours()
            if demand is not None:
                validate_rental_job(run.job, demand, longest, startup)
        records = []
        requests = []
        for run in address_runs(order.runs):
            prior = scheduler.resumed(run) if run.resume else None
            requests.append(LaunchRequest.for_run(run, target, prior))
            if prior is None:
                records.append(submitted_run(run, target, at))
                continue
            if run.job.until is None:
                job = run.job.model_copy(update={"until": prior.launch.spec.until})
                run = run.model_copy(update={"job": job})
            records.append(resubmitted_run(prior, run, target))
        return _Order(
            target=target,
            records=tuple(records),
            requests=tuple(requests),
            demand=demand,
            account=account,
        )

    def quote_request(self, order: QuoteRequest, at: datetime) -> ControlQuote:
        prepared = self._prepare_order(order, at)
        ask = self._check_spending(order.experiment, prepared.requests)
        offer = terms = offer_at = None
        if (demand := prepared.demand) is not None and (account := prepared.account) is not None:
            row = self._db.execute(
                f"""SELECT offer,offer_observed_at,
                           waits.snapshot -> 'waits' -> ondemands.name ->> 'message'
                    FROM ondemands LEFT JOIN ({PLACEMENT_WAITS_SQL}) waits ON true
                    WHERE ondemands.name=%s""",
                (at, demand.name),
            ).fetchone()
            if row is None:
                raise RuntimeError("on-demand disappeared while quoting")
            cached, offer_at, wait = row
            if cached is None:
                reason = wait or f"no cached offer for on-demand {demand.name!r} yet"
                raise EtudeError("ondemand_offer_unavailable", 409, detail=reason)
            offer = Offer.model_validate(cached).priced(account)
            terms = RentalTerms.for_provider(account.kind)
        try:
            quote = Scheduler(self, {}, clock=lambda: at).preview(
                prepared.records,
                limit_usd=(
                    sum((request.ask_usd for request in prepared.requests), Decimal(0))
                    if prepared.target.rent is not None
                    else None
                ),
                offer=offer,
                terms=terms,
            )
        except LauncherError as error:
            raise EtudeError("quote_unavailable", 409, detail=str(error)) from error
        return ControlQuote(
            machines=quote.machines,
            limit_usd=quote.limit_usd,
            waiting_usd=quote.waiting_usd,
            experiment=order.experiment,
            ask_usd=ask,
            observed_at=at,
            offer_observed_at=offer_at,
        )

    def source_receipts(
        self, content: Content, pool: str | None, rent: str | None, *, storage: str | None = None
    ) -> dict[Storage, bool]:
        """Snapshot the destinations and whether each has a verified receipt of this size."""
        if storage is None:
            target = Scheduler(self, {}, clock=self._clock).target(pool, rent)
            destinations = self._target_storages(target)
        else:
            named = self._record(Storage, "SELECT * FROM storages WHERE name=%s", storage)
            if named is None:
                raise EtudeError("storage_not_found", 404)
            destinations = (named,)
        return {
            dest: self.has_source_upload(content.sha256, dest, size_bytes=content.size_bytes)
            for dest in destinations
        }

    def _target_storages(self, target: Target, *, lock: bool = False) -> tuple[Storage, ...]:
        # Lock configuration only for admission, after the object checks have finished.
        pool = rent = None
        if target.pool is not None:
            query = "SELECT * FROM pools WHERE name=%s" + (" FOR SHARE" if lock else "")
            owned = self._require(self._record(Pool, query, target.pool), "pool", target.pool)
            if owned.off:
                raise LauncherError(f"pool {owned.name!r} is turned off")
            pool = owned.storage
        if target.rent is not None:
            query = """SELECT COALESCE(o.body->>'storage',p.storage)
                FROM ondemands o JOIN providers p ON p.name=o.provider WHERE o.name=%s"""
            row = self._db.execute(query + (" FOR SHARE OF o,p" if lock else ""), (target.rent,))
            found = row.fetchone()
            if found is None:
                raise LauncherError(f"no on-demand named {target.rent!r}")
            rent = found[0]
        names = tuple(dict.fromkeys(name for name in (pool, rent) if name is not None))
        if not names:
            return ()
        query = "SELECT * FROM storages WHERE name=ANY(%s) ORDER BY name"
        storages = self._records(Storage, query + (" FOR SHARE" if lock else ""), list(names))
        by_name = {storage.name: storage for storage in storages}
        return tuple(by_name[name] for name in names)

    def submit_request(
        self, order: LaunchOrder, *, verified: Sequence[Storage] = ()
    ) -> LaunchAdmission | SpendingRefused:
        """Admit work in one transaction, without asking a provider or bucket."""
        archive = order_archive(order)
        with self._db.transaction():
            prepared = self._prepare_order(order, self._clock())
            target = prepared.target
            self._lock_experiment(order.experiment)
            now = self._clock()
            launch = Launch(
                id=uuid4().hex,
                created_at=now,
                target=target,
                requests=prepared.requests,
                state="admitted",
            )
            self._check_addresses(launch.requests)
            if order.require_ceiling:
                require_spending_limit(order.experiment, self.limit(order.experiment))
            try:
                self._check_spending(order.experiment, launch.requests)
            except SpendingRefused as error:
                # Commit the failed admission, so logs can explain a run that never started.
                self._save_launch(launch.model_copy(update={"state": "failed"}))
                self.retain_diagnostic(
                    Diagnostic(
                        id=uuid4().hex,
                        observed_at=now,
                        operation="admission",
                        message=bounded(str(error)),
                        launch=launch.id,
                    )
                )
                return error
            if isinstance(archive, Content):
                self._confirm_source_uploads(archive, target, verified)
                content = archive
            elif archive is not None:
                content = self._stage_source_archive(archive)
            else:
                content = None
            for run, request in zip(prepared.records, launch.requests, strict=True):
                source = content if run.launch.spec.repo is not None else None
                if request.resume_version is None:
                    self._insert_run(run, source)
                else:
                    self._resume_run(run, source)
            if order.declaration is not None:
                self.retain_experiment(order.declaration)
            self._save_launch(launch)
        admitted = []
        for run in prepared.records:
            assert run.uid is not None
            admitted.append(
                ControlRun(
                    uid=run.uid,
                    address=run.id,
                    experiment=run.experiment,
                    pool=target.pool,
                    rent=target.rent,
                    state="queued",
                )
            )
        return LaunchAdmission(id=launch.id, runs=tuple(admitted))

    def _check_addresses(self, requests: Sequence[LaunchRequest]) -> None:
        for request in sorted(requests, key=lambda request: request.run):
            self._db.execute(
                "SELECT pg_advisory_xact_lock(hashtext('etude:run:' || %s))", (request.run,)
            )
            if request.resume_version is not None and not self._own_runs_only:
                continue
            row = self._db.execute(
                "SELECT e.owner FROM launcher_runs r JOIN runs e ON e.uid=r.run_uid WHERE r.id=%s",
                (request.run,),
            ).fetchone()
            if row is None:
                if request.resume_version is not None:
                    raise _missing_managed_run(request.run)
            elif request.resume_version is None:
                raise LauncherError(f"run {request.run!r} already admitted")
            else:
                self._require_run_owner(row[0])

    def _save_launch(self, launch: Launch) -> None:
        self._db.execute(
            "INSERT INTO launches(id,body) VALUES (%s,%s)",
            (launch.id, _json(launch)),
        )
        with self._db.cursor() as cursor:
            cursor.executemany(
                "INSERT INTO launch_runs(launch,run) VALUES (%s,%s)",
                [(launch.id, request.run) for request in launch.requests],
            )

    def run_uid(self, address: str) -> str:
        row = self._db.execute(
            "SELECT run_uid FROM launcher_runs WHERE id=%s", (address,)
        ).fetchone()
        if row is None:
            raise _missing_managed_run(address)
        return str(row[0])

    def request_cancel(self, uid: str, at: datetime) -> None:
        row = self._db.execute(
            "SELECT r.id,e.owner FROM runs e LEFT JOIN launcher_runs r ON r.run_uid=e.uid WHERE e.uid=%s",
            (uid,),
        ).fetchone()
        if row is None:
            raise EtudeError("run_not_found", 404)
        self._require_run_owner(row[1])
        if row[0] is None:
            raise EtudeError("run_not_managed", 409)
        self._db.execute(
            f"""UPDATE launcher_runs r SET cancel_requested_at=%s,version=version+1
                WHERE r.id=%s AND r.cancel_requested_at IS NULL AND {_UNFINISHED}""",
            (at, row[0], *RETRY_CAUSES),
        )

    def _require_run_owner(self, owner: str) -> None:
        if self._own_runs_only and self._owner != owner:
            raise EtudeError("run_owner_mismatch", 403, detail="use a key for this run's owner")

    def control_status(self, at: datetime) -> ControlStatus:
        runs = self._records(
            ControlRun,
            f"""SELECT e.uid,r.id AS address,e.experiment,r.pool,r.rent,r.cancel_requested_at,
                       a.id AS attempt,a.machine,
                       {_ACTIVE_STATE} AS state
                FROM launcher_runs r JOIN runs e ON e.uid=r.run_uid
                LEFT JOIN launcher_attempts a ON a.run=r.id AND a.outcome IS NULL
                LEFT JOIN sessions s ON s.id=a.session
                WHERE {_UNFINISHED} ORDER BY r.seq""",
            *RETRY_CAUSES,
        )
        rentals = self._records(
            ControlRental,
            """SELECT r.*,m.ondemand,s.id AS session,s.terminate_requested_at
               FROM sessions s JOIN rentals r ON r.machine=s.machine JOIN machines m ON m.name=r.machine
               WHERE s.ended_at IS NULL AND s.refused_at IS NULL ORDER BY s.seq""",
        )
        demands = tuple(
            ControlOnDemand.model_validate(
                {
                    **body,
                    "offer": offer,
                    "offer_observed_at": observed,
                    "wait": wait,
                }
            )
            for body, offer, observed, wait in self._db.execute(
                f"""SELECT ondemands.body,offer,offer_observed_at,
                           waits.snapshot -> 'waits' -> ondemands.name ->> 'message'
                    FROM ondemands LEFT JOIN ({PLACEMENT_WAITS_SQL}) waits ON true
                    ORDER BY created_at,ondemands.name""",
                (at,),
            )
        )
        asked = self.rental_requests(at)
        waiting = any(request.refusal is None for request in asked)
        provisioner = self.provisioner_status(at, work_waiting=bool(runs or rentals or waiting))
        reader = Scheduler(self, {}, clock=lambda: at)
        return ControlStatus(
            observed_at=at,
            provisioner_last_pass_at=provisioner.last_pass_at,
            warning=provisioner.warning,
            storages=self.storages(),
            providers=self.providers(),
            ondemands=demands,
            spending=self.experiment_spending(),
            runs=runs,
            rentals=rentals,
            diagnostics=self.diagnostics(recent=20),
            default_target=self.default_target(),
            pools=self.pools(),
            machines=reader.machine_statuses(),
            rental_requests=asked,
        )

    def machine_statuses(self, at: datetime, *, ended: bool) -> MachineStatuses:
        reader = Scheduler(self, {}, clock=lambda: at)
        return MachineStatuses(observed_at=at, machines=reader.machine_statuses(ended=ended))

    def observe(self, at: datetime, request: ObservationRequest) -> RunObservation:
        """Standings and watched consoles as retained; the provisioner advances them."""
        placement = self._placement_pass(at)
        reader = Scheduler(
            self, {}, clock=lambda: at, placement_waits=placement.waits if placement else None
        )
        observed = reader.observe_runs(request.experiment, request.positions)
        return observed.model_copy(
            update={"placement_observed_at": placement.observed_at if placement else None}
        )

    def standings(
        self,
        at: datetime,
        *,
        experiment: str | None = None,
        job: str | None = None,
        runs: Sequence[str] = (),
        done: bool = False,
        finishing: bool = False,
    ) -> RunStandings:
        """Named runs, or an experiment's; finished ones only when named or with `done`."""
        placement = self._placement_pass(at)
        reader = Scheduler(
            self, {}, clock=lambda: at, placement_waits=placement.waits if placement else None
        )
        if runs:
            named: list[Standing] = []
            for id in runs:
                record = self._record(RunRecord, f"{_RUNS} WHERE r.id=%s", id)
                if record is None:
                    raise _missing_managed_run(id)
                named.append(Standing(record=record, status=reader.read(record)))
            found = tuple(named)
        else:
            found = reader.standing(experiment, job=job, unfinished=not done)
        ending = self.finishing_sessions(runs, include_idle_rentals=True) if finishing else ()
        return RunStandings(
            observed_at=at, runs=found, finishing_machines=tuple(s.machine for s in ending)
        )

    def run_files(self, at: datetime, run: str) -> RunFiles:
        """Where the run's files are; the reader fetches them with its own bucket keys."""
        row = self._query(
            """SELECT r.id AS run, latest.session, latest.machine, latest.attempt,
                      latest.finished, to_jsonb(st) AS storage
               FROM launcher_runs r
               LEFT JOIN LATERAL (
                   SELECT s.id AS session, s.machine, s.storage, a.id AS attempt,
                          a.outcome IS NOT NULL AS finished
                   FROM launcher_attempts a JOIN sessions s ON s.id=a.session
                   WHERE a.run=r.id AND s.provider_id IS NOT NULL
                   ORDER BY a.number DESC LIMIT 1
               ) latest ON true
               LEFT JOIN storages st ON st.name=latest.storage
               WHERE r.id=%s""",
            run,
        ).fetchone()
        if row is None:
            raise _missing_managed_run(run)
        if row["attempt"] is None:
            raise EtudeError("run_not_started", 409, detail=f"run {run} has not reached a session")
        return RunFiles.model_validate({**row, "observed_at": at})

    def run_logs(
        self,
        at: datetime,
        *,
        run: str | None,
        machine: str | None,
        experiment: str | None,
        job: str | None,
    ) -> LogSnapshot:
        """Retained evidence only: Web reaches no machine or bucket to refresh it."""
        if run is not None:
            known = self._db.execute(
                "SELECT FROM launcher_runs WHERE id=%s UNION ALL "
                "SELECT FROM launch_runs WHERE run=%s LIMIT 1",
                (run, run),
            ).fetchone()
            if known is None:
                raise _missing_managed_run(run)
        if (
            machine is not None
            and self._record(Machine, f"{_MACHINES} WHERE m.name=%s", machine) is None
        ):
            raise EtudeError("machine_not_found", 404, detail=f"no machine named {machine!r}")
        return Scheduler(self, {}, clock=lambda: at).logs(
            run=run, machine=machine, experiment=experiment, job=job
        )

    def provisioner_status(self, at: datetime, *, work_waiting: bool | None) -> ProvisionerStatus:
        # An unscoped page probes the queue only when the heartbeat is stale.
        row = self._db.execute(
            f"""SELECT value::timestamptz, CASE
                   WHEN value::timestamptz >= %s THEN false
                   ELSE coalesce(%s::boolean,
                       EXISTS (SELECT FROM launcher_attempts WHERE outcome IS NULL)
                       OR EXISTS (SELECT FROM launcher_runs r WHERE {_QUEUED}))
                END AS stale_work
                FROM (VALUES (%s::text)) heartbeat(name) LEFT JOIN launcher_settings USING (name)""",
            (at - _PASS_STALE, work_waiting, *RETRY_CAUSES, _PASS_SETTING),
        ).fetchone()
        assert row is not None
        last_pass, stale_work = row
        return ProvisionerStatus(
            last_pass_at=last_pass,
            warning="work is waiting and no pass has completed in 30 seconds"
            if stale_work
            else None,
        )

    def launches(self, runs: Sequence[str]) -> tuple[Launch, ...]:
        return tuple(
            Launch.model_validate(body)
            for (body,) in self._db.execute(
                """SELECT l.body FROM launches l JOIN (
                       SELECT DISTINCT launch FROM launch_runs WHERE run=ANY(%s)
                   ) r ON l.id=r.launch ORDER BY (l.body ->> 'created_at')::timestamptz,l.id""",
                (list(runs),),
            )
        )

    def _insert_run(self, run: RunRecord, archive: Content | None) -> None:
        submission = run.launch
        if self._owner is None or run.uid is None or submission.created_at is None:
            raise LauncherError(f"run {run.id!r} needs an owner, UID and admission timestamp")
        self._db.execute(
            """INSERT INTO runs(uid,address,experiment,owner,attempt_state) VALUES (%s,%s,%s,%s,'queued')""",
            (run.uid, run.id, run.experiment, self._owner),
        )
        self._db.execute(
            """INSERT INTO launcher_runs(id,run_uid,job,spec,seed,pool,rent,created_at,autorun,
                   queued,params,source,smoke,source_archive_sha256,source_archive_size_bytes)
               VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,true,%s,%s,%s,%s,%s)""",
            (
                run.id,
                run.uid,
                run.job,
                _json(submission.spec),
                run.seed,
                submission.pool,
                submission.rent,
                submission.created_at,
                submission.autorun,
                Jsonb(submission.params),
                _json(submission.source),
                _json(submission.smoke),
                None if archive is None else archive.sha256,
                None if archive is None else archive.size_bytes,
            ),
        )

    def _resume_run(self, run: RunRecord, archive: Content | None) -> None:
        submission = run.launch
        previous = self.attempts(run=run.id)
        if len(previous) != submission.resume_after or any(a.outcome is None for a in previous):
            raise Stale(f"run {run.id!r} still has an allocated attempt")
        self._change(
            "launcher_runs",
            run.id,
            submission.version,
            job=run.job,
            spec=_json(submission.spec),
            source=_json(submission.source),
            pool=submission.pool,
            rent=submission.rent,
            cancel_requested_at=None,
            resume_after=submission.resume_after,
            params=Jsonb(submission.params),
            smoke=_json(submission.smoke),
            source_archive_sha256=None if archive is None else archive.sha256,
            source_archive_size_bytes=None if archive is None else archive.size_bytes,
        )

    def cancel(self, run: RunRecord, at: datetime) -> None:
        self._change("launcher_runs", run.id, run.launch.version, cancel_requested_at=at)

    def identify_run(self, id: str) -> str:
        row = self._db.execute("SELECT run_uid FROM launcher_runs WHERE id=%s", (id,)).fetchone()
        if row is None:
            raise LauncherError(f"no run named {id!r}")
        return str(row[0])

    def run(self, id: str) -> RunRecord:
        return self._require(self._record(RunRecord, f"{_RUNS} WHERE r.id=%s", id), "run", id)

    def runs(
        self,
        *,
        experiment: str | None = None,
        job: str | None = None,
        unfinished: bool = False,
    ) -> tuple[RunRecord, ...]:
        filters: list[str] = []
        args: list[object] = []
        if experiment is not None:
            filters.append("e.experiment=%s")
            args.append(experiment)
        if job is not None:
            filters.append("(r.job=%s OR r.spec ->> 'name'=%s)")
            args.extend((job, job))
        if unfinished:
            filters.append(_UNFINISHED)
            args.extend(RETRY_CAUSES)
        where = " WHERE " + " AND ".join(filters) if filters else ""
        return self._records(RunRecord, f"{_RUNS}{where} ORDER BY r.seq", *args)

    def waiting(self, supply: str) -> tuple[RunRecord, ...]:
        return self._records(
            RunRecord,
            f"{_RUNS} WHERE (r.pool=%s OR r.rent=%s) AND {_QUEUED} ORDER BY r.seq",
            supply,
            supply,
            *RETRY_CAUSES,
        )

    def plan(
        self,
        session: Session,
        attempts: Sequence[RunAttempt] = (),
        rented: Machine | None = None,
        rental: Rental | None = None,
    ) -> Session:
        """Make the session identity durable before a claim can reach a provider."""
        with self._db.transaction():
            self.check_lock(session.supply)
            storage: Storage | None = None
            if rented is None:
                pool = self._record(
                    Pool,
                    """SELECT p.* FROM pools p JOIN machines m ON m.pool=p.name
                       WHERE p.name=%s AND m.name=%s FOR SHARE OF p""",
                    session.supply,
                    session.machine,
                )
                if pool is None:
                    raise Stale(f"machine {session.machine!r} left pool {session.supply!r}")
                if pool.off:
                    raise Stale(f"pool {session.supply!r} is turned off")
                if pool.storage != session.storage:
                    raise Stale(f"pool {session.supply!r} changed storage before placement")
                supply: Supply = pool
                storage_name = pool.storage
            else:
                demand = self._require(
                    self._body(
                        OnDemand,
                        "SELECT body FROM ondemands WHERE name=%s FOR SHARE",
                        session.supply,
                    ),
                    "on-demand",
                    session.supply,
                )
                if rented.provider != demand.template.provider or (
                    rented.storage is not None and rented.storage != demand.storage
                ):
                    raise Stale(f"on-demand {demand.name!r} changed before placement")
                # Storage updates hold an exclusive row lock while checking open sessions.
                storage = self._placement_storage(demand.storage, demand.template.provider)
                limit = demand.max_machines
                manual = rental is not None and rental.kept and limit == 0
                if not manual and len(self.unsettled_sessions(supply=session.supply)) >= limit:
                    raise Stale(f"on-demand {session.supply!r} is at its machine limit")
                self.add_machine(rented.model_copy(update={"storage": storage.name}))
                supply = demand
                storage_name = storage.name
            self._lock_placement_machine(session.machine)
            if self.machine_busy(session.machine):
                raise Stale(f"machine {session.machine!r} still has a run on it")
            inserted = self._db.execute(
                """INSERT INTO sessions(id,machine,planned_at,autorun,storage,hardware)
                   VALUES (%s,%s,%s,%s,%s,%s) ON CONFLICT (machine)
                   WHERE ended_at IS NULL AND refused_at IS NULL DO NOTHING""",
                (
                    session.id,
                    session.machine,
                    session.planned_at,
                    session.autorun,
                    storage_name,
                    _json(session.hardware),
                ),
            ).rowcount
            if inserted != 1:
                raise Stale(f"machine {session.machine!r} already has a session")
            if rental is not None:
                self._db.execute(
                    """INSERT INTO rentals(machine,usd_per_hour,cap_usd,deadline,kept,billed_usd,
                           billed_through,unit,units_per_hour,usd_per_unit)
                       VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
                    (
                        rental.machine,
                        rental.usd_per_hour,
                        rental.cap_usd,
                        rental.deadline,
                        rental.kept,
                        rental.billed_usd,
                        rental.billed_through,
                        rental.unit,
                        rental.units_per_hour,
                        rental.usd_per_unit,
                    ),
                )
            if attempts:
                self._place(
                    session, self.machine(session.machine), supply, attempts, storage=storage
                )
        return session.model_copy(update={"storage": storage_name})

    def place(self, session: Session, attempts: Sequence[RunAttempt]) -> None:
        with self._db.transaction():
            self.check_lock(session.supply)
            pool = self._record(Pool, "SELECT * FROM pools WHERE name=%s FOR SHARE", session.supply)
            supply: Supply | None = pool
            if pool is None:
                supply = self._body(
                    OnDemand, "SELECT body FROM ondemands WHERE name=%s FOR SHARE", session.supply
                )
            self._lock_placement_machine(session.machine)
            machine = self.machine(session.machine)
            if supply is None:
                raise Stale(f"supply {session.supply!r} no longer exists")
            self._change("sessions", session.id, session.version)
            storage = (
                self._placement_storage(session.storage, machine.provider)
                if machine.kind == "rented"
                else None
            )
            self._place(session, machine, supply, attempts, storage=storage)

    def _lock_placement_machine(self, machine: str) -> None:
        # Match heartbeat's lock order: machine, then session. plan and place
        # each target one machine; take the lock before reading its reservations.
        if (
            self._db.execute("SELECT FROM machines WHERE name=%s FOR UPDATE", (machine,)).fetchone()
            is None
        ):
            raise Stale(f"machine {machine!r} no longer exists")

    def _placement_storage(self, name: str | None, provider: str | None) -> Storage:
        storage = self._record(
            Storage,
            """SELECT s.* FROM storages s JOIN providers p
               ON s.name=coalesce(%s,p.storage) WHERE p.name=%s FOR SHARE OF s""",
            name,
            provider,
        )
        if storage is None:
            raise Stale("rental storage changed before placement")
        return storage

    def _place(
        self,
        session: Session,
        machine: Machine,
        supply: Supply,
        attempts: Sequence[RunAttempt],
        *,
        storage: Storage | None,
    ) -> None:
        if (
            (machine.pool or machine.ondemand) != supply.name
            or machine.off
            or (isinstance(supply, Pool) and (supply.off or not machine.online))
        ):
            raise Stale(f"machine {machine.name!r} no longer takes work")
        capacity = effective_capacity(
            supply.capacity, observed=machine.observed_hardware, offer=session.hardware
        )
        used = self.machine_usage(machine.name)
        # Pool and rental leases are independent, but a run may target both.
        requests: dict[str, Resources | None] = {}
        for run in sorted({attempt.run for attempt in attempts}):
            row = self._db.execute(
                """SELECT cancel_requested_at,source_archive_sha256,spec -> 'resources'
                   FROM launcher_runs WHERE id=%s FOR UPDATE""",
                (run,),
            ).fetchone()
            if row is None or row[0] is not None:
                raise Stale(f"run {run!r} no longer takes attempts")
            requests[run] = None if row[2] is None else Resources.model_validate(row[2])
            if (
                storage is not None
                and (digest := row[1]) is not None
                and not self.has_source_upload(digest, storage)
            ):
                raise Stale(f"source destination for run {run!r} changed before placement")
        for attempt in attempts:
            if attempt.machine != machine.name or attempt.session != session.id:
                raise ValueError("an allocation must belong to its placement's machine and session")
            resources = attempt.resources
            current = resolve_allocation(requests[attempt.run], capacity, supply_name=supply.name)
            reserved = used.try_reserve(resources, capacity)
            if (
                isinstance(current, PlacementWait)
                or reserved is None
                or (
                    resources is not None
                    and not resources.exclusive
                    and (
                        resources != current.resources or attempt.cost_weight != current.cost_weight
                    )
                )
            ):
                raise Stale(
                    f"machine {machine.name!r} has insufficient capacity or its capacity changed"
                )
            used = reserved
            try:
                self._db.execute(
                    """INSERT INTO launcher_attempts(id,run,session,machine,number,position,
                           limit_seconds,limit_kind,planned_at,added,resources,cost_weight)
                       VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
                    (
                        attempt.id,
                        attempt.run,
                        attempt.session,
                        attempt.machine,
                        attempt.number,
                        attempt.position,
                        attempt.limit_seconds,
                        attempt.limit_kind,
                        attempt.planned_at,
                        attempt.added,
                        _json(resources),
                        attempt.cost_weight,
                    ),
                )
            except UniqueViolation:
                raise Stale(f"run {attempt.run!r} already has an allocation") from None

    def claim(self, session: Session, at: datetime) -> None:
        with self._db.transaction():
            self.check_lock(session.supply)
            seconds = self.supply(session.supply).startup_seconds
            deadline = None if seconds is None else at + timedelta(seconds=seconds)
            self._change(
                "sessions", session.id, session.version, claimed_at=at, startup_deadline=deadline
            )

    def record_provider_id(self, session: Session, provider_id: str) -> None:
        self._change("sessions", session.id, session.version, provider_id=provider_id)

    def record_hardware(self, session: Session, hardware: Hardware) -> None:
        self._change("sessions", session.id, session.version, hardware=_json(hardware))

    def record_started(self, session: Session, at: datetime) -> None:
        self._change("sessions", session.id, session.version, started_at=at)

    def record_price(
        self, session: Session, rental: Rental, attempts: Sequence[RunAttempt]
    ) -> None:
        with self._db.transaction():
            self._change("sessions", session.id, session.version)
            self._db.execute(
                "UPDATE rentals SET usd_per_hour=%s,units_per_hour=%s,cap_usd=%s,deadline=%s WHERE machine=%s",
                (
                    rental.usd_per_hour,
                    rental.units_per_hour,
                    rental.cap_usd,
                    rental.deadline,
                    session.machine,
                ),
            )
            for attempt in attempts:
                self._change(
                    "launcher_attempts",
                    attempt.id,
                    attempt.version,
                    limit_seconds=attempt.limit_seconds,
                    limit_kind=attempt.limit_kind,
                    finished_at=attempt.finished_at,
                    outcome=attempt.outcome,
                )
            if any(attempt.outcome is not None for attempt in attempts):
                self._record_rental_hours(session, self._clock())

    def record_bill(self, session: Session, usd: Decimal, through: datetime) -> None:
        with self._db.transaction():
            self._change("sessions", session.id, session.version)
            self._db.execute(
                "UPDATE rentals SET billed_usd=%s,billed_through=%s WHERE machine=%s",
                (usd, through, session.machine),
            )
            self._record_rental_hours(session, self._clock())

    def record_active_billing(self, now: datetime) -> None:
        for (session_id,) in self._db.execute(
            """SELECT s.id FROM sessions s JOIN rentals r ON r.machine=s.machine
               WHERE s.ended_at IS NULL AND s.refused_at IS NULL AND s.provider_id IS NOT NULL"""
        ):
            with self._db.transaction():
                if (session := self._lock_session(session_id)).ended_at is None:
                    self._record_rental_hours(session, now)

    def _lock_session(self, session_id: str) -> Session:
        return self._require(
            self._record(Session, f"{_SESSIONS} WHERE w.id=%s FOR UPDATE OF w", session_id),
            "session",
            session_id,
        )

    def _record_rental_hours(self, session: Session, at: datetime) -> None:
        # The caller locks this session and commits the ledger with any attempt
        # exit, so admission cannot see the reservation disappear before its bill.
        if session.provider_id is None or session.claimed_at is None:
            return
        machine = self.machine(session.machine)
        rental = self.rental_for(session)
        if rental is None:
            return
        end = machine.deleted_at or min(at, rental.deadline)
        runs: dict[str, tuple[str, str]] = {
            run: (uid, experiment)
            for run, uid, experiment in self._db.execute(
                """SELECT DISTINCT a.run,e.uid,e.experiment FROM launcher_attempts a
                   JOIN launcher_runs r ON r.id=a.run JOIN runs e ON e.uid=r.run_uid
                   WHERE a.session=%s""",
                (session.id,),
            )
        }
        places = [
            Place.from_attempt(attempt, session, end)
            for attempt in self.attempts(session=session.id)
            if (attempt.planned_at or session.claimed_at) < end
        ]
        hours = billing_hours(rental, machine, places, at)
        self._db.execute(
            """DELETE FROM billing_hours b WHERE b.rental_machine=%s AND b.run=ANY(%s)
               AND NOT EXISTS (
                   SELECT FROM unnest(%s::timestamptz[],%s::text[]) k(hour_start,run)
                   WHERE (k.hour_start,k.run)=(b.hour_start,b.run)
               )""",
            (
                session.machine,
                [uid for uid, _ in runs.values()],
                [hour.hour_start for hour in hours],
                [runs[hour.run][0] for hour in hours],
            ),
        )
        with self._db.cursor() as cursor:
            cursor.executemany(
                """INSERT INTO billing_hours AS b
                       (rental_machine,hour_start,run,experiment,usd,estimated)
                   VALUES (%s,%s,%s,%s,%s,%s)
                   ON CONFLICT (rental_machine,hour_start,run) DO UPDATE
                   SET usd=excluded.usd,estimated=excluded.estimated
                   WHERE (b.usd,b.estimated) IS DISTINCT FROM (excluded.usd,excluded.estimated)""",
                [
                    (
                        session.machine,
                        hour.hour_start,
                        *runs[hour.run],
                        hour.usd,
                        hour.estimated,
                    )
                    for hour in hours
                ],
            )

    def rental_for(self, session: Session) -> Rental | None:
        return self._record(Rental, "SELECT * FROM rentals WHERE machine=%s", session.machine)

    def rented_session(self, machine: str) -> Session:
        return self._require(
            self._record(
                Session,
                f"{_SESSIONS} JOIN rentals r ON r.machine=w.machine WHERE w.machine=%s",
                machine,
            ),
            "rented machine",
            machine,
        )

    def rentals(self, *, held_only: bool = False) -> tuple[Rental, ...]:
        where = f" WHERE machine IN ({_OPEN_SESSION_MACHINES})" if held_only else ""
        return self._records(Rental, f"SELECT * FROM rentals{where} ORDER BY machine")

    def allocated_runs(self) -> dict[str, list[str]]:
        allocated: dict[str, list[str]] = {}
        for machine, run in self._db.execute(
            "SELECT machine,run FROM launcher_attempts WHERE outcome IS NULL ORDER BY machine,run"
        ):
            allocated.setdefault(machine, []).append(run)
        return allocated

    def machine_busy(self, machine: str) -> bool:
        return (
            self._db.execute(
                "SELECT FROM launcher_attempts WHERE machine=%s AND outcome IS NULL LIMIT 1",
                (machine,),
            ).fetchone()
            is not None
        )

    def machine_usage(self, machine: str) -> UsageVector:
        return UsageVector.from_attempts(
            None if resources is None else Resources.model_validate(resources)
            for (resources,) in self._db.execute(
                "SELECT resources FROM launcher_attempts WHERE machine=%s AND outcome IS NULL",
                (machine,),
            )
        )

    def sessions(self) -> tuple[Session, ...]:
        return self._records(Session, f"{_SESSIONS} ORDER BY w.seq")

    def finishing_sessions(
        self,
        runs: Sequence[str] = (),
        *,
        supply: str | None = None,
        include_idle_rentals: bool = False,
    ) -> tuple[Session, ...]:
        finishing = "w.finish_requested_at IS NOT NULL"
        if include_idle_rentals:
            # A read can land after the last attempt settles but before the
            # scheduler records its finish request. Kept rentals stay hired.
            finishing += """ OR (
                EXISTS (SELECT FROM rentals WHERE machine=w.machine AND NOT kept)
                AND NOT EXISTS (
                    SELECT FROM launcher_attempts a WHERE a.session=w.id AND a.outcome IS NULL
                )
            )"""
        selection = [f"({finishing})", "w.ended_at IS NULL", "w.refused_at IS NULL"]
        args: list[object] = []
        if runs:
            selection.append(
                "EXISTS (SELECT FROM launcher_attempts a WHERE a.session=w.id AND a.run=ANY(%s))"
            )
            args.append(list(runs))
        if supply is not None:
            selection.append("(m.pool=%s OR m.ondemand=%s)")
            args.extend((supply, supply))
        where = " AND ".join(selection)
        return self._records(Session, f"{_SESSIONS} WHERE {where} ORDER BY w.seq", *args)

    def recent_refusals(
        self, supply: str, since: datetime, *, limit: int | None = None
    ) -> tuple[Session, ...]:
        return self._records(
            Session,
            f"""{_SESSIONS} WHERE w.refusal IS NOT NULL AND w.refused_at>%s
                   AND (m.pool=%s OR m.ondemand=%s) ORDER BY w.refused_at DESC LIMIT %s""",
            since,
            supply,
            supply,
            limit,
        )

    def record_refusal(self, session: Session, at: datetime, reason: str | None) -> None:
        with self._db.transaction():
            self._change("sessions", session.id, session.version, refused_at=at, refusal=reason)
            retire_rental_join(self._db, session.id, session.machine)

    def record_finish(self, session: Session, at: datetime) -> None:
        self._change("sessions", session.id, session.version, finish_requested_at=at)

    def confirm_ended(self, session: Session, at: datetime) -> None:
        with self._db.transaction():
            self._change("sessions", session.id, session.version, ended_at=at)
            retire_rental_join(self._db, session.id, session.machine)
            self._record_rental_hours(session, at)

    def session(self, id: str) -> Session:
        return self._require(self._record(Session, f"{_SESSIONS} WHERE w.id=%s", id), "session", id)

    def unsettled_sessions(self, *, supply: str | None = None) -> tuple[Session, ...]:
        selection = "" if supply is None else " AND (m.pool=%s OR m.ondemand=%s)"
        args = () if supply is None else (supply, supply)
        return self._records(
            Session,
            f"""{_SESSIONS} WHERE w.refused_at IS NULL AND (w.ended_at IS NULL OR EXISTS
                   (SELECT FROM launcher_attempts a WHERE a.session=w.id AND a.outcome IS NULL))
                   {selection} ORDER BY w.seq""",
            *args,
        )

    def start(self, attempt: RunAttempt, at: datetime) -> None:
        self._change("launcher_attempts", attempt.id, attempt.version, started_at=at)

    def record_progress(
        self,
        attempt: RunAttempt,
        clocks: dict[str, float],
        tally: Tally | None,
        writers: tuple[RunWriter, ...] = (),
    ) -> None:
        self._change(
            "launcher_attempts",
            attempt.id,
            attempt.version,
            clocks=Jsonb(clocks),
            tally=_json(tally),
            writers=_writers(attempt, writers),
        )

    def finish(self, attempt: RunAttempt, finished: Finished) -> None:
        with self._db.transaction():
            session = self._lock_session(attempt.session)
            self._change(
                "launcher_attempts",
                attempt.id,
                attempt.version,
                finished_at=finished.finished_at,
                outcome=finished.outcome,
                cause=finished.cause,
                clocks=Jsonb(finished.clocks),
                outputs=Jsonb([output.model_dump(mode="json") for output in finished.outputs]),
                exit_code=finished.exit_code,
                prepared=_json(finished.prepared),
                tally=_json(finished.tally),
                writers=_writers(attempt, finished.writers),
            )
            self._record_rental_hours(session, self._clock())
            self._retain_exit(session, attempt, finished)

    def _retain_exit(self, session: Session, attempt: RunAttempt, finished: Finished) -> None:
        row = self._db.execute(
            """SELECT e.uid,e.latest_attempt_number,r.spec
               FROM launcher_runs r JOIN runs e ON e.uid=r.run_uid WHERE r.id=%s
               FOR UPDATE OF e""",
            (attempt.run,),
        ).fetchone()
        assert row is not None
        uid, latest, spec = row
        if attempt.number < latest:
            return
        if attempt.number > latest:
            # Setup can fail or Web can be down before the worker's first push.
            begin_attempt(self._db, uid, attempt.number, attempt.id)
        context = describe_attempt(session, Job.model_validate(spec))
        if session.provider_id is None:
            # A refused dispatch settles a run without acquiring the planned machine.
            context = context.model_copy(update={"machine": ""})
        exited = AttemptExit(
            started_at=attempt.started_at,
            finished_at=finished.finished_at,
            outcome=finished.outcome,
            cause=finished.cause,
            exit_code=finished.exit_code,
            clocks=finished.clocks,
            tally=finished.tally,
            context=context,
            console=None,
        )
        # Keep the producer's sequence and console cursor for late terminal evidence.
        accepted = self._db.execute(
            """UPDATE attempts SET controller_exit=%s,summary=%s
               WHERE run_uid=%s AND number=%s AND attempt_id=%s RETURNING 1""",
            (
                _json(exited),
                attempt_summary(attempt.number, exited),
                uid,
                attempt.number,
                attempt.id,
            ),
        ).fetchone()
        if accepted:
            self._db.execute(
                """UPDATE runs SET attempt_state=%s,machine=%s,attempt_progress=%s,
                   accepted_rev=accepted_rev+1 WHERE uid=%s""",
                (
                    "finished" if exited.outcome == "succeeded" else exited.outcome,
                    exited.context.machine or None,
                    AttemptProgress.of(exited).model_dump_json(),
                    uid,
                ),
            )

    def holding_session(self, run: str, before: int | None = None) -> Session | None:
        """The latest started attempt's session, optionally below an attempt number."""
        where = "" if before is None else " AND number<%s"
        args = (run,) if before is None else (run, before)
        return self._record(
            Session,
            f"""{_SESSIONS} WHERE w.id=(
                SELECT session FROM launcher_attempts WHERE run=%s AND started_at IS NOT NULL
                {where} ORDER BY number DESC LIMIT 1
            )""",
            *args,
        )

    def attempts(
        self, *, run: str | None = None, session: str | None = None
    ) -> tuple[RunAttempt, ...]:
        if (run is None) == (session is None):
            raise LauncherError("name a run or a session")
        if run is not None:
            return self._records(
                RunAttempt, "SELECT * FROM launcher_attempts WHERE run=%s ORDER BY number", run
            )
        return self._records(
            RunAttempt,
            "SELECT * FROM launcher_attempts WHERE session=%s ORDER BY position",
            session,
        )

    def retain_experiment(self, declaration: ExperimentCapture) -> bool:
        """Store a launch's declaration for its report; False when a later one is kept."""
        if self._owner is None:
            raise LauncherError("an experiment declaration needs an owner")
        body = declaration.body.encode()
        return store_declaration(
            self._db,
            ExperimentDeclaration.model_validate_json(body),
            self._owner,
            sha256(body).hexdigest(),
        )

    def retain_transfer_json(self, raw: str) -> None:
        self.retain_transfer(Transfer.model_validate_json(raw))

    def retain_transfer(self, event: Transfer) -> None:
        self.retain_transfers((event,))

    def retain_transfers(
        self, events: Sequence[Transfer], *, session: str | None = None, machine: str | None = None
    ) -> None:
        """Keep a batch once. Limit worker attributions to its authenticated assignment."""
        self._db.execute(
            """INSERT INTO transfers(id,observed_at,body)
               SELECT e.body ->> 'id', (e.body ->> 'observed_at')::timestamptz,
                      e.body - 'id' - 'observed_at'
               FROM jsonb_array_elements(%s::jsonb) e(body)
               WHERE %s::text IS NULL
                  OR (e.body ->> 'run' IS NULL AND e.body ->> 'attempt' IS NULL)
                  OR EXISTS (
                      SELECT FROM launcher_attempts a WHERE a.session=%s
                      AND a.run=e.body ->> 'run'
                      AND (e.body ->> 'attempt' IS NULL OR a.id=e.body ->> 'attempt')
                  )
               ON CONFLICT(id) DO NOTHING""",
            (
                Jsonb(
                    [
                        event.model_dump(mode="json")
                        if session is None
                        else event.model_copy(
                            update={"session": session, "machine": machine}
                        ).model_dump(mode="json")
                        for event in events
                    ]
                ),
                session,
                session,
            ),
        )

    def prune_transfers(self, cutoff: datetime, *, limit: int) -> int:
        """Delete old events unless their run is unfinished or recently finished."""
        # Probe the selected run's recent attempts without hashing all attempt history.
        return self._db.execute(
            f"""DELETE FROM transfers WHERE id=ANY(ARRAY(
                SELECT t.id FROM transfers t
                WHERE t.observed_at<=%s AND (
                    SELECT true FROM launcher_runs r WHERE r.id=t.body ->> 'run'
                    AND ({_UNFINISHED} OR (
                        SELECT true FROM launcher_attempts recent
                        WHERE recent.run=r.id AND recent.finished_at>%s LIMIT 1
                    ) IS NOT NULL)
                ) IS NULL
                ORDER BY t.observed_at,t.id LIMIT %s FOR UPDATE OF t SKIP LOCKED
            ))""",
            (cutoff, *RETRY_CAUSES, cutoff, limit),
        ).rowcount

    def usage(self, *, run: str | None = None, machine: str | None = None) -> Usage:
        """Select only matching transfers and attribute older events by their session."""
        explicit = "nullif(t.body ->> 'machine','')"
        session = "t.body ->> 'session'"
        effective = f"coalesce({explicit},s.machine)"
        args: tuple[object, ...] = ()
        if run is not None:
            # Each side can use its own index. Shared events belong to sessions,
            # never to each run that used the session.
            selected = f"""
                SELECT t.* FROM transfers t WHERE t.body ->> 'run'=%s
                UNION ALL
                SELECT t.* FROM (
                    SELECT DISTINCT session FROM launcher_attempts WHERE run=%s
                ) a JOIN transfers t ON ({session})=a.session
                WHERE t.body ->> 'run' IS NULL
            """
            args = (run, run)
        elif machine is not None:
            selected = f"""
                SELECT t.* FROM transfers t WHERE {explicit}=%s
                UNION ALL
                SELECT t.* FROM sessions m JOIN transfers t ON ({session})=m.id
                WHERE m.machine=%s AND {explicit} IS NULL
            """
            args = (machine, machine)
        else:
            selected = "SELECT * FROM transfers"
        where = ""
        if run is not None and machine is not None:
            where = f"WHERE {effective}=%s"
            args += (machine,)
        events: list[Transfer] = []
        shared: list[Transfer] = []
        observed_at = None
        for identity, at, body, owner in self._db.execute(
            f"""SELECT t.id,t.observed_at,t.body,{effective} FROM ({selected}) t
                LEFT JOIN sessions s ON s.id=({session})
                {where} ORDER BY t.observed_at,t.id""",
            args,
        ):
            observed_at = at
            event = Transfer.model_validate(
                {**body, "id": identity, "observed_at": at, "machine": owner}
            )
            (shared if run is not None and event.run is None else events).append(event)
        return Usage(events=tuple(events), shared_events=tuple(shared), observed_at=observed_at)

    def last_delivery(self, attempt: str) -> datetime | None:
        row = self._db.execute(
            """SELECT observed_at FROM transfers WHERE body ->> 'attempt'=%s
               AND (body ->> 'completed') = 'true' AND (body ->> 'status')::integer BETWEEN 200 AND 299
               AND (body ->> 'operation') IN ('PUT','POST')
               ORDER BY observed_at DESC LIMIT 1""",
            (attempt,),
        ).fetchone()
        return None if row is None else row[0]

    def retain_diagnostic(self, diagnostic: Diagnostic) -> None:
        self._db.execute(
            """INSERT INTO diagnostics(id,last_seen_at,body) VALUES (%s,%s,%s)
               ON CONFLICT(id) DO UPDATE SET last_seen_at=excluded.last_seen_at
               WHERE diagnostics.last_seen_at<excluded.last_seen_at""",
            (
                diagnostic.id,
                diagnostic.observed_at,
                Jsonb(
                    diagnostic.model_copy(
                        update={"message": bounded(diagnostic.message)}
                    ).model_dump(mode="json", exclude={"last_seen_at"})
                ),
            ),
        )

    def diagnostics(self, *, recent: int | None = None) -> tuple[Diagnostic, ...]:
        order = (
            "(body ->> 'observed_at')::timestamptz,id"
            if recent is None
            else "last_seen_at DESC,id DESC"
        )
        return tuple(
            Diagnostic.model_validate(body)
            for (body,) in self._db.execute(
                f"SELECT {_DIAGNOSTIC_BODY} FROM diagnostics ORDER BY {order} LIMIT %s",
                (recent,),
            )
        )

    def log_selection(self, runs: Sequence[str], machine: str | None) -> LogSelection:
        if machine is not None:
            sessions = self._records(
                Session, f"{_SESSIONS} WHERE w.machine=%s ORDER BY w.seq", machine
            )
            if not sessions:
                self.machine(machine)
            return LogSelection(sessions=sessions)
        if not runs:
            return LogSelection()
        launches = self.launches(runs)
        attempts = self._records(
            RunAttempt,
            "SELECT * FROM launcher_attempts WHERE run=ANY(%s) ORDER BY session,position",
            list(runs),
        )
        sessions = self._records(
            Session,
            f"{_SESSIONS} WHERE w.id=ANY(%s) ORDER BY w.seq",
            sorted({attempt.session for attempt in attempts}),
        )
        return LogSelection(launches=launches, sessions=sessions, attempts=attempts)

    def log_diagnostics(self, selection: LogSelection) -> tuple[Diagnostic, ...]:
        return tuple(
            Diagnostic.model_validate(body)
            for (body,) in self._db.execute(
                f"""SELECT {_DIAGNOSTIC_BODY} FROM diagnostics
                   WHERE body ->> 'launch'=ANY(%s) OR (
                       body ->> 'session'=ANY(%s) AND
                       (body ->> 'attempt' IS NULL OR body ->> 'attempt'=ANY(%s))
                   )
                   ORDER BY (body ->> 'observed_at')::timestamptz,id""",
                (
                    [launch.id for launch in selection.launches],
                    [session.id for session in selection.sessions],
                    [attempt.id for attempt in selection.attempts],
                ),
            )
        )

    def retain_log(self, stream: LogStream) -> None:
        self._db.execute(
            """INSERT INTO log_streams(id,body) VALUES (%s,%s)
               ON CONFLICT(id) DO UPDATE SET body=excluded.body""",
            (stream.id, _json(stream)),
        )

    def journal_logs(self, identities: Sequence[str]) -> dict[str, LogStream]:
        if not identities:
            return {}
        return {
            identity: LogStream.model_validate(body)
            for identity, body in self._db.execute(
                "SELECT id,body FROM log_streams WHERE id=ANY(%s)", (list(identities),)
            )
        }

    def pushed_logs(self, attempts: Sequence[RunAttempt]) -> dict[str, LogStream]:
        """Project joined job streams from their existing evidence, without copying it."""
        selected = {attempt.id: attempt for attempt in attempts}
        if not selected:
            return {}
        streams: dict[str, LogStream] = {}
        for identity, observed_at, body in self._db.execute(
            # Probe the selected attempt, not the run's history of published consoles.
            """SELECT t.id,a.observed_at,a.console
               FROM launcher_attempts t JOIN launcher_runs r ON r.id=t.run
               JOIN LATERAL (
                   SELECT observed_at,observation->'console' AS console FROM attempts
                   WHERE run_uid=r.run_uid AND number=t.number AND attempt_id=t.id LIMIT 1
               ) a ON a.console<>'null'::jsonb
               WHERE t.id=ANY(%s)""",
            (list(selected),),
        ):
            attempt = selected[identity]
            console = ConsoleObservation.model_validate(body)
            stream_id = f"{attempt.session}/{attempt.id}"
            streams[stream_id] = LogStream(
                id=stream_id,
                producer="job",
                session=attempt.session,
                attempt=attempt.id,
                machine=attempt.machine,
                chunks=(LogChunk(offset=console.text_offset, text=console.body),)
                if console.body
                else (),
                position=console.text_offset + len(console.body),
                observed_at=observed_at,
                received=True,
                complete=console.complete,
                truncated=console.gaps,
            )
        return streams

    def _stage_source_archive(self, body: bytes) -> Content:
        content = Content.of(body)
        # Hold the row lock until admission commits, even when the bytes already exist.
        self._db.execute(
            """INSERT INTO source_archives(sha256,body) VALUES (%s,%s)
               ON CONFLICT(sha256) DO UPDATE SET created_at=excluded.created_at""",
            (content.sha256, body),
        )
        return content

    def prune_source_archives(self, *, limit: int) -> int:
        """Delete staged bytes no unfinished run needs, leaving digests and receipts."""
        with self._db.transaction():
            candidates = self._db.execute(
                f"""SELECT a.sha256 FROM source_archives a WHERE {_UNREFERENCED_ARCHIVE}
                    LIMIT %s FOR UPDATE OF a SKIP LOCKED""",
                (*RETRY_CAUSES, limit),
            ).fetchall()
            if not candidates:
                return 0
            # A stage could have committed after the first snapshot but before we locked
            # its row. Recheck references in a fresh snapshot while holding those locks.
            return self._db.execute(
                f"""DELETE FROM source_archives a
                    WHERE a.sha256=ANY(%s) AND {_UNREFERENCED_ARCHIVE}""",
                ([digest for (digest,) in candidates], *RETRY_CAUSES),
            ).rowcount

    def staged_source_archive(self, digest: str) -> bytes | None:
        row = self._db.execute(
            "SELECT body FROM source_archives WHERE sha256=%s", (digest,)
        ).fetchone()
        return None if row is None else bytes(row[0])

    def has_source_upload(
        self, digest: str, storage: Storage, *, size_bytes: int | None = None
    ) -> bool:
        """Legacy receipts allow placement but need a HEAD before a digest-only admission."""
        row = self._db.execute(
            "SELECT size_bytes FROM source_uploads WHERE sha256=%s AND storage=%s AND key=%s",
            (digest, storage.name, storage.source_key(digest)),
        ).fetchone()
        if row is None:
            return False
        if size_bytes is None:
            return True
        if row[0] is None:
            return False
        if row[0] != size_bytes:
            raise EtudeError("source_archive_size_mismatch", 422, detail=storage.name)
        return True

    def source_upload_locations(self, digest: str) -> tuple[Storage, ...]:
        return self._records(
            Storage,
            """SELECT s.* FROM source_uploads u JOIN storages s ON s.name=u.storage
               WHERE u.sha256=%s AND u.key=s.prefix || '/sources/' || u.sha256 || '.tar'
               ORDER BY s.name""",
            digest,
        )

    def _confirm_source_uploads(
        self, content: Content, target: Target, verified: Sequence[Storage]
    ) -> None:
        storages = self._target_storages(target, lock=True)
        if not storages:
            raise EtudeError("source_archive_not_staged", 422, detail="target needs inline source")
        # Two hybrid targets can list the same buckets in opposite order. Upsert
        # their receipt rows in one order so concurrent launches don't deadlock.
        for storage in sorted(storages, key=lambda storage: storage.name):
            if self.has_source_upload(content.sha256, storage, size_bytes=content.size_bytes):
                continue
            if storage not in verified:
                raise EtudeError("source_archive_not_staged", 422, detail=storage.name)
            self._save_source_upload(content, storage)

    def _save_source_upload(self, content: Content, storage: Storage) -> None:
        if not self._db.execute(
            """INSERT INTO source_uploads(sha256,storage,key,uploaded_at,size_bytes)
               VALUES (%s,%s,%s,%s,%s) ON CONFLICT(sha256,storage,key)
               DO UPDATE SET size_bytes=excluded.size_bytes
               WHERE source_uploads.size_bytes IS NULL OR source_uploads.size_bytes=excluded.size_bytes""",
            (
                content.sha256,
                storage.name,
                storage.source_key(content.sha256),
                self._clock(),
                content.size_bytes,
            ),
        ).rowcount:
            raise EtudeError("source_archive_size_mismatch", 422, detail=storage.name)

    def record_source_upload(self, content: Content, storage: Storage) -> bool:
        """Retain the receipt only if its destination still names the uploaded location."""
        with self._db.transaction():
            current = self._record(
                Storage, "SELECT * FROM storages WHERE name=%s FOR SHARE", storage.name
            )
            if current != storage:
                return False
            self._save_source_upload(content, storage)
            return True

    def request_terminate(self, machine: str, at: datetime) -> TerminationRequest:
        """Retire a rental and cancel its open allocations in one transaction."""
        with self._db.transaction():
            row = self._db.execute(
                """SELECT r.machine FROM machines m LEFT JOIN rentals r ON r.machine=m.name
                   WHERE m.name=%s""",
                (machine,),
            ).fetchone()
            if row is None:
                raise EtudeError("machine_not_found", 404)
            if row[0] is None:
                raise EtudeError("machine_not_rented", 409)
            # Placement and attempt settlement also lock the session before changing its allocations.
            session = self._db.execute(
                """UPDATE sessions SET terminate_requested_at=%s,version=version+1 WHERE machine=%s
                   AND ended_at IS NULL AND refused_at IS NULL AND terminate_requested_at IS NULL
                   RETURNING id""",
                (at, machine),
            ).fetchone()
            if session is None:
                return TerminationRequest(cancel_requested_runs=())
            cancelled = self._db.execute(
                """UPDATE launcher_runs SET cancel_requested_at=%s,version=version+1
                   WHERE cancel_requested_at IS NULL AND id=ANY(ARRAY(
                       SELECT run FROM launcher_attempts
                       WHERE machine=%s AND session=%s AND outcome IS NULL
                   )) RETURNING run_uid""",
                (at, machine, session[0]),
            )
            return TerminationRequest(
                cancel_requested_runs=tuple(sorted(uid for (uid,) in cancelled))
            )

    def request_rental(self, ondemand: str, order: RentalOrder, at: datetime) -> RentalRequest:
        """Record `etude rent` for the provisioner, which alone holds the provider's key."""
        if self._db.execute("SELECT FROM ondemands WHERE name=%s", (ondemand,)).fetchone() is None:
            raise EtudeError("ondemand_not_found", 404)
        request = RentalRequest(
            id=uuid4().hex, ondemand=ondemand, requested_at=at, **order.model_dump()
        )
        self._db.execute(
            """INSERT INTO rental_requests(id,ondemand,hours,max_usd,requested_at)
               VALUES (%s,%s,%s,%s,%s)""",
            (request.id, ondemand, request.hours, request.max_usd, at),
        )
        return request

    def rental_requests(self, at: datetime) -> tuple[RentalRequest, ...]:
        """Requests still waiting, and those refused in the last day."""
        return self._records(
            RentalRequest,
            """SELECT * FROM rental_requests WHERE settled_at IS NULL
               OR (refusal IS NOT NULL AND settled_at>%s) ORDER BY requested_at""",
            at - timedelta(days=1),
        )

    def take_rental_request(self, at: datetime) -> RentalRequest | None:
        """The oldest waiting request, marked taken so it is never rented twice."""
        return self._record(
            RentalRequest,
            """UPDATE rental_requests SET taken_at=%s WHERE id=(
                   SELECT id FROM rental_requests WHERE taken_at IS NULL
                   ORDER BY requested_at LIMIT 1 FOR UPDATE SKIP LOCKED)
               RETURNING *""",
            at,
        )

    def settle_rental_request(
        self, id: str, at: datetime, *, machine: str | None = None, refusal: str | None = None
    ) -> None:
        self._db.execute(
            """UPDATE rental_requests SET machine=%s,refusal=%s,settled_at=%s
               WHERE id=%s AND settled_at IS NULL""",
            (machine, None if refusal is None else bounded(refusal), at, id),
        )

    def abandon_rental_requests(self, at: datetime) -> None:
        """Refuse requests a stopped provisioner took: it may have rented, so none is retried."""
        self._db.execute(
            """UPDATE rental_requests SET refusal=%s,settled_at=%s
               WHERE taken_at IS NOT NULL AND settled_at IS NULL""",
            ("the provisioner stopped while renting; etude machines shows whether it did", at),
        )

    def record_ondemand_offer(self, demand: OnDemand, offer: Offer, at: datetime) -> bool:
        """Discard a quote if configuration changed while the provider was answering."""
        return (
            self._db.execute(
                """UPDATE ondemands SET offer=%s,offer_observed_at=%s
                   WHERE name=%s AND body=%s
                   AND (offer_observed_at IS NULL OR offer_observed_at<%s)""",
                (_json(offer), at, demand.name, _json(demand), at),
            ).rowcount
            == 1
        )

    def offers_due(self, before: datetime) -> tuple[OnDemand, ...]:
        return tuple(
            OnDemand.model_validate(body)
            for (body,) in self._db.execute(
                """SELECT body FROM ondemands WHERE offer_observed_at IS NULL
                   OR offer_observed_at<=%s ORDER BY name""",
                (before,),
            )
        )

    def record_provisioner_pass(self, at: datetime, waits: Mapping[str, PlacementWait]) -> None:
        """Publish the heartbeat and replace the waits for the completed pass together."""
        retained = _PlacementPass(
            observed_at=at,
            waits={
                name: wait.model_copy(update={"message": bounded(wait.message)})
                for name, wait in waits.items()
            },
        )
        with self._db.transaction():
            saved = self._db.execute(
                """INSERT INTO launcher_settings(name,value) VALUES (%s,%s)
                   ON CONFLICT(name) DO UPDATE SET value=excluded.value
                   WHERE launcher_settings.value::timestamptz<excluded.value::timestamptz""",
                (_PASS_SETTING, at.astimezone(UTC).isoformat()),
            )
            if saved.rowcount:
                self._db.execute(
                    """INSERT INTO launcher_settings(name,value) VALUES (%s,%s)
                       ON CONFLICT(name) DO UPDATE SET value=excluded.value""",
                    (_WAITS_SETTING, retained.model_dump_json()),
                )

    def _placement_pass(self, at: datetime) -> _PlacementPass | None:
        return self._body(_PlacementPass, PLACEMENT_WAITS_SQL, at)
