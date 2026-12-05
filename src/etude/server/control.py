"""Postgres persistence for the launcher. Only the scheduler performs machine I/O.

Allocation and evidence share a run UID. Launcher attempts own the allocation
lifecycle, while pushed attempts retain worker evidence under that same UID.
The caller owns the connection and may use one transaction for an entire ask.
"""

from collections.abc import Callable, Iterator, Sequence
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from hashlib import sha256
from typing import Literal
from uuid import uuid4

from psycopg import Connection, Cursor, sql
from psycopg.errors import UniqueViolation
from psycopg.pq import TransactionStatus
from psycopg.rows import DictRow, TupleRow, dict_row
from psycopg.types.json import Jsonb
from pydantic import BaseModel

from etude.errors import LauncherError
from etude.launch.logging import bounded
from etude.launch.records import (
    RETRYABLE,
    TRY_EXEMPT,
    Diagnostic,
    ExperimentCeiling,
    Hardware,
    Launch,
    LaunchRequest,
    LogStream,
    Machine,
    Offer,
    OnDemand,
    Output,
    Pool,
    Prepared,
    Provider,
    Rental,
    RentalSupply,
    RunAttempt,
    Session,
    Stale,
    Storage,
    Supply,
    Target,
    require_spending_limit,
)
from etude.launch.store import LauncherStore
from etude.launch.usage import Transfer
from etude.push import ExperimentCapture
from etude.records import Cause, Outcome, RunRecord, RunWriter, Tally
from etude.server.schema import check

_LEASE = timedelta(minutes=5)
_RUNS = """SELECT r.*, e.uid, e.experiment
    FROM launcher_runs r JOIN runs e ON e.uid = r.run_uid"""
_SESSIONS = """SELECT w.*, COALESCE(m.pool, m.ondemand) AS supply
    FROM sessions w JOIN machines m ON m.name = w.machine"""
_MACHINES = """SELECT m.name, m.pool, m.ondemand, m.kind, m.cost_usd, m.expires_at,
    m.provider, m.address, m.storage, m.image, w.claimed_at, w.provider_id,
    w.started_at, w.hardware, w.refused_at, w.ended_at AS deleted_at
    FROM machines m LEFT JOIN sessions w ON w.machine=m.name AND m.kind='rented'"""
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
_PENDING = "l.body ->> 'state' IN ('preparing', 'admitting')"
_EXPIRY = "(l.body ->> 'expires_at')::timestamptz"
_ACQUIRED = """s.acquired AND m.kind = 'rented' AND w.ended_at IS NULL
    AND w.refused_at IS NULL AND l.body ->> 'state' <> 'admitted'"""
_HAS_RENTAL = f"""EXISTS (SELECT FROM launch_sessions s
    JOIN sessions w ON w.id = s.session
    JOIN machines m ON m.name = w.machine
    WHERE s.launch = l.id AND {_ACQUIRED})"""


def _json(record: BaseModel | None) -> Jsonb | None:
    return None if record is None else Jsonb(record.model_dump(mode="json"))


def _writers(attempt: RunAttempt, writers: tuple[RunWriter, ...]) -> Jsonb:
    return Jsonb([writer.model_dump(mode="json") for writer in attempt.merge_writers(writers)])


class PostgresLauncherStore(LauncherStore):
    """Schedule against a caller-owned connection, normally in autocommit mode."""

    def __init__(self, db: Connection[TupleRow], *, owner: str | None = None) -> None:
        self._db = db
        self._owner = owner
        self._locks: dict[str, tuple[str, Callable[[], datetime]]] = {}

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
        self.storage(provider.storage)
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

    def storages(self) -> tuple[Storage, ...]:
        return self._records(Storage, "SELECT * FROM storages ORDER BY created_at,name")

    @contextmanager
    def configuring_rental(
        self, storage: Storage, account: Provider, ondemand: OnDemand
    ) -> Iterator[None]:
        with self._db.transaction():
            self.add_storage(storage)
            provider = self.find_provider(account.name)
            if provider is None:
                self.set_provider(account)
            elif provider.kind != account.kind:
                raise LauncherError(f"provider {account.name!r} has kind {provider.kind}")
            self.add_ondemand(ondemand)
            yield

    def _supply_namespace(self, name: str) -> None:
        self._db.execute("SELECT pg_advisory_xact_lock(hashtext('etude:supply:' || %s))", (name,))

    def add_pool(self, pool: Pool) -> None:
        with self._db.transaction():
            self._supply_namespace(pool.name)
            if (
                self._db.execute("SELECT FROM ondemands WHERE name=%s", (pool.name,)).fetchone()
                is not None
            ):
                raise LauncherError(f"{pool.name!r} already names an on-demand")
            self._db.execute(
                """INSERT INTO pools(name,off,startup_seconds,delivery_seconds,log_seconds,slots)
                   VALUES (%s,%s,%s,%s,%s,%s) ON CONFLICT(name) DO NOTHING""",
                (
                    pool.name,
                    pool.off,
                    pool.startup_seconds,
                    pool.delivery_seconds,
                    pool.log_seconds,
                    pool.slots,
                ),
            )
            if self.pool(pool.name) != pool:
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
                """INSERT INTO ondemands(name,body,offer_requested_at) VALUES (%s,%s,now())
                   ON CONFLICT(name) DO NOTHING""",
                (ondemand.name, _json(ondemand)),
            )
            if self.ondemand(ondemand.name) != ondemand:
                raise LauncherError(
                    f"on-demand {ondemand.name!r} already exists with other settings"
                )

    def change_ondemand(self, ondemand: OnDemand) -> None:
        if not self._db.execute(
            """UPDATE ondemands SET body=%s, offer=NULL, offer_observed_at=NULL,
               offer_requested_at=now(), updated_at=now() WHERE name=%s""",
            (_json(ondemand), ondemand.name),
        ).rowcount:
            raise LauncherError(f"no on-demand named {ondemand.name!r}")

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

    def set_default_target(self, target: Target) -> None:
        with self._db.transaction():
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
            self._record(Machine, f"{_MACHINES} WHERE m.name=%s AND m.kind<>'joined'", name),
            "machine",
            name,
        )

    def machines(
        self, supply: str | None = None, *, held_only: bool = False
    ) -> tuple[Machine, ...]:
        where = ["m.kind <> 'joined'"]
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
            self._lock_experiments((limit.experiment,))
            self._db.execute(
                """INSERT INTO limits(experiment,max_usd,set_at,updated_by) VALUES (%s,%s,%s,%s)
                   ON CONFLICT(experiment) DO UPDATE SET max_usd=excluded.max_usd,
                   set_at=excluded.set_at, updated_by=excluded.updated_by""",
                (limit.experiment, limit.max_usd, limit.set_at, self._owner),
            )

    def unset_limit(self, experiment: str) -> None:
        with self._db.transaction():
            self._lock_experiments((experiment,))
            if not self._db.execute(
                "DELETE FROM limits WHERE experiment=%s", (experiment,)
            ).rowcount:
                raise LauncherError(f"experiment {experiment!r} has no spending limit")

    def limit(self, experiment: str) -> ExperimentCeiling | None:
        return self._record(
            ExperimentCeiling,
            "SELECT experiment,max_usd,set_at FROM limits WHERE experiment=%s",
            experiment,
        )

    def limits(self) -> tuple[ExperimentCeiling, ...]:
        return self._records(
            ExperimentCeiling, "SELECT experiment,max_usd,set_at FROM limits ORDER BY experiment"
        )

    def _lock_experiments(self, experiments: Sequence[str]) -> None:
        for experiment in sorted(set(experiments)):
            self._db.execute(
                "SELECT pg_advisory_xact_lock(hashtext('etude:limit:' || %s))", (experiment,)
            )

    def _save_launch(self, launch: Launch) -> None:
        self._db.execute(
            """INSERT INTO launches(id,body) VALUES (%s,%s)
               ON CONFLICT(id) DO UPDATE SET body=excluded.body""",
            (launch.id, _json(launch)),
        )

    def claim_launch(
        self,
        launch: Launch,
        clock: Callable[[], datetime],
        check: Callable[[Sequence[LaunchRequest], datetime], None],
        *,
        require_ceiling: str | None = None,
    ) -> Launch:
        refused: LauncherError | None = None
        with self._db.transaction():
            experiments = [req.experiment for req in launch.requests if req.experiment is not None]
            self._lock_experiments(experiments)
            # An address can be reserved before its run row exists.
            for run in sorted({req.run for req in launch.requests}):
                self._db.execute(
                    "SELECT pg_advisory_xact_lock(hashtext('etude:run:' || %s))", (run,)
                )
            now = clock()
            for request in launch.requests:
                if (
                    request.resume_version is None
                    and self._db.execute(
                        "SELECT FROM launcher_runs WHERE id=%s", (request.run,)
                    ).fetchone()
                    is not None
                ):
                    raise LauncherError(f"run {request.run!r} already admitted")
                previous = self._db.execute(
                    f"""SELECT l.id FROM launch_runs r JOIN launches l ON l.id=r.launch
                        WHERE r.run=%s AND (({_PENDING} AND {_EXPIRY}>%s) OR {_HAS_RENTAL})
                        LIMIT 1""",
                    (request.run, now),
                ).fetchone()
                if previous is not None:
                    raise LauncherError(
                        f"run {request.run!r}: reconciling existing request {previous[0]}"
                    )
            try:
                if require_ceiling is not None:
                    require_spending_limit(require_ceiling, self.limit(require_ceiling))
                check(launch.requests, now)
            except LauncherError as error:
                refused = error
                self._record_admission_failure(launch, now, str(error))
            else:
                launch = self._renew_launch(launch, clock())
            with self._db.cursor() as cursor:
                cursor.executemany(
                    "INSERT INTO launch_runs(launch,run) VALUES (%s,%s)",
                    [(launch.id, req.run) for req in launch.requests],
                )
        if refused is not None:
            raise refused
        return launch

    def launch_evidence(self, identity: str) -> Launch:
        return self._require(
            self._body(Launch, "SELECT body FROM launches WHERE id=%s", identity),
            "launch",
            identity,
        )

    def _lock_launch(self, identity: str, state: str) -> Launch:
        launch = self._require(
            self._body(Launch, "SELECT body FROM launches WHERE id=%s FOR UPDATE", identity),
            "launch",
            identity,
        )
        if launch.state != state:
            raise LauncherError(
                f"launch {identity} already {launch.state}; inspect retained evidence"
            )
        return launch

    def launch_reserves(self, launch: Launch, at: datetime) -> bool:
        return launch.lease_live(at) or (
            launch.state != "admitted"
            and self._db.execute(
                f"SELECT FROM launches l WHERE l.id=%s AND {_HAS_RENTAL}", (launch.id,)
            ).fetchone()
            is not None
        )

    def _require_reservation(self, launch: Launch, at: datetime) -> None:
        if not self.launch_reserves(launch, at):
            raise LauncherError(f"launch {launch.id} reservation expired; prepare it again")

    def _renew_launch(self, launch: Launch, at: datetime) -> Launch:
        launch = launch.model_copy(update={"expires_at": at + _LEASE})
        self._save_launch(launch)
        return launch

    def _keep_launch(self, launch: Launch, at: datetime) -> None:
        if launch.lease_live(at):
            self._renew_launch(launch, at)
        else:
            self._require_reservation(launch, at)

    def _record_admission_failure(self, launch: Launch, at: datetime, message: str) -> None:
        self._save_launch(launch.model_copy(update={"state": "failed"}))
        self.retain_diagnostic(
            Diagnostic(
                id=uuid4().hex,
                observed_at=at,
                operation="admission",
                message=bounded(message),
                launch=launch.id,
            )
        )

    def finish_preparation(self, identity: str, clock: Callable[[], datetime]) -> Launch:
        with self._db.transaction():
            launch = self._lock_launch(identity, "preparing")
            now = clock()
            if launch.lease_live(now):
                return self._renew_launch(launch.model_copy(update={"state": "admitting"}), now)
            self._record_admission_failure(launch, now, "reservation expired")
        raise LauncherError(f"launch {identity} reservation expired; prepare it again")

    def renew_launch(
        self,
        identity: str,
        clock: Callable[[], datetime],
        *,
        state: Literal["preparing", "admitting"],
        requests: tuple[LaunchRequest, ...] | None = None,
    ) -> None:
        with self._db.transaction():
            launch = self._lock_launch(identity, state)
            if requests is not None:
                launch = launch.model_copy(update={"requests": requests})
            self._keep_launch(launch, clock())

    def fail_launch(self, identity: str, *, expected: Literal["preparing", "admitting"]) -> None:
        with self._db.transaction():
            launch = self._require(
                self._body(Launch, "SELECT body FROM launches WHERE id=%s FOR UPDATE", identity),
                "launch",
                identity,
            )
            if launch.state == "failed":
                return
            if launch.state != expected:
                raise LauncherError(f"launch {identity} already {launch.state}")
            self._save_launch(launch.model_copy(update={"state": "failed"}))

    def expire_launches(self, clock: Callable[[], datetime]) -> None:
        with self._db.transaction():
            now = clock()
            rows = self._db.execute(
                f"""SELECT l.body FROM launches l WHERE {_PENDING}
                    AND ({_EXPIRY} IS NULL OR {_EXPIRY}<=%s) AND NOT {_HAS_RENTAL}
                    ORDER BY l.id FOR UPDATE SKIP LOCKED""",
                (now,),
            ).fetchall()
            for (body,) in rows:
                self._record_admission_failure(
                    Launch.model_validate(body), now, "reservation expired"
                )

    def reservations(self, experiment: str, at: datetime) -> tuple[LaunchRequest, ...]:
        return tuple(
            LaunchRequest.model_validate(body)
            for (body,) in self._db.execute(
                f"""WITH live AS (
                    SELECT l.id FROM launches l WHERE {_PENDING} AND {_EXPIRY}>%s
                    UNION
                    SELECT l.id FROM sessions w JOIN machines m ON m.name=w.machine
                    JOIN launch_sessions s ON s.session=w.id JOIN launches l ON l.id=s.launch
                    WHERE {_ACQUIRED}
                )
                SELECT req.body FROM live JOIN launches l ON l.id=live.id
                CROSS JOIN LATERAL jsonb_array_elements(l.body -> 'requests') req(body)
                WHERE req.body ->> 'experiment'=%s""",
                (at, experiment),
            )
        )

    def launches(self, run: str) -> tuple[Launch, ...]:
        return tuple(
            Launch.model_validate(body)
            for (body,) in self._db.execute(
                """SELECT l.body FROM launches l JOIN launch_runs r ON l.id=r.launch
                   WHERE r.run=%s ORDER BY (l.body ->> 'created_at')::timestamptz,l.id""",
                (run,),
            )
        )

    def link_launch(self, launch: str, session: str, *, acquired: bool = False) -> None:
        self._db.execute(
            """INSERT INTO launch_sessions(launch,session,acquired) VALUES (%s,%s,%s)
               ON CONFLICT(launch,session) DO NOTHING""",
            (launch, session, acquired),
        )

    def launch_sessions(self, launch: str) -> tuple[Session, ...]:
        return self._records(
            Session,
            f"{_SESSIONS} JOIN launch_sessions l ON l.session=w.id WHERE l.launch=%s ORDER BY w.seq",
            launch,
        )

    def launch(
        self,
        runs: Sequence[RunRecord],
        attempts: Sequence[RunAttempt] = (),
        *,
        launch: str,
        clock: Callable[[], datetime],
        declaration: ExperimentCapture | None = None,
        source_archive: bytes | None = None,
    ) -> None:
        with self._db.transaction():
            for supply in sorted({self.session(attempt.session).supply for attempt in attempts}):
                self.check_lock(supply)
            self._lock_experiments([run.experiment for run in runs])
            evidence = self._lock_launch(launch, "admitting")
            self._require_reservation(evidence, clock())
            resuming = {req.run for req in evidence.requests if req.resume_version is not None}
            archive = None if source_archive is None else self._stage_source_archive(source_archive)
            for run in runs:
                if run.id in resuming:
                    self._resume_run(run, archive)
                else:
                    self._insert_run(run, archive)
            self._place(attempts)
            if declaration is not None:
                self.retain_experiment(declaration)
            self._save_launch(evidence.model_copy(update={"state": "admitted"}))

    def _insert_run(self, run: RunRecord, archive: str | None) -> None:
        submission = run.launch
        if self._owner is None or run.uid is None or submission.created_at is None:
            raise LauncherError(f"run {run.id!r} needs an owner, UID and admission timestamp")
        self._db.execute(
            """INSERT INTO runs(uid,address,experiment,owner,attempt_state) VALUES (%s,%s,%s,%s,'queued')""",
            (run.uid, run.id, run.experiment, self._owner),
        )
        self._db.execute(
            """INSERT INTO launcher_runs(id,run_uid,job,spec,seed,pool,rent,created_at,autorun,
                   queued,params,source,smoke,source_archive_sha256)
               VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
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
                submission.queued,
                Jsonb(submission.params),
                _json(submission.source),
                _json(submission.smoke),
                archive,
            ),
        )

    def _resume_run(self, run: RunRecord, archive: str | None) -> None:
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
            source_archive_sha256=archive,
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
            filters.append(
                f"({_OPEN_ATTEMPT} OR ({_WAITING} AND {_TRIES} < (r.spec ->> 'max_attempts')::bigint))"
            )
            args.extend((sorted(RETRYABLE), list(TRY_EXEMPT)))
        where = " WHERE " + " AND ".join(filters) if filters else ""
        return self._records(RunRecord, f"{_RUNS}{where} ORDER BY r.seq", *args)

    def waiting(self, supply: str) -> tuple[RunRecord, ...]:
        return self._records(
            RunRecord,
            f"""{_RUNS} WHERE (r.pool=%s OR r.rent=%s) AND {_WAITING}
                        AND {_TRIES} < (r.spec ->> 'max_attempts')::bigint ORDER BY r.seq""",
            supply,
            supply,
            sorted(RETRYABLE),
            list(TRY_EXEMPT),
        )

    def plan(
        self,
        session: Session,
        attempts: Sequence[RunAttempt] = (),
        rented: Machine | None = None,
        rental: Rental | None = None,
        *,
        launch: str | None = None,
    ) -> None:
        """Make the session identity durable before a claim can reach a provider."""
        with self._db.transaction():
            now = self.check_lock(session.supply)
            if launch is not None:
                self._keep_launch(self._lock_launch(launch, "admitting"), now)
            if self.machine_busy(session.machine):
                raise Stale(f"machine {session.machine!r} still has a run on it")
            if rented is None:
                if self.pool(session.supply).off:
                    raise Stale(f"pool {session.supply!r} is turned off")
            else:
                limit = self.ondemand(session.supply).max_machines
                manual = rental is not None and rental.kept and limit == 0
                if not manual and len(self.unsettled_sessions(supply=session.supply)) >= limit:
                    raise Stale(f"on-demand {session.supply!r} is at its machine limit")
                self.add_machine(rented)
            inserted = self._db.execute(
                """INSERT INTO sessions(id,machine,planned_at,autorun)
                   VALUES (%s,%s,%s,%s) ON CONFLICT (machine)
                   WHERE ended_at IS NULL AND refused_at IS NULL DO NOTHING""",
                (session.id, session.machine, session.planned_at, session.autorun),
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
            if launch is not None:
                self.link_launch(launch, session.id, acquired=True)
            self._place(attempts)

    def place(self, session: Session, attempts: Sequence[RunAttempt]) -> None:
        with self._db.transaction():
            self.check_lock(session.supply)
            self._change("sessions", session.id, session.version)
            self._place(attempts)

    def _place(self, attempts: Sequence[RunAttempt]) -> None:
        # Pool and rental leases are independent, but a run may target both.
        for run in sorted({attempt.run for attempt in attempts}):
            row = self._db.execute(
                "SELECT cancel_requested_at FROM launcher_runs WHERE id=%s FOR UPDATE", (run,)
            ).fetchone()
            if row is None or row[0] is not None:
                raise Stale(f"run {run!r} no longer takes attempts")
        for attempt in attempts:
            slots = self._db.execute(
                """SELECT coalesce(p.slots, (o.body ->> 'slots')::integer)
                   FROM machines m LEFT JOIN pools p ON p.name=m.pool
                   LEFT JOIN ondemands o ON o.name=m.ondemand WHERE m.name=%s""",
                (attempt.machine,),
            ).fetchone()
            if slots is None or slots[0] is None or self.open_attempts(attempt.machine) >= slots[0]:
                raise Stale(f"machine {attempt.machine!r} has no free slot")
            try:
                self._db.execute(
                    """INSERT INTO launcher_attempts(id,run,session,machine,number,position,
                           limit_seconds,limit_kind,planned_at,added)
                       VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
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

    def record_bill(self, session: Session, usd: Decimal, through: datetime) -> None:
        with self._db.transaction():
            self._change("sessions", session.id, session.version)
            self._db.execute(
                "UPDATE rentals SET billed_usd=%s,billed_through=%s WHERE machine=%s",
                (usd, through, session.machine),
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
        return self.open_attempts(machine) > 0

    def open_attempts(self, machine: str) -> int:
        row = self._db.execute(
            "SELECT count(*) FROM launcher_attempts WHERE machine=%s AND outcome IS NULL",
            (machine,),
        ).fetchone()
        assert row is not None
        return int(row[0])

    def sessions(self) -> tuple[Session, ...]:
        return self._records(Session, f"{_SESSIONS} ORDER BY w.seq")

    def finishing_sessions(
        self, runs: Sequence[str] = (), *, supply: str | None = None
    ) -> tuple[Session, ...]:
        selection = ["w.finish_requested_at IS NOT NULL", "w.ended_at IS NULL"]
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
        self._change("sessions", session.id, session.version, refused_at=at, refusal=reason)

    def record_finish(self, session: Session, at: datetime) -> None:
        self._change("sessions", session.id, session.version, finish_requested_at=at)

    def confirm_ended(self, session: Session, at: datetime) -> None:
        self._change("sessions", session.id, session.version, ended_at=at)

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

    def finish(
        self,
        attempt: RunAttempt,
        at: datetime,
        outcome: Outcome,
        *,
        cause: Cause | None = None,
        clocks: dict[str, float] | None = None,
        outputs: Sequence[Output] = (),
        exit_code: int | None = None,
        prepared: Prepared | None = None,
        tally: Tally | None = None,
        writers: tuple[RunWriter, ...] = (),
    ) -> None:
        self._change(
            "launcher_attempts",
            attempt.id,
            attempt.version,
            finished_at=at,
            outcome=outcome,
            cause=cause,
            clocks=Jsonb(clocks or {}),
            outputs=Jsonb([output.model_dump(mode="json") for output in outputs]),
            exit_code=exit_code,
            prepared=_json(prepared),
            tally=_json(tally),
            writers=_writers(attempt, writers),
        )

    def session_storage(self, session: Session) -> str | None:
        machine = self.machine(session.machine)
        return (
            self.ondemand(session.supply).storage if machine.kind == "rented" else machine.storage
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
        return (
            self._db.execute(
                """INSERT INTO launcher_experiment_declarations(experiment,declared_at,body)
               VALUES (%s,%s,%s)
               ON CONFLICT(experiment) DO UPDATE SET declared_at=excluded.declared_at,
                   body=excluded.body,pushed_at=NULL
               WHERE launcher_experiment_declarations.declared_at < excluded.declared_at""",
                (declaration.experiment, declaration.declared_at, declaration.body),
            ).rowcount
            == 1
        )

    def pending_experiment(self, *, after: str) -> ExperimentCapture | None:
        return self._record(
            ExperimentCapture,
            """SELECT experiment,declared_at,body FROM launcher_experiment_declarations
               WHERE pushed_at IS NULL AND experiment>%s ORDER BY experiment LIMIT 1""",
            after,
        )

    def mark_experiment_pushed(self, declaration: ExperimentCapture, at: datetime) -> None:
        self._db.execute(
            """UPDATE launcher_experiment_declarations SET pushed_at=%s
               WHERE experiment=%s AND declared_at=%s AND pushed_at IS NULL""",
            (at, declaration.experiment, declaration.declared_at),
        )

    def retain_transfer_json(self, raw: str) -> None:
        self.retain_transfer(Transfer.model_validate_json(raw))

    def retain_transfer(self, event: Transfer) -> None:
        self._db.execute(
            """INSERT INTO transfers(id,observed_at,body) VALUES (%s,%s,%s)
               ON CONFLICT(id) DO NOTHING""",
            (
                event.id,
                event.observed_at,
                Jsonb(event.model_dump(mode="json", exclude={"id", "observed_at"})),
            ),
        )

    def transfers(self) -> tuple[Transfer, ...]:
        return tuple(
            Transfer.model_validate({**body, "id": identity, "observed_at": at})
            for identity, at, body in self._db.execute(
                "SELECT id,observed_at,body FROM transfers ORDER BY observed_at,id"
            )
        )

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
            "INSERT INTO diagnostics(id,body) VALUES (%s,%s) ON CONFLICT(id) DO NOTHING",
            (diagnostic.id, _json(diagnostic)),
        )

    def diagnostics(self) -> tuple[Diagnostic, ...]:
        return tuple(
            Diagnostic.model_validate(body)
            for (body,) in self._db.execute(
                "SELECT body FROM diagnostics ORDER BY (body ->> 'observed_at')::timestamptz,id"
            )
        )

    def retain_log(self, stream: LogStream) -> None:
        self._db.execute(
            """INSERT INTO log_streams(id,body) VALUES (%s,%s)
               ON CONFLICT(id) DO UPDATE SET body=excluded.body""",
            (stream.id, _json(stream)),
        )

    def log(self, identity: str) -> LogStream | None:
        return self._body(LogStream, "SELECT body FROM log_streams WHERE id=%s", identity)

    def _stage_source_archive(self, body: bytes) -> str:
        digest = sha256(body).hexdigest()
        self._db.execute(
            "INSERT INTO source_archives(sha256,body) VALUES (%s,%s) ON CONFLICT(sha256) DO NOTHING",
            (digest, body),
        )
        return digest

    def pending_source_archive(self, run: str, storage: str, key: str) -> bytes | None:
        row = self._db.execute(
            """SELECT a.body FROM launcher_runs r JOIN source_archives a ON a.sha256=r.source_archive_sha256
               WHERE r.id=%s AND NOT EXISTS (
                   SELECT FROM source_uploads u WHERE u.sha256=a.sha256 AND u.storage=%s AND u.key=%s
               )""",
            (run, storage, key),
        ).fetchone()
        return None if row is None else bytes(row[0])

    def record_source_upload(self, digest: str, storage: str, key: str, at: datetime) -> None:
        self._db.execute(
            """INSERT INTO source_uploads(sha256,storage,key,uploaded_at) VALUES (%s,%s,%s,%s)
               ON CONFLICT(sha256,storage,key) DO NOTHING""",
            (digest, storage, key, at),
        )

    def request_terminate(self, machine: str, at: datetime) -> None:
        """Retain a termination ask. The provisioner owns provider confirmation."""
        with self._db.transaction():
            session = self.rented_session(machine)
            self._db.execute(
                """UPDATE sessions SET terminate_requested_at=%s,version=version+1 WHERE id=%s
                   AND ended_at IS NULL AND refused_at IS NULL AND terminate_requested_at IS NULL""",
                (at, session.id),
            )

    def record_ondemand_offer(self, demand: OnDemand, offer: Offer, at: datetime) -> bool:
        """Discard a quote if configuration changed while the provider was answering."""
        return (
            self._db.execute(
                """UPDATE ondemands SET offer=%s,offer_observed_at=%s WHERE name=%s AND body=%s
                   AND (offer_observed_at IS NULL OR offer_observed_at<%s)""",
                (_json(offer), at, demand.name, _json(demand), at),
            ).rowcount
            == 1
        )

    def record_provisioner_heartbeat(self, at: datetime) -> None:
        self._db.execute(
            """INSERT INTO launcher_settings(name,value) VALUES ('provisioner_last_pass_at',%s)
               ON CONFLICT(name) DO UPDATE SET value=excluded.value
               WHERE launcher_settings.value::timestamptz<excluded.value::timestamptz""",
            (at.astimezone(UTC).isoformat(),),
        )
