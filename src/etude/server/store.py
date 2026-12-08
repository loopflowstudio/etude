"""Postgres owns accepted evidence and independently versioned charts for the Etude Server.

Ingest serializes on a run row. Projection reads a committed run snapshot without
holding that lock, then publishes only if its revision still names that evidence.
"""

from __future__ import annotations

import sys
import time
from collections import defaultdict
from collections.abc import Iterator, Mapping
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager
from dataclasses import dataclass
from datetime import datetime
from hashlib import sha256
from itertools import groupby
from pathlib import Path
from threading import Lock
from types import MappingProxyType
from typing import Literal, Self
from urllib.parse import quote

from psycopg import Connection
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb
from psycopg_pool import ConnectionPool
from pydantic import JsonValue

from etude.block_file import BlockFile, parse
from etude.carriage import EVAL_BLOCK_PACK, OUTCOME_FILES, immutable
from etude.checkpoints import CheckpointRecord
from etude.deadline import remaining
from etude.errors import EtudeError, explain
from etude.eval.block import Block
from etude.eval.records import Environment, TournamentRun, find_line_experiments
from etude.experiment_declaration import ExperimentDeclaration
from etude.identity import resume_conflicts, run_address
from etude.launch.schemas import (
    MachineHeartbeat,
    MachineReply,
    ReportCatalog,
    ReportCatalogEntry,
)
from etude.page import DEFAULT_REPORT, build_page, run_chart_data
from etude.push import (
    CLOCK_SKEW_SECONDS,
    AttemptGrant,
    AttemptObservation,
    ControlGrant,
    ExperimentGrant,
    IssuerKey,
    MachineCredential,
    MachineGrant,
    MachineJoinRequest,
    evaluation_table,
    member_folder,
    split_run_key,
)
from etude.records import BUILT_IN_NAMES, RunOutcome, RunRecord, RunWriter
from etude.report import Report, ReportTier, normalize_report_tier, resolve_report_authorship
from etude.run import DeclarationCache, LocatedRun, RunListing
from etude.server.control import (
    PLACEMENT_WAITS_SQL,
    RETRY_CAUSES,
    RUN_PLACEMENT_COLUMNS,
    RUN_PLACEMENT_JOIN,
    PostgresLauncherStore,
    attempt_summary,
    begin_attempt,
    store_declaration,
)
from etude.server.journal import open_outbox
from etude.server.keys import (
    EncryptionKeyring,
    Issuer,
    IssuerKeys,
    configured_encryption_keyring,
    read_issuers,
    read_join_token,
    redeem_join_token,
)
from etude.server.machines import MachineRow, read_machines
from etude.server.postgres import ServerDatabase, connection_string, server_database
from etude.server.projection import (
    ACTIVE_RUN,
    SILENT,
    AttemptProgress,
    RunDetail,
    RunRow,
    checkpoint_table,
    mean_pace,
    panel_definition,
)
from etude.server.reports import (
    ReportBuilds,
    ReportCard,
    ReportSummary,
    render_report,
    stale_report,
)
from etude.server.schema import check
from etude.server.sources import open_source_bucket, read_source
from etude.storage import ObjectVersion
from etude.storage_timeout import StorageUnavailable
from etude.train.block import decode
from etude.train.read import read_located
from etude.train.records import RowTable

# Unknown key ids trigger a refresh at most this often.
_KEY_REFRESH_SECONDS = 5.0

type _ProjectionScope = Literal["run", "experiment", "report"]


@dataclass(frozen=True)
class _FileBody:
    """Read a large immutable file after releasing the report snapshot."""

    pool: ConnectionPool
    run_uid: str
    key: str
    digest: str

    def read(self) -> bytes:
        with self.pool.connection() as db:
            row = db.execute(
                "SELECT body FROM run_files WHERE run_uid=%s AND key=%s AND sha256=%s",
                (self.run_uid, self.key, self.digest),
            ).fetchone()
        if row is None:
            raise StorageUnavailable(f"{self.run_uid}/{self.key}: report file missing")
        return bytes(row[0])


@dataclass(frozen=True)
class _Evidence:
    version: ObjectVersion
    value: bytes | _FileBody


class EvidenceSnapshot:
    """Snapshot bytes and locators, with independent reads for immutable files."""

    name = "Etude Server"

    def __init__(self, db: Connection, scope: str, entries: dict[str, _Evidence]) -> None:
        self._entries: Mapping[str, _Evidence] = MappingProxyType(entries)
        info = db.info
        location = sha256(f"{info.host}/{info.port}/{info.dbname}".encode()).hexdigest()[:20]
        self._uri = f"etude-server://{location}/{scope}/"

    def versions(self, prefix: str) -> dict[str, str]:
        return {
            key: entry.version for key, entry in self._entries.items() if key.startswith(prefix)
        }

    def keys(self, prefix: str) -> list[str]:
        return sorted(self.versions(prefix))

    def _entry(self, key: str) -> _Evidence:
        try:
            return self._entries[key]
        except KeyError:
            raise FileNotFoundError(key) from None

    def get(self, key: str) -> bytes:
        value = self._entry(key).value
        return value.read() if isinstance(value, _FileBody) else value

    def get_range(self, key: str, start: int, length: int) -> bytes:
        return self.get(key)[start : start + length]

    def uri(self, key: str) -> str:
        return self._uri + key

    def put(self, key: str, data: bytes) -> None:
        raise TypeError("server evidence is read-only")

    def put_file(self, key: str, path: Path) -> None:
        raise TypeError("server evidence is read-only")

    def delete(self, key: str) -> bool:
        raise TypeError("server evidence is read-only")


def _file(digest: str, at: datetime, body: bytes) -> _Evidence:
    return _Evidence(ObjectVersion(digest, at), body)


def _report_files(
    db: Connection, pool: ConnectionPool, experiments: set[str], *, lines_only: bool
) -> dict[str, dict[str, _Evidence]]:
    # Relative seats only need learner provenance and checkpoint metadata.
    keys = (
        "AND kind IS DISTINCT FROM 'evaluation' AND "
        "(key IN ('run.json','outcome.json') OR starts_with(key,'checkpoints/') "
        r"OR key ~ '^metrics/[0-9a-f]{12}\.json$')"
        if lines_only
        else ""
    )
    files: dict[str, dict[str, _Evidence]] = {}
    for uid, key, digest, at, body in db.execute(
        f"""SELECT uid,key,sha256,modified_at,
                   CASE WHEN NOT starts_with(key,'artifacts/') AND right(key,8)<>'.parquet'
                        THEN body END
            FROM runs JOIN run_files ON run_files.run_uid=runs.uid
            WHERE experiment=ANY(%s) AND job IS NOT NULL {keys}""",
        (sorted(experiments),),
    ):
        files.setdefault(uid, {})[key] = (
            _file(digest, at, body)
            if body is not None
            else _Evidence(ObjectVersion(digest, at), _FileBody(pool, uid, key, digest))
        )
    return files


def _report_listing(
    db: Connection, experiment: str, files: dict[str, dict[str, _Evidence]]
) -> RunListing:
    entries: dict[str, _Evidence] = {}
    declarations: DeclarationCache = {}
    folders: dict[str, list[str]] = defaultdict(list)
    for uid, evidence in sorted(files.items()):
        if (declaration := evidence.get("run.json")) is None:
            continue
        assert isinstance(declaration.value, bytes)
        record = RunRecord.model_validate_json(declaration.value)
        root = uid + "/"
        folders[uid].append(root)
        projected = record.model_copy(update={"uid": uid})
        if projected != record:
            body = projected.model_dump_json().encode()
            assert declaration.version.modified is not None
            declaration = _file(sha256(body).hexdigest(), declaration.version.modified, body)
        declarations[root + "run.json"] = declaration.version, projected
        members = {member for member in record.members or () if member + "/run.json" in evidence}
        for member in sorted(members):
            member_file = evidence[member + "/run.json"]
            member_body = member_file.value
            assert isinstance(member_body, bytes)
            nested = RunRecord.model_validate_json(member_body)
            folder = root + member + "/"
            # A member is its parent's: another group's declaration may name the same UID,
            # so identity comes from the authorized parent UID and the member's path.
            identity = sha256(folder.encode()).hexdigest()[:32]
            folders[identity].append(folder)
            declarations[folder + "run.json"] = (
                member_file.version,
                nested.model_copy(update={"uid": identity}),
            )
        for key, entry in evidence.items():
            member, _ = split_run_key(key)
            if not member or member in members:
                entries[root + key] = entry
        entries[root + "run.json"] = declaration
    storage = EvidenceSnapshot(db, f"reports/{experiment}", entries)
    return RunListing(
        storage, storage.versions(""), folders=dict(folders), known=declarations, partial=True
    )


@dataclass(frozen=True)
class _ReportEvidence:
    listing: RunListing
    experiments: tuple[str, ...]
    revisions: dict[str, int]


def _report_evidence(
    db: Connection, pool: ConnectionPool, experiment: str, full: set[str], extra_lines: set[str]
) -> _ReportEvidence:
    files = _report_files(db, pool, full, lines_only=False)
    tournaments = (
        TournamentRun.model_validate_json(entry.value)
        for run in files.values()
        for key, entry in run.items()
        if key.rsplit("/", 1)[-1] == "tournament.json" and isinstance(entry.value, bytes)
    )
    lines = (find_line_experiments(tournaments) | extra_lines) - full
    if lines:
        files.update(_report_files(db, pool, lines, lines_only=True))
    experiments = tuple(sorted(full | lines))
    revisions: dict[str, int] = dict(
        db.execute(
            """SELECT uid,accepted_rev FROM runs
           WHERE experiment=ANY(%s) AND accepted_rev>0""",
            (list(experiments),),
        )
    )
    return _ReportEvidence(_report_listing(db, experiment, files), experiments, revisions)


def _register_attempt(
    db: Connection, grant: AttemptGrant, owner: str
) -> tuple[int, str | None, bool]:
    """Lock the run and register its attempt. Report whether its chart needs redrawing."""
    uid, signed = grant.run_uid, grant.attempt_number
    db.execute(
        """INSERT INTO runs(uid,address,experiment,owner)
           VALUES (%s,%s,%s,%s) ON CONFLICT DO NOTHING""",
        (uid, grant.run, grant.experiment, owner),
    )
    row: tuple[int, str | None, str, str] | None = db.execute(
        "SELECT latest_attempt_number,kind,address,owner FROM runs WHERE uid=%s FOR UPDATE",
        (uid,),
    ).fetchone()
    assert row is not None
    latest, kind, address, bound = row
    if address != grant.run:
        raise EtudeError("run_address_mismatch", 422)
    if bound != owner:
        raise EtudeError("run_owner_mismatch", 403)
    if signed is not None and signed < latest:
        raise EtudeError("superseded_attempt", 409)
    known = db.execute(
        """SELECT number,attempt_id FROM attempts WHERE run_uid=%s
           AND (number=%s OR attempt_id=%s)""",
        (uid, signed, grant.attempt),
    ).fetchall()
    if known:
        number, attempt = known[0]
        if len(known) != 1 or attempt != grant.attempt or (signed is not None and number != signed):
            raise EtudeError("server_attempt_conflict", 409)
        if number < latest:
            raise EtudeError("superseded_attempt", 409)
        return number, kind, False
    number = signed if signed is not None else latest + 1
    return number, kind, begin_attempt(db, uid, number, grant.attempt)


@dataclass(frozen=True)
class _FileReceipt:
    digest: str
    body: bytes | None

    @classmethod
    def read(
        cls, db: Connection, uid: str, keys: set[str], *, bodies: set[str]
    ) -> dict[str, _FileReceipt]:
        # Read metadata and prerequisites together. Only declarations need decoding.
        return {
            name: cls(digest, data)
            for name, digest, data in db.execute(
                """SELECT key,sha256,
                          CASE WHEN key=ANY(%s) THEN body END
                   FROM run_files WHERE run_uid=%s AND key=ANY(%s)""",
                (sorted(bodies), uid, sorted(keys | bodies)),
            )
        }


@dataclass(frozen=True, kw_only=True)
class _RunFile:
    """Facts established by the portable parser before taking the run's write lock."""

    key: str
    member: str
    record: RunRecord | None
    block: BlockFile | None
    tables: frozenset[str]
    evaluation: bool

    def check_member(self, receipts: dict[str, _FileReceipt]) -> None:
        if not self.member:
            return
        root = receipts.get("run.json")
        if root is None:
            raise EtudeError("server_block_prerequisites_pending", 409)
        assert root.body is not None
        declaration = RunRecord.model_validate_json(root.body)
        if self.member not in (declaration.members or ()):
            raise EtudeError("undeclared_server_member", 409)
        if self.record and self.record.experiment != declaration.experiment:
            raise EtudeError("server_member_experiment_mismatch", 422)

    @classmethod
    def read(cls, grant: AttemptGrant, key: str, digest: str, body: bytes) -> _RunFile:
        member, name = split_run_key(key)
        block = parse(name)
        tables: set[str] = set()
        evaluation = name.startswith("blocks/")
        record = None
        if block:
            try:
                columns = decode(body)
            except (KeyError, OverflowError, IndexError, ValueError):
                raise EtudeError("invalid_metric_block", 422) from None
            if (
                (columns.writer, columns.first, columns.last)
                != (block.writer, block.first, block.last)
                or block.first > block.last
                or block.level > 2**31 - 1
            ):
                raise EtudeError("metric_block_name_mismatch", 422)
        elif name == "run.json":
            record = RunRecord.model_validate_json(body)
            if (
                run_address(record.id, record.experiment) != (member or grant.run)
                or any(not member_folder(m) for m in record.members or ())
                or (member and (record.members is not None or record.kind != "evaluation"))
            ):
                raise EtudeError("run_address_mismatch", 422)
            if not member and record.uid is not None and record.uid != grant.run_uid:
                raise EtudeError("server_run_uid_mismatch", 422)
        elif name.startswith("checkpoints/"):
            CheckpointRecord.model_validate_json(body)
        elif name == "outcome.json":
            RunOutcome.model_validate_json(body)
        elif name.startswith("artifacts/"):
            if name != f"artifacts/{digest}.json":
                raise EtudeError("server_artifact_digest_mismatch", 422)
            RowTable.model_validate_json(body)
        elif name == "environment.json":
            Environment.model_validate_json(body)
        elif name == "tournament.json":
            TournamentRun.model_validate_json(body, context={"experiment": grant.experiment})
        elif name.endswith("/block.json"):
            index = Block.model_validate_json(body, context={"experiment": grant.experiment})
            if name != f"blocks/{index.name}/block.json":
                raise EtudeError("server_block_name_mismatch", 422)
            folder = key.rsplit("/", 1)[0]
            for file in index.files:
                if file != EVAL_BLOCK_PACK:
                    if not evaluation_table(f"blocks/{index.name}/{file}"):
                        raise EtudeError("invalid_server_file", 422)
                    tables.add(f"{folder}/{file}")
        elif not evaluation:
            writer = RunWriter.model_validate_json(body)
            if name != f"metrics/{writer.writer}.json":
                raise EtudeError("writer_record_name_mismatch", 422)
        return cls(
            key=key,
            member=member,
            record=record,
            block=block,
            tables=frozenset(tables),
            evaluation=evaluation,
        )

    def receipt(self, db: Connection, uid: str, kind: str | None) -> _FileReceipt | None:
        """Check the current declaration, membership and dependencies under the run lock."""
        required = set(self.tables)
        if self.evaluation:
            folder = self.member + "/" if self.member else ""
            required.update(("run.json", folder + "environment.json"))
            if self.member:
                required.add(folder + "run.json")
        bodies = {self.key} if self.record is not None else set()
        if self.member:
            bodies.add("run.json")
        receipts = _FileReceipt.read(db, uid, required | {self.key}, bodies=bodies)
        self.check_member(receipts)
        if required - receipts.keys():
            raise EtudeError("server_block_prerequisites_pending", 409)
        if self.evaluation and not self.member and kind != "evaluation":
            raise EtudeError("server_block_requires_evaluation", 422)
        return receipts.get(self.key)


def _check_declaration(prior: RunRecord, record: RunRecord) -> None:
    """Check the scientific identity shared by the run's declarations."""
    if (
        (prior.uid is not None and record.uid is not None and prior.uid != record.uid)
        or prior.experiment != record.experiment
        or prior.kind != record.kind
        or prior.job != record.job
        or prior.members != record.members
        or prior.continues != record.continues
        or resume_conflicts(
            config=record.config_json,
            seed=record.seed,
            prior_config=prior.config_json,
            prior_seed=prior.seed,
        )
    ):
        raise EtudeError("server_declaration_conflict", 409)


class ServerStore:
    @classmethod
    @contextmanager
    def open(cls, url: str | None, *, read_only: bool = False) -> Iterator[Self]:
        """Close the pool and its workers before releasing the local postmaster."""
        keyring = None if read_only else configured_encryption_keyring(url)
        with server_database(url) as database, closing(cls(database, keyring)) as store:
            yield store

    def __init__(self, database: ServerDatabase, keyring: EncryptionKeyring | None) -> None:
        self.database = database
        self.read_only = keyring is None
        self._keyring = keyring
        self.pool: ConnectionPool[Connection] = ConnectionPool(
            connection_string(database.url), min_size=0, max_size=8, open=True
        )
        self._projector: ThreadPoolExecutor | None = (
            None
            if keyring is None
            else ThreadPoolExecutor(max_workers=1, thread_name_prefix="etude-server-panels")
        )
        self._reporter: ThreadPoolExecutor | None = (
            None
            if keyring is None
            else ThreadPoolExecutor(max_workers=1, thread_name_prefix="etude-server-reports")
        )
        self._projection_lock = Lock()
        self._pending_projections: set[tuple[_ProjectionScope, str]] = set()
        self._closed = False
        self._keys_unavailable = False
        self._reading_keys = Lock()
        try:
            with self.pool.connection() as db:
                check(db)
                self._keys = (
                    IssuerKeys({}, frozenset())
                    if self._keyring is None
                    else read_issuers(db, self._keyring)
                )
                self._keys_read_at = time.monotonic()
            self._reports = ReportBuilds()
            if self._projector is not None:
                self._projector.submit(self._reconcile_projections)
        except BaseException:
            self.close()
            raise

    def close(self) -> None:
        with self._projection_lock:
            self._closed = True
            self._pending_projections.clear()
        if self._projector is not None:
            self._projector.shutdown(cancel_futures=True)
        if self._reporter is not None:
            self._reporter.shutdown(cancel_futures=True)
        self.pool.close()

    def issuer_key(self, kid: str) -> IssuerKey | None:
        """An unwrapped issuer key, refreshing the cache at most once per interval.

        Unknown key ids cannot make unauthenticated traffic hold pool connections;
        a failed refresh makes cache misses unavailable for that interval.
        """
        if self._keyring is None:
            return None
        with self._reading_keys:
            if (
                kid not in self._keys.active
                and kid not in self._keys.revoked
                and (time.monotonic() - self._keys_read_at >= _KEY_REFRESH_SECONDS)
            ):
                self._keys_read_at = time.monotonic()
                try:
                    with self.pool.connection() as db:
                        keys = read_issuers(db, self._keyring)
                except Exception as error:
                    self._keys_unavailable = True
                    print(
                        f"Etude Server: issuer keys: {explain(error)}",
                        file=sys.stderr,
                        flush=True,
                    )
                else:
                    self._keys = keys
                    self._keys_unavailable = False
            if kid in self._keys.revoked:
                raise EtudeError("server_key_revoked", 401)
            issuer = self._keys.active.get(kid)
            if issuer is None and self._keys_unavailable:
                raise EtudeError("server_keys_unavailable", 503)
            return issuer.key if issuer else None

    def _authorize(
        self, db: Connection, kid: str, *, admin: bool = False, machine: str | None = None
    ) -> Issuer:
        # The cached scope was authenticated when unwrapped. Check revocation on every request.
        issuer = self._keys.active.get(kid)
        if issuer is None:
            raise EtudeError("server_key_revoked", 401)
        authority = db.execute(
            """SELECT m.name IS NOT NULL, (r.deadline>clock_timestamp()) IS NOT TRUE
               FROM issuer_keys k
               LEFT JOIN machines m ON m.name=%s AND m.kind='rented'
               LEFT JOIN rentals r ON r.machine=m.name
               WHERE k.key_id=%s AND k.revoked_at IS NULL""",
            (machine, kid),
        ).fetchone()
        if authority is None:
            raise EtudeError("server_key_revoked", 401)
        if machine is None:
            if issuer.role == "machine" or (admin and issuer.role != "admin"):
                raise EtudeError("server_key_role_refused", 403)
            return issuer
        rented, expired = authority
        if issuer.role == "admin":
            if rented:
                raise EtudeError("machine_name_in_use", 409)
        elif issuer.role != "machine":
            raise EtudeError("server_key_role_refused", 403)
        elif machine != issuer.machine_name:
            raise EtudeError("server_machine_scope_refused", 403)
        elif rented and expired:
            raise EtudeError("server_rental_expired", 401)
        return issuer

    @contextmanager
    def control(
        self, *, grant: ControlGrant | None, read: bool = False, admin: bool = False
    ) -> Iterator[PostgresLauncherStore]:
        """Keep one transaction for a signed call or an origin-checked browser ask."""
        with self.pool.connection(timeout=remaining()) as db:
            if read:
                db.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            if (seconds := remaining()) is not None:
                db.execute(
                    "SELECT set_config('statement_timeout', %s, true)",
                    (f"{max(1, int(seconds * 1000))}ms",),
                )
            issuer = self._authorize(db, grant.kid, admin=admin) if grant is not None else None
            yield PostgresLauncherStore(
                db,
                owner=issuer.owner if issuer is not None else None,
                own_runs_only=issuer is not None and issuer.role == "member",
            )
            remaining()

    def exchange_join_token(self, token: str, request: MachineJoinRequest) -> MachineCredential:
        if self._keyring is None:
            raise EtudeError("server_public_read_only", 403)
        with self.pool.connection() as db:
            issuer = redeem_join_token(db, self._keyring, token, request)
        # Publish only after commit, and serialize with refreshes of the issuer cache.
        with self._reading_keys:
            self._keys.active[issuer.key.kid] = issuer
        name = issuer.machine_name
        assert name is not None
        return MachineCredential(name=name, key=issuer.key.text())

    def check_join_token(self, token: str) -> None:
        """Authenticate a join refused before the request body is read."""
        with self.pool.connection(timeout=remaining()) as db:
            read_join_token(db, token)

    def check_grant(self, kid: str, *, admin: bool, machine: str | None) -> None:
        """Check live authority when a request is refused before entering its transaction."""
        with self.pool.connection(timeout=remaining()) as db:
            self._authorize(db, kid, admin=admin, machine=machine)

    def record_heartbeat(self, grant: MachineGrant, heartbeat: MachineHeartbeat) -> MachineReply:
        """Keep the host's inventory and session reports; answer with its open sessions."""
        telemetry = (
            Jsonb(heartbeat.telemetry.model_dump(mode="json", exclude_none=True))
            if heartbeat.telemetry is not None
            else None
        )
        with self.pool.connection() as db:
            # Lock the machine before checking revocation. A rejoin takes the same
            # lock before revoking old keys. An unauthorized upsert rolls back.
            saved = db.execute(
                """INSERT INTO machines (name, labels, hardware, telemetry, ended_at)
                   VALUES (%s, %s, %s, %s, CASE WHEN %s THEN now() END)
                   ON CONFLICT (name) DO UPDATE SET
                     labels=excluded.labels, hardware=excluded.hardware,
                     telemetry=excluded.telemetry, seen_at=excluded.seen_at,
                     ended_at=excluded.ended_at,
                     joined_at=CASE WHEN machines.ended_at IS NOT NULL AND excluded.ended_at IS NULL
                                    THEN excluded.joined_at ELSE machines.joined_at END
                   RETURNING kind""",
                (
                    grant.name,
                    list(heartbeat.labels),
                    Jsonb(heartbeat.hardware.model_dump(mode="json")),
                    telemetry,
                    heartbeat.ended,
                ),
            ).fetchone()
            self._authorize(db, grant.kid, machine=grant.name)
            assert saved is not None
            # The partial unique index bounds this to one open session per machine.
            # Leave a large unchanged outbox in TOAST rather than fetching or opening it.
            row = db.execute(
                """SELECT id, CASE WHEN outbox_sha256 IS NULL
                                    OR outbox_sha256 IS DISTINCT FROM (%s::jsonb ->> id)
                               THEN outbox END AS changed, outbox_sent_at IS NULL AS unsent,
                          outbox_sha256
                   FROM sessions WHERE machine=%s AND outbox IS NOT NULL
                     AND ended_at IS NULL AND refused_at IS NULL""",
                (
                    Jsonb({name: report.outbox for name, report in heartbeat.sessions.items()}),
                    grant.name,
                ),
            ).fetchone()
            if row is None:
                return MachineReply()
            session, sealed, unsent, digest = row
            report = heartbeat.sessions.get(session)
            closed = (
                saved[0] == "rented"
                and report is not None
                and report.ended_at is not None
                and not report.observation.alive
            )
            if closed:
                # Keep the final report but stop dispatch in this transaction.
                # The host must be free to finish its bootstrap log and delete
                # itself before the provisioner can confirm provider absence.
                reply = MachineReply()
            elif sealed is None:
                reply = MachineReply(unchanged=(session,))
            else:
                if self._keyring is None:
                    raise EtudeError("server_public_read_only", 403)
                reply = MachineReply(
                    sessions=(open_outbox(self._keyring, session, grant.name, sealed),),
                    digest=digest,
                )
            if report is not None:
                events = report.observation.transfers
                if events:
                    PostgresLauncherStore(db).retain_transfers(
                        events, session=session, machine=grant.name
                    )
                    report = report.model_copy(
                        update={
                            "observation": report.observation.model_copy(update={"transfers": ()})
                        }
                    )
                    reply = reply.model_copy(update={"usage_accepted": session})
                close_dispatch = ", outbox=NULL" if closed else ""
                db.execute(
                    f"""UPDATE sessions SET report=%s, reported_at=statement_timestamp()
                           {close_dispatch}
                       WHERE id=%s AND ended_at IS NULL AND refused_at IS NULL""",
                    (Jsonb(report.model_dump(mode="json")), session),
                )
            if unsent and sealed is not None and not closed:
                db.execute(
                    """UPDATE sessions SET outbox_sent_at=statement_timestamp()
                       WHERE id=%s AND outbox_sent_at IS NULL""",
                    (session,),
                )
        return reply

    def machine_source(self, grant: MachineGrant, digest: str) -> bytes:
        """A source archive, only for the machine holding an open attempt that runs it."""
        with self.pool.connection(timeout=remaining()) as db:
            self._authorize(db, grant.kid, machine=grant.name)
            allowed = (
                db.execute(
                    """SELECT FROM launcher_attempts t JOIN launcher_runs r ON r.id=t.run
                   WHERE t.machine=%s AND t.outcome IS NULL AND r.source_archive_sha256=%s
                   LIMIT 1""",
                    (grant.name, digest),
                ).fetchone()
                is not None
            )
            control = PostgresLauncherStore(db)
            if allowed and (body := control.staged_source_archive(digest)) is not None:
                return body
            locations = control.source_upload_locations(digest)
            if not allowed:
                inline = db.execute("SELECT FROM source_archives WHERE sha256=%s", (digest,))
                if locations or inline.fetchone() is not None:
                    raise EtudeError("server_machine_scope_refused", 403)
                raise EtudeError("source_not_found", 404)
        for storage in locations:
            body = read_source(open_source_bucket(storage), storage, digest)
            if body is not None:
                return body
        raise EtudeError("source_not_found", 404)

    @contextmanager
    def _attempt(self, grant: AttemptGrant) -> Iterator[tuple[Connection, int, str | None]]:
        with self.pool.connection() as db:
            owner = self._authorize(db, grant.kid).owner
            number, kind, pending = _register_attempt(db, grant, owner)
            yield db, number, kind
        if pending:
            self._queue_projection(grant.run_uid)

    def accept_observation(self, grant: AttemptGrant, observation: AttemptObservation) -> None:
        position = observation.console.position if observation.console else -1
        finished = observation.phase == "done"
        body = Jsonb(observation.model_dump(mode="json"))
        with self._attempt(grant) as (db, number, _):
            # Render headers on every tab without reading a retained console or job config.
            accepted = db.execute(
                """UPDATE attempts SET producer_seq=%s,console_position=%s,finished=%s,
                   summary=CASE WHEN controller_exit IS NULL THEN %s ELSE summary END,
                   observation=%s,observed_at=statement_timestamp()
                   WHERE run_uid=%s AND number=%s
                   AND producer_seq < %s AND console_position <= %s
                   AND ((NOT finished AND controller_exit IS NULL) OR %s)
                   RETURNING controller_exit IS NOT NULL""",
                (
                    observation.producer_seq,
                    position,
                    finished,
                    attempt_summary(number, observation),
                    body,
                    grant.run_uid,
                    number,
                    observation.producer_seq,
                    position,
                    finished,
                ),
            ).fetchone()
            if accepted is None:
                # A lost HTTP reply can replay the same snapshot. It was already counted as a push.
                replay = db.execute(
                    """SELECT 1 FROM attempts WHERE run_uid=%s AND number=%s
                       AND observation=%s""",
                    (grant.run_uid, number, body),
                ).fetchone()
                if replay:
                    return
                raise EtudeError("server_attempt_conflict", 409)
            if accepted[0]:
                return
            state = (
                "finished" if observation.outcome == "succeeded" else observation.outcome
            ) or observation.phase
            db.execute(
                """UPDATE runs SET last_push_at=now(),
                   last_progress_at=coalesce(now()-make_interval(secs => %s),last_progress_at),
                   attempt_state=%s,machine=%s,attempt_progress=%s
                   WHERE uid=%s""",
                (
                    observation.progress_idle_seconds,
                    state,
                    observation.context.machine,
                    AttemptProgress.of(observation).model_dump_json(),
                    grant.run_uid,
                ),
            )

    def accept_file(
        self, grant: AttemptGrant, key: str, digest: str, modified: datetime, body: bytes
    ) -> None:
        file = _RunFile.read(grant, key, digest, body)
        block = file.block
        uid = grant.run_uid
        with self._attempt(grant) as (db, _, kind):
            record = file.record
            old = file.receipt(db, uid, kind)
            if old is not None:
                if old.digest == digest:
                    return
                if record is not None:
                    assert old.body is not None
                    _check_declaration(RunRecord.model_validate_json(old.body), record)
                elif immutable(key):
                    raise EtudeError("server_evidence_conflict", 409)
            if block:
                cover = (
                    uid,
                    block.writer,
                    block.first,
                    block.last,
                    block.first,
                    block.last,
                    block.level,
                )
                # Same ordering as block_file.select: wider coverage, then higher level.
                if db.execute(
                    """SELECT 1 FROM run_files WHERE run_uid=%s AND writer=%s
                       AND seq_first<=%s AND seq_last>=%s
                       AND (seq_first<>%s OR seq_last<>%s OR level>=%s) LIMIT 1""",
                    cover,
                ).fetchone():
                    return
                db.execute(
                    """DELETE FROM run_files WHERE run_uid=%s AND writer=%s
                       AND seq_first>=%s AND seq_last<=%s""",
                    cover[:4],
                )
            db.execute(
                """
                INSERT INTO run_files(run_uid,key,sha256,body,modified_at,
                                      writer,seq_first,seq_last,level)
                VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)
                ON CONFLICT(run_uid,key) DO UPDATE SET sha256=excluded.sha256,body=excluded.body,
                    modified_at=excluded.modified_at
                """,
                (
                    uid,
                    key,
                    digest,
                    body,
                    modified,
                    block.writer if block else None,
                    block.first if block else None,
                    block.last if block else None,
                    block.level if block else None,
                ),
            )
            if record is not None and not file.member:
                kind = record.kind
                db.execute(
                    "UPDATE runs SET experiment=%s,job=%s,kind=%s WHERE uid=%s",
                    (
                        record.experiment or grant.run,
                        record.job_name or record.name,
                        kind,
                        uid,
                    ),
                )
            # Report freshness includes every file. An eval table, block index
            # or member file cannot change the run's own status projection.
            projects = not file.member and (
                key in ("run.json", *OUTCOME_FILES)
                or key.startswith("metrics/")
                or (kind != "evaluation" and key.startswith("checkpoints/"))
            )
            updated = db.execute(
                """UPDATE runs SET accepted_rev=accepted_rev+1,
                       projection_rev=projection_rev+%s,last_push_at=now()
                   WHERE uid=%s RETURNING experiment""",
                (int(projects), uid),
            ).fetchone()
            assert updated is not None
        if projects:
            self._queue_projection(uid)
        if file.evaluation and key.endswith("/block.json"):
            self._queue_projection(updated[0], scope="report")

    def _queue_projection(self, name: str, *, scope: _ProjectionScope = "run") -> None:
        with self._projection_lock:
            task = (scope, name)
            worker = self._reporter if scope == "report" else self._projector
            if self._closed or worker is None or task in self._pending_projections:
                return
            self._pending_projections.add(task)
            worker.submit(self._project_pending, scope, name)

    def _project_pending(self, scope: _ProjectionScope, name: str) -> None:
        with self._projection_lock:
            if self._closed:
                return
            # Evidence committed during this projection can queue one follow-up.
            self._pending_projections.remove((scope, name))
        try:
            if scope == "report":
                self._refresh_report(name)
            elif scope == "experiment":
                self._refresh_projections(name)
            else:
                self._project(name)
        except (Exception, SystemExit) as error:
            print(
                f"Etude Server: project {scope} {name}: {explain(error)}",
                file=sys.stderr,
                flush=True,
            )

    def accept_experiment(self, grant: ExperimentGrant, body: bytes) -> None:
        digest = sha256(body).hexdigest()
        if grant.sha256 != digest:
            raise EtudeError("server_experiment_grant_mismatch", 403)
        declaration = ExperimentDeclaration.model_validate_json(body)
        if grant.experiment != declaration.experiment:
            raise EtudeError("server_experiment_grant_mismatch", 403)
        if declaration.declared_at.timestamp() > time.time() + CLOCK_SKEW_SECONDS:
            raise EtudeError("server_experiment_declaration_in_future", 422)
        with self.pool.connection() as db:
            redraw = store_declaration(
                db, declaration, self._authorize(db, grant.kid).owner, digest
            )
        if redraw:
            self.redraw_experiment(declaration.experiment)

    def redraw_experiment(self, experiment: str) -> None:
        """Rebuild an experiment's index and report after its declaration changed."""
        self._queue_projection(experiment, scope="experiment")
        self._queue_projection(experiment, scope="report")

    @staticmethod
    def _panels(db: Connection, experiment: str) -> Report:
        row = db.execute(
            "SELECT report FROM experiments WHERE experiment=%s",
            (experiment,),
        ).fetchone()
        return Report.model_validate(row[0]) if row and row[0] is not None else DEFAULT_REPORT

    def _reconcile_projections(self) -> None:
        if self._closed:
            return
        try:
            self._refresh_projections()
        except (Exception, SystemExit) as error:
            print("Etude Server: " + explain(error), file=sys.stderr, flush=True)

    def _refresh_projections(self, experiment: str | None = None) -> None:
        # Find changed definitions from small summaries before reading any metric blocks.
        where = (
            "AND experiment=%s AND kind IS DISTINCT FROM 'evaluation'"
            if experiment is not None
            else ""
        )
        args: tuple[str, ...] = (experiment,) if experiment is not None else ()
        with self.pool.connection() as db:
            rows = db.execute(
                f"""SELECT uid,experiment,kind,panel_definition,projection_rev,
                           published_rev<projection_rev OR projection_error IS NOT NULL
                    FROM runs WHERE projection_rev>0 {where}
                    ORDER BY experiment,(kind='evaluation') IS TRUE""",
                args,
            ).fetchall()
        for (name, evaluation), siblings in groupby(
            rows, key=lambda row: (row[1], row[2] == "evaluation")
        ):
            if self._closed:
                return
            definition = None
            if not evaluation:
                with self.pool.connection() as db:
                    definition = panel_definition(self._panels(db, name))
            for uid, _, _, previous, revision, pending in siblings:
                if self._closed:
                    return
                if not pending and previous == definition:
                    continue
                # Fence concurrent projections and preserve a new ingest's ownership of its run.
                with self.pool.connection() as db:
                    row = db.execute(
                        """UPDATE runs SET projection_rev=projection_rev+1
                           WHERE uid=%s AND projection_rev=%s RETURNING projection_rev""",
                        (uid, revision),
                    ).fetchone()
                if row is not None:
                    self._project(uid, expected_revision=row[0])

    def _project(self, uid: str, *, expected_revision: int | None = None) -> None:
        """Publish the chart projection if it still describes the current evidence."""
        with self.snapshot() as view:
            rows = view.db.execute(
                """SELECT projection_rev,key,sha256,modified_at,body,experiment,kind
                   FROM runs LEFT JOIN run_files ON runs.uid=run_files.run_uid
                     AND (key=ANY(%s) OR key ~ '^metrics/[^/]+$'
                          OR (kind IS DISTINCT FROM 'evaluation' AND starts_with(key,'checkpoints/')))
                   WHERE runs.uid=%s AND published_rev<projection_rev
                     AND projection_rev=coalesce(%s,projection_rev)""",
                (["run.json", *OUTCOME_FILES], uid, expected_revision),
            ).fetchall()
            if not rows:
                return
            revision, _, _, _, _, experiment, kind = rows[0]
            files = {key: _file(digest, at, body) for _, key, digest, at, body, _, _ in rows if key}
            storage = EvidenceSnapshot(view.db, uid, files)
            report = DEFAULT_REPORT if kind == "evaluation" else self._panels(view.db, experiment)
        file_state = None
        try:
            record = RunRecord.model_validate_json(storage.get("run.json"))
            run = LocatedRun(
                name=record.name,
                file=record.model_copy(update={"uid": uid}),
                folders=("",),
                partial=True,
            )
            data = read_located(storage, run, storage.keys(""), whole_blocks=True)
            file_state = data.stored_state
            evaluation = record.kind == "evaluation"
            default_clock = next((c.name for c in record.clocks), BUILT_IN_NAMES[0])
            clock = report.clock or default_clock
            charts = (
                run_chart_data(storage, data, report, clock)
                if not evaluation and data.blocks
                else None
            )
            checkpoints = checkpoint_table(data)
            definition = None if evaluation else panel_definition(report)
            headline = charts.headline if charts else None
            reached = {} if evaluation else data.reached
            pace = None if evaluation else mean_pace(data, reached)
            error = None
        except (Exception, SystemExit) as exc:
            charts, error = None, explain(exc)
            if file_state is None and "outcome.json" in files:
                file_state = RunOutcome.model_validate_json(storage.get("outcome.json")).state
        with self.pool.connection() as db:
            if error is not None:
                db.execute(
                    """UPDATE runs SET projection_error=%s,file_state=%s
                       WHERE uid=%s AND projection_rev=%s AND published_rev<projection_rev""",
                    (error, file_state, uid, revision),
                )
                return
            published = db.execute(
                """UPDATE runs SET published_rev=projection_rev,projection_error=NULL,file_state=%s,
                       reached=%s,headline=%s,latest=%s,panel_order=%s,panel_definition=%s,run_clock=%s,
                       continuation=%s,pace=%s
                   WHERE uid=%s AND projection_rev=%s AND published_rev<projection_rev""",
                (
                    file_state,
                    Jsonb(reached) if reached else None,
                    headline.model_dump_json(exclude_defaults=True) if headline else None,
                    " · ".join(headline.latest()) if headline else None,
                    headline.order if headline else None,
                    definition,
                    clock,
                    Jsonb(record.continues.model_dump(mode="json")) if record.continues else None,
                    Jsonb(pace.model_dump(mode="json")) if pace else None,
                    uid,
                    revision,
                ),
            )
            if not published.rowcount:
                return
            if not evaluation:
                # Keep checkpoints available while the run waits for its first block.
                db.execute(
                    """
                    INSERT INTO run_charts(run_uid,overview,payload,checkpoints) VALUES (%s,%s,%s,%s)
                    ON CONFLICT(run_uid) DO UPDATE SET overview=excluded.overview,payload=excluded.payload, checkpoints=excluded.checkpoints
                    """,
                    (
                        uid,
                        charts.overview if charts else "",
                        charts.payload if charts else "",
                        checkpoints,
                    ),
                )

    @contextmanager
    def snapshot(self) -> Iterator[Snapshot]:
        with self.pool.connection() as db:
            db.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            yield Snapshot(db)

    def _refresh_report(self, experiment: str) -> None:
        with self.snapshot() as view:
            ready = view.report_ready(experiment)
        if ready:
            # A page build already in progress may have missed the push that queued us.
            self._reports.wait_for_build(experiment)
            self.report(experiment, refresh=False)

    def report(self, experiment: str, *, refresh: bool) -> str:
        saved = None
        if not refresh:
            with self.pool.connection() as db:
                saved = db.execute(
                    """SELECT html,evidence=(
                          SELECT coalesce(jsonb_object_agg(uid,accepted_rev),'{}'::jsonb)
                          FROM runs WHERE experiment=ANY(reports.dependencies) AND accepted_rev>0
                       ) AND declaration_sha256 IS NOT DISTINCT FROM (
                          SELECT sha256 FROM experiments WHERE experiment=reports.experiment
                       )
                       FROM reports WHERE experiment=%s""",
                    (experiment,),
                ).fetchone()
            if saved and saved[1]:
                return str(saved[0])
        try:
            return self._reports.build(
                experiment, lambda: self._build_report(experiment, refresh=refresh)
            )
        except (Exception, SystemExit) as error:
            if saved:
                print(explain(error), file=sys.stderr, flush=True)
                return stale_report(str(saved[0]))
            raise

    def _build_report(self, experiment: str, *, refresh: bool) -> str:
        if refresh:
            self._refresh_projections(experiment)
        with self.snapshot() as view:
            with view.db.cursor(row_factory=dict_row) as cursor:
                row = cursor.execute(
                    """SELECT sha256,experiment,declared_at,report,origin,tournaments FROM experiments
                       WHERE experiment=%s""",
                    (experiment,),
                ).fetchone()
            digest = row.pop("sha256") if row else None
            loaded = ExperimentDeclaration.model_validate(row) if row else None
            report_definition = (loaded.report if loaded else None) or DEFAULT_REPORT
            full = {experiment, *(inc.experiment for inc in report_definition.include)}
            lines = find_line_experiments(loaded.tournaments) if loaded else set()
            evidence = _report_evidence(view.db, self.pool, experiment, full, lines)
            # Fence builds finishing out of order on separate web hosts.
            started = view.now
        page = build_page(experiment, loaded, evidence.listing)
        report = render_report(page, built=started)
        with self.pool.connection() as db:
            db.execute(
                """INSERT INTO reports(
                       experiment,html,built_at,declaration_sha256,headline,card_chart,runs_label,
                       dependencies,evidence,title,summary,verdict,tags,revisit,has_narrative,
                       colab_url,tier,sources
                   )
                   VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
                   ON CONFLICT(experiment) DO UPDATE SET
                       html=excluded.html,built_at=excluded.built_at,
                       declaration_sha256=excluded.declaration_sha256,
                       headline=excluded.headline,card_chart=excluded.card_chart,
                       runs_label=excluded.runs_label,
                       dependencies=excluded.dependencies,evidence=excluded.evidence,
                       title=excluded.title,summary=excluded.summary,verdict=excluded.verdict,
                       tags=excluded.tags,revisit=excluded.revisit,
                       has_narrative=excluded.has_narrative,colab_url=excluded.colab_url,
                       tier=excluded.tier,sources=excluded.sources
                   WHERE reports.built_at<=excluded.built_at""",
                (
                    experiment,
                    report.html,
                    report.built,
                    digest,
                    report.headline,
                    report.card_chart.model_dump_json(exclude_defaults=True)
                    if report.card_chart
                    else None,
                    report.runs_label,
                    list(evidence.experiments),
                    Jsonb(evidence.revisions),
                    report.title,
                    report.summary,
                    report.verdict,
                    list(report.tags),
                    list(report.revisit),
                    report.has_narrative,
                    report.colab_url,
                    report.tier,
                    list(report.sources),
                ),
            )
        return report.html


class Snapshot:
    def __init__(self, db: Connection) -> None:
        self.db = db
        self.control = PostgresLauncherStore(db)
        row = db.execute("SELECT now()").fetchone()
        assert row is not None
        self.now: datetime = row[0]

    def open_experiments(self) -> tuple[str, ...]:
        rows = self.db.execute(
            f"SELECT DISTINCT experiment FROM runs WHERE {ACTIVE_RUN} ORDER BY experiment",
            (self.now - SILENT,),
        )
        return tuple(row[0] for row in rows)

    def machines(self) -> list[MachineRow]:
        return read_machines(self.db, self.now)

    def rows(self, experiment: str | None, *, observe: bool = False) -> list[RunRow]:
        # Only the full cards render downsampled headlines. The experiment table needs the latest values.
        headline = "headline" if experiment is None and not observe else "NULL AS headline"
        latest = "latest" if experiment is not None else "NULL AS latest"
        where = "" if experiment is None else "WHERE e.experiment=%s"
        with self.db.cursor(row_factory=dict_row) as cursor:
            rows = cursor.execute(
                f"""SELECT e.uid,e.address,e.experiment,e.owner,e.first_push_at,e.kind,e.state,
                       e.last_push_at AS received,e.last_progress_at,e.reached,
                       e.attempt_progress AS progress,e.run_clock,e.latest_attempt_number AS attempt_number,
                       (e.accepted_rev>0 OR e.latest_attempt_number>0) AS has_evidence,
                       coalesce(e.job,r.job) AS job,
                       CASE WHEN a.id IS NULL THEN e.machine
                            WHEN a.outcome IS NULL OR a.started_at IS NOT NULL OR s.provider_id IS NOT NULL
                                THEN a.machine
                            WHEN a.number=e.latest_attempt_number THEN e.machine
                       END AS machine,{RUN_PLACEMENT_COLUMNS},
                       published_rev AS revision,panel_order AS "order",
                       panel_definition || ':' || run_clock AS definition,{headline},{latest}
                    FROM runs e {RUN_PLACEMENT_JOIN} {where}
                    ORDER BY e.experiment,e.address,e.first_push_at,e.uid""",
                (*RETRY_CAUSES,) if experiment is None else (*RETRY_CAUSES, experiment),
            )
            return [RunRow.model_validate(row) for row in rows]

    def report_cards(self, *, observe: bool) -> dict[str, ReportCard]:
        chart = "NULL" if observe else "card_chart"
        # Training pushes can change the full report while its evaluation curve stays current.
        return {
            name: ReportCard(evaluated_at=at, chart=data, evaluations_current=current)
            for name, at, data, current in self.db.execute(
                f"""SELECT experiment,CASE WHEN card_chart IS NOT NULL THEN built_at END,{chart},
                    NOT EXISTS (
                        SELECT 1 FROM runs
                        WHERE experiment=ANY(reports.dependencies)
                          AND kind='evaluation' AND accepted_rev>0
                          AND accepted_rev IS DISTINCT FROM (reports.evidence->>runs.uid)::bigint
                    )
                    FROM reports"""
            )
        }

    def report_index(self) -> dict[str, ReportSummary]:
        out: dict[str, ReportSummary] = {}
        rows = self.db.execute(
            """SELECT visible.experiment,
                      reports.built_at,
                      experiments.declared_at,
                      experiments.owner,
                      reports.headline,
                      reports.runs_label,
                      reports.title,
                      reports.summary,
                      reports.tier,
                      reports.verdict,
                      reports.tags,
                      reports.sources,
                      reports.revisit,
                      reports.has_narrative,
                      reports.colab_url,
                      experiments.report
               FROM (
                   SELECT DISTINCT experiment FROM runs
                   UNION
                   SELECT experiment FROM experiments
                   WHERE report IS NOT NULL
                     AND (coalesce(jsonb_array_length(report->'body'), 0) > 0
                          OR coalesce(jsonb_array_length(report->'sources'), 0) > 0
                          OR report->'lead' IS NOT NULL)
               ) AS visible
               LEFT JOIN experiments USING (experiment)
               LEFT JOIN reports USING (experiment)
               ORDER BY visible.experiment"""
        )
        for (
            name,
            built,
            declared_at,
            owner,
            headline,
            label,
            title,
            summary,
            tier,
            verdict,
            tags,
            sources,
            revisit,
            has_narrative,
            colab_url,
            declared_report,
        ) in rows:
            if built is None and declared_report is not None:
                parsed = Report.model_validate(declared_report)
                title = parsed.resolved_title(name)
                summary = parsed.resolved_summary()
                tier = parsed.tier
                verdict = parsed.verdict
                tags = list(parsed.tags)
                sources = list(parsed.sources)
                revisit = list(parsed.revisit)
                has_narrative = parsed.has_narrative()
                colab_url = parsed.colab_url
            out[name] = ReportSummary(
                built=built,
                declared_at=declared_at,
                owner=owner,
                headline=headline,
                runs_label=label,
                title=title,
                summary=summary,
                tier=tier or "experiment",
                verdict=verdict,
                tags=tuple(tags or ()),
                sources=tuple(sources or ()),
                revisit=tuple(revisit or ()),
                has_narrative=bool(has_narrative),
                colab_url=colab_url,
            )
        return out

    def query_reports(
        self,
        *,
        experiment: str | None = None,
        query: str | None = None,
        tier: str | None = None,
        verdict: str | None = None,
        tag: str | None = None,
        summarizes: str | None = None,
        revisit: str | None = None,
        has_revisit: bool = False,
        written: bool = False,
    ) -> ReportCatalog:
        """Query structured reports, tiers, synthesis lineage, and revisit triggers."""
        open_set = set(self.open_experiments())
        index = self.report_index()
        parents: dict[str, list[str]] = defaultdict(list)
        for parent_name, parent_info in index.items():
            for child in parent_info.sources:
                parents[child].append(parent_name)
        tier_rank = {"paper": 0, "experiment": 1}
        needle = query.strip().lower() if query else None
        rev_needle = revisit.strip().lower() if revisit else None
        tag_want = tag.strip().lower() if tag else None
        raw_tier_want = tier.strip().lower() if tier else None
        tier_want = str(normalize_report_tier(raw_tier_want)) if raw_tier_want else None
        verdict_want = verdict.strip().lower() if verdict else None
        summarizes_want = summarizes.strip() if summarizes else None
        items: list[ReportCatalogEntry] = []
        for name, info in index.items():
            if experiment is not None and name != experiment:
                continue
            if written and not info.has_narrative:
                continue
            if has_revisit and not info.revisit:
                continue
            resolved_tier: ReportTier = (
                "paper" if normalize_report_tier(info.tier) == "paper" else "experiment"
            )
            if tier_want is not None and resolved_tier != tier_want:
                continue
            if verdict_want is not None and (info.verdict or "").lower() != verdict_want:
                continue
            if tag_want is not None and not any(t.lower() == tag_want for t in info.tags):
                continue
            if summarizes_want is not None and summarizes_want not in info.sources:
                continue
            if rev_needle is not None and not any(rev_needle in r.lower() for r in info.revisit):
                continue
            display_title = info.title or name
            if needle is not None:
                haystack = " ".join(
                    part
                    for part in (
                        name,
                        display_title,
                        info.summary or "",
                        info.tier,
                        info.verdict or "",
                        info.headline or "",
                        " ".join(info.tags),
                        " ".join(info.sources),
                        " ".join(info.revisit),
                    )
                    if part
                ).lower()
                if needle not in haystack:
                    continue
            items.append(
                ReportCatalogEntry(
                    experiment=name,
                    title=display_title,
                    summary=info.summary,
                    tier=resolved_tier,
                    authorship=resolve_report_authorship(resolved_tier, None),
                    verdict=info.verdict,
                    tags=info.tags,
                    sources=info.sources,
                    summarized_by=tuple(sorted(parents.get(name, ()))),
                    revisit=info.revisit,
                    has_narrative=info.has_narrative,
                    state="open" if name in open_set else "completed",
                    built_at=info.built,
                    declared_at=info.declared_at,
                    owner=info.owner,
                    headline=info.headline,
                    runs_label=info.runs_label,
                    report_url=f"/experiments/{quote(name, safe='')}/report",
                    colab_url=info.colab_url,
                )
            )
        items.sort(key=lambda entry: (tier_rank.get(entry.tier, 2), entry.experiment))
        return ReportCatalog(generated_at=self.now, reports=tuple(items))

    def report_lineage(self, experiment: str) -> tuple[list[JsonValue], list[JsonValue]]:
        """Resolve live source and parent synthesis links for one report."""
        index = self.report_index()
        current = index.get(experiment)
        if current is None:
            return [], []

        def link(slug: str) -> JsonValue:
            info = index.get(slug)
            resolved_tier: ReportTier = (
                "paper" if info and normalize_report_tier(info.tier) == "paper" else "experiment"
            )
            return {
                "experiment": slug,
                "title": (info.title if info and info.title else slug),
                "tier": resolved_tier,
                "authorship": resolve_report_authorship(resolved_tier, None),
                "verdict": info.verdict if info else None,
                "summary": info.summary if info else None,
                "headline": info.headline if info else None,
                "report_url": f"/reports/{quote(slug, safe='')}",
            }

        sources = [link(slug) for slug in current.sources]
        tier_rank = {"paper": 0, "experiment": 1}
        parent_slugs = sorted(
            (name for name, info in index.items() if experiment in info.sources),
            key=lambda name: (
                tier_rank.get(str(normalize_report_tier(index[name].tier)), 1),
                name,
            ),
        )
        summarized_by = [link(slug) for slug in parent_slugs]
        return sources, summarized_by

    def report_ready(self, experiment: str) -> bool | None:
        row = self.db.execute(
            """SELECT CASE
                 WHEN EXISTS(SELECT 1 FROM runs WHERE experiment=%s AND job IS NOT NULL) THEN true
                 WHEN EXISTS(
                     SELECT 1 FROM experiments
                     WHERE experiment=%s AND report IS NOT NULL
                       AND (coalesce(jsonb_array_length(report->'body'), 0) > 0
                            OR coalesce(jsonb_array_length(report->'sources'), 0) > 0
                            OR report->'lead' IS NOT NULL)
                 ) THEN true
                 WHEN EXISTS(SELECT 1 FROM runs WHERE experiment=%s) THEN false END""",
            (experiment, experiment, experiment),
        ).fetchone()
        assert row
        return None if row[0] is None else bool(row[0])

    def cached_report(self, experiment: str) -> tuple[datetime, str] | None:
        """Read a pre-built report from Postgres without triggering a DuckDB build."""
        row = self.db.execute(
            "SELECT built_at, html FROM reports WHERE experiment=%s",
            (experiment,),
        ).fetchone()
        if row is None:
            return None
        return row[0], str(row[1])

    def detail(
        self, uid: str, *, tab: str, observe: bool, mounted: str | None = None
    ) -> RunDetail | None:
        payload = "NULL"
        if not observe and tab in ("overview", "charts", "curves"):
            payload = "overview" if tab == "overview" else "payload"
        marks = "checkpoints" if not observe and tab in ("overview", "checkpoints") else "NULL"
        join = (
            "" if marks == payload == "NULL" else "LEFT JOIN run_charts ON run_charts.run_uid=e.uid"
        )
        payload_args: tuple[str, ...] = ()
        if mounted and payload != "NULL":
            # Publication advances this revision for both evidence and changed panel definitions.
            payload_args = (mounted,)
            payload = f"CASE WHEN e.uid || '-' || published_rev::text <> %s THEN {payload} END"
        attempt = "NULL"
        if not observe and tab != "files":
            attempt = (
                """(CASE WHEN controller_exit IS NULL THEN observation
                     ELSE controller_exit || jsonb_build_object('console',CASE
                         WHEN observation->'console'->>'complete' = 'true'
                              OR console_position >
                                  coalesce((controller_exit->'console'->>'position')::bigint,-1)
                         THEN observation->'console'
                         ELSE controller_exit->'console' END) END)::text"""
                if tab in ("console", "overview", "config")
                else "CASE WHEN kind='evaluation' THEN coalesce(controller_exit,observation)::text END"
            )
        files = (
            """ARRAY(SELECT key FROM run_files WHERE run_uid=e.uid ORDER BY key)"""
            if tab == "files" and not observe
            else "ARRAY[]::text[]"
        )
        overview = tab == "overview" and not observe
        facts = (
            "latest,pace,continuation"
            if overview
            else "NULL AS latest,NULL AS pace,NULL AS continuation"
        )
        # A parent can publish after its child, so resolve the recorded UID on polls too.
        parent = (
            """(SELECT jsonb_build_object('uid',source.uid,'address',source.address)
                FROM runs AS source WHERE source.uid=e.continuation->>'parent_uid'
                  AND source.experiment=e.experiment AND source.uid<>e.uid
                  AND source.job IS NOT NULL AND source.kind IS DISTINCT FROM 'evaluation')"""
            if tab == "overview"
            else "NULL"
        )
        # Failed allocations may have a dispatch diagnostic even without worker evidence.
        # Queued and running allocations skip this indexed lookup.
        with self.db.cursor(row_factory=dict_row) as cursor:
            row = cursor.execute(
                f"""SELECT e.uid,e.address,e.owner,published_rev AS revision,accepted_rev AS evidence_revision,
                           e.last_push_at AS received,e.last_progress_at,projection_error AS error,
                           {payload} AS payload,e.latest_attempt_number AS attempt_number,producer_seq AS sequence,
                           e.state,summary,reached,attempt_progress AS progress,run_clock,
                           {facts},{parent} AS parent,
                           {attempt} AS attempt,{marks} AS checkpoints,e.experiment,e.kind,{files} AS files,
                           (e.accepted_rev>0 OR e.latest_attempt_number>0) AS has_evidence,
                           {RUN_PLACEMENT_COLUMNS},
                           nullif(concat_ws('; ', waits.snapshot -> 'waits' -> r.pool ->> 'message',
                                                  waits.snapshot -> 'waits' -> r.rent ->> 'message'), '') AS placement_wait,
                           CASE WHEN a.outcome='failed' THEN (
                               SELECT body ->> 'message' FROM diagnostics
                               WHERE body ->> 'attempt'=a.id AND body ->> 'operation'='dispatch'
                               ORDER BY last_seen_at DESC,id DESC LIMIT 1
                           ) END AS dispatch_failure
                    FROM runs e {join} LEFT JOIN attempts ON attempts.run_uid=e.uid
                        AND attempts.number=e.latest_attempt_number {RUN_PLACEMENT_JOIN}
                        LEFT JOIN ({PLACEMENT_WAITS_SQL}) waits ON true WHERE e.uid=%s""",
                (*payload_args, *RETRY_CAUSES, None, uid),
            ).fetchone()
        return RunDetail.model_validate(row) if row is not None else None
