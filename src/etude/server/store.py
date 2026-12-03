"""Postgres owns accepted evidence and independently versioned charts for the Etude Server.

Ingest serializes on a run row. Projection reads a committed run snapshot without
holding that lock, then publishes only if its revision still names that evidence.
"""

from __future__ import annotations

import os
import sys
import time
from collections import defaultdict
from collections.abc import Iterator, Mapping
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime
from functools import lru_cache
from hashlib import sha256
from itertools import groupby
from pathlib import Path
from threading import Lock
from types import MappingProxyType
from typing import NoReturn
from urllib.parse import unquote, urlsplit

from psycopg import Connection
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb
from psycopg_pool import ConnectionPool

from etude.block_file import BlockFile, parse
from etude.cache import Content, ContentMismatch
from etude.carriage import EVAL_BLOCK_PACK, OUTCOME_FILES, immutable, open_regular_file
from etude.checkpoints import CheckpointRecord
from etude.errors import EtudeError, explain
from etude.eval.block import Block
from etude.eval.records import Environment, TournamentRun, find_line_experiments
from etude.identity import resume_conflicts, run_address
from etude.page import (
    DEFAULT_REPORT,
    ReportDeclaration,
    _build_page,
    _ReportFile,
    _ReportRuns,
    experiment_files,
    read_report,
    run_chart_data,
)
from etude.push import (
    MAX_FILE_BYTES,
    AttemptExit,
    AttemptObservation,
    AttemptStatus,
    SealedBlock,
    ServerGrant,
    evaluation_file,
    member_folder,
    split_run_key,
)
from etude.records import BUILT_IN_NAMES, RunOutcome, RunRecord, RunWriter
from etude.report import Report
from etude.run import DeclarationCache, LocatedRun, RunListing
from etude.server.projection import (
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
    declaration_commit,
    render_report,
    stale_report,
)
from etude.server.schema import head
from etude.storage import (
    DirectoryStorage,
    ObjectVersion,
    Storage,
    probe_artifact,
    read_artifact,
    storage_from_uri,
)
from etude.storage_timeout import StorageUnavailable
from etude.train.block import decode
from etude.train.read import read_located
from etude.train.records import RowTable

_storage_lock = Lock()
# Unknown key ids reread enrollments at most this often.
_KEY_REFRESH_SECONDS = 5.0


@lru_cache(maxsize=32)
def _open_bucket(bucket: str) -> Storage:
    return storage_from_uri(bucket, region=os.environ.get("AWS_REGION"))


class _LocalRunFiles(DirectoryStorage):
    def get(self, key: str) -> bytes:
        with open_regular_file(self._path(key)) as stream:
            return stream.read()

    def get_range(self, key: str, start: int, length: int) -> bytes:
        with open_regular_file(self._path(key)) as stream:
            stream.seek(start)
            return stream.read(length)

    def uri(self, key: str) -> str:
        return self._path(key).as_uri()


@dataclass(frozen=True)
class _RunObject:
    root: str
    key: str
    content: Content

    def location(self) -> tuple[Storage, str]:
        return _storage_location(self.root, self.key)


def _storage_location(root: str, key: str) -> tuple[Storage, str]:
    if root.startswith(("s3://", "r2://")):
        scheme, _, path = root.partition("://")
        bucket, _, prefix = path.partition("/")
        # Bucket URIs carry literal object keys, including URL punctuation.
        with _storage_lock:
            storage = _open_bucket(f"{scheme}://{bucket}")
        return storage, f"{prefix.rstrip('/')}/{key}" if prefix else key
    return _LocalRunFiles(unquote(urlsplit(root).path)), key


@dataclass(frozen=True)
class _RowTableFile:
    """A content-addressed row table survives projection and metric compaction."""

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
            raise StorageUnavailable(f"{self.run_uid}/{self.key}: row table missing")
        return bytes(row[0])


@dataclass(frozen=True)
class _Evidence:
    version: ObjectVersion
    value: bytes | _RunObject | _RowTableFile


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
        if isinstance(value, _RunObject):
            return self._read_object(key, value)
        return value.read() if isinstance(value, _RowTableFile) else value

    def get_range(self, key: str, start: int, length: int) -> bytes:
        value = self._entry(key).value
        if isinstance(value, _RunObject):
            return self._read_object(key, value, start=start, length=length)
        body = value.read() if isinstance(value, _RowTableFile) else value
        return body[start : start + length]

    def _read_object(
        self, key: str, value: _RunObject, *, start: int = 0, length: int | None = None
    ) -> bytes:
        try:
            storage, object_key = value.location()
            if length is None:
                return read_artifact(storage, object_key, value.content)
            return storage.get_range(object_key, start, length)
        except ContentMismatch as error:
            raise ContentMismatch(f"{key}: {error}") from None
        except (EtudeError, OSError) as error:
            raise StorageUnavailable(f"{key}: {error}") from None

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
                   CASE WHEN NOT starts_with(key,'artifacts/') THEN body END
            FROM runs JOIN run_files ON run_files.run_uid=runs.uid
            WHERE experiment=ANY(%s) AND job IS NOT NULL {keys}""",
        (sorted(experiments),),
    ):
        files.setdefault(uid, {})[key] = (
            _file(digest, at, body)
            if body is not None
            else _Evidence(ObjectVersion(digest, at), _RowTableFile(pool, uid, key, digest))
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
            member, _ = split_run_key(key, object_key=isinstance(entry.value, _RunObject))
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
    for uid, key, root, digest, size, at in db.execute(
        """SELECT uid,key,run_objects.storage_root,sha256,size_bytes,modified_at
           FROM runs JOIN run_objects ON run_objects.run_uid=runs.uid
           WHERE experiment=ANY(%s) AND job IS NOT NULL""",
        (sorted(full),),
    ):
        files[uid][key] = _Evidence(
            ObjectVersion(digest, at, size=size),
            _RunObject(root, key, Content(sha256=digest, size_bytes=size)),
        )
    experiments = tuple(sorted(full | lines))
    revisions: dict[str, int] = dict(
        db.execute(
            """SELECT uid,accepted_rev FROM runs
           WHERE experiment=ANY(%s) AND accepted_rev>0""",
            (list(experiments),),
        )
    )
    return _ReportEvidence(_report_listing(db, experiment, files), experiments, revisions)


class _ReportLines(Exception):
    def __init__(self, names: set[str]) -> None:
        self.names = names


def root_allowed(root: str, allowed: list[str]) -> bool:
    """Whether a storage root lies at or below one of a key's literal prefixes."""
    return any(
        prefix == "*" or root == prefix or root.startswith(prefix.rstrip("/") + "/")
        for prefix in allowed
    )


def _authorize(db: Connection, grant: ServerGrant) -> str:
    """The grant's owner, read in the accepting transaction so revocation applies at once."""
    row: tuple[str, list[str], bool] | None = db.execute(
        "SELECT owner,allowed_roots,revoked_at IS NULL FROM signing_keys WHERE key_id=%s",
        (grant.kid,),
    ).fetchone()
    if row is None or not row[2]:
        raise EtudeError("server_key_revoked", 401)
    owner, allowed, _ = row
    if grant.storage_root is not None and not root_allowed(grant.storage_root, allowed):
        raise EtudeError("server_storage_root_refused", 403)
    return owner


def _lock_run(db: Connection, grant: ServerGrant) -> tuple[int, str | None, bool]:
    """Lock an existing run and resolve the grant's number, kind and registration."""
    owner = _authorize(db, grant)
    uid, signed = grant.run_uid, grant.attempt_number
    row: tuple[int, str | None, str, str | None] | None = db.execute(
        "SELECT latest_attempt_number,kind,address,owner FROM runs WHERE uid=%s FOR UPDATE",
        (uid,),
    ).fetchone()
    if row is None:
        return signed or 1, None, False
    latest, kind, address, bound = row
    if address != grant.run:
        raise EtudeError("run_address_mismatch", 422)
    if bound is None:
        db.execute("UPDATE runs SET owner=%s WHERE uid=%s", (owner, uid))
    elif bound != owner:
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
        return number, kind, True
    if grant.repair and signed is None and latest:
        raise EtudeError("superseded_attempt", 409)
    return latest + 1 if signed is None else signed, kind, False


def _register_attempt(db: Connection, grant: ServerGrant) -> tuple[int, str | None, bool]:
    """Register the attempt in the transaction accepting its first push."""
    uid = grant.run_uid
    # Bind the run to its creator's owner; _lock_run refuses a missing or revoked key.
    db.execute(
        """INSERT INTO runs(uid,address,experiment,owner)
           SELECT %s,%s,%s,owner FROM signing_keys WHERE key_id=%s
           ON CONFLICT DO NOTHING""",
        (uid, grant.run, grant.experiment, grant.kid),
    )
    number, kind, registered = _lock_run(db, grant)
    if registered:
        return number, kind, False
    db.execute(
        "INSERT INTO attempts(run_uid,number,attempt_id) VALUES (%s,%s,%s)",
        (uid, number, grant.attempt),
    )
    # Fence in-flight projections. A root checkpoint descriptor can share the outcome basename.
    pending = db.execute(
        """WITH cleared AS (
               DELETE FROM run_files WHERE run_uid=%s
               AND (key='outcome.json' OR right(key,13)='/outcome.json')
               AND key<>'checkpoints/outcome.json'
           )
           UPDATE runs SET latest_attempt_number=%s,storage_root=%s,last_push_at=now(),
               last_progress_at=NULL,attempt_state=NULL,machine=NULL,attempt_progress=NULL,
               accepted_rev=accepted_rev+(accepted_rev>0)::int,
               projection_rev=projection_rev+(projection_rev>published_rev)::int,
               file_state=NULL,block_error=NULL WHERE uid=%s
           RETURNING projection_rev>published_rev""",
        (uid, number, grant.storage_root, uid),
    ).fetchone()
    assert pending is not None
    return number, kind, pending[0]


def _attempt_summary(number: int, status: AttemptStatus) -> str:
    context = status.context
    label = (
        f"Attempt {number} of {context.max_attempts}"
        if context.max_attempts is not None
        else f"Attempt {number}"
    )
    return " · ".join(
        part for part in (label, context.machine, context.hardware, status.cause) if part
    )


def _check_stored_uid(uid: str, body: bytes) -> None:
    if len(body) > MAX_FILE_BYTES or RunRecord.model_validate_json(body).uid != uid:
        raise EtudeError("server_run_uid_mismatch", 422)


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


@dataclass(frozen=True)
class _RunFile:
    """Facts established by the portable parser before taking the run's write lock."""

    member: str
    record: RunRecord | None
    block: BlockFile | None
    objects: dict[str, Content | None]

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
    def read(cls, grant: ServerGrant, key: str, digest: str, body: bytes) -> _RunFile:
        member, name = split_run_key(key)
        block = parse(name)
        objects: dict[str, Content | None] = {}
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
            if (
                not member
                and (grant.repair or record.uid is not None)
                and record.uid != grant.run_uid
            ):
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
                object_key = f"{folder}/{file}"
                if split_run_key(object_key, object_key=True)[0] != member:
                    raise EtudeError("invalid_server_object", 422)
                objects[object_key] = index.pack if file == EVAL_BLOCK_PACK else None
        else:
            writer = RunWriter.model_validate_json(body)
            if name != f"metrics/{writer.writer}.json":
                raise EtudeError("writer_record_name_mismatch", 422)
        return cls(member, record, block, objects)


def _file_receipt(
    db: Connection,
    grant: ServerGrant,
    file: _RunFile,
    key: str,
    kind: str | None,
    seal: SealedBlock | None,
) -> _FileReceipt | None:
    """Check the current declaration, membership and other evidence a write depends on."""
    required: set[str] = set()
    if seal is not None:
        folder = file.member + "/" if file.member else ""
        required = {"run.json", folder + "environment.json"}
        if file.member:
            required.add(folder + "run.json")
        if seal.requires_tournament:
            required.add(folder + "tournament.json")
    bodies = {key} if file.record is not None else set()
    if file.member:
        bodies.add("run.json")
    repair = bool(grant.repair and key != "run.json")
    if repair:
        required.add("run.json")
        bodies.add("run.json")
    receipts = _FileReceipt.read(db, grant.run_uid, required | {key}, bodies=bodies)
    file.check_member(receipts)
    if required - receipts.keys():
        raise EtudeError("server_block_prerequisites_pending", 409)
    if repair:
        declaration_body = receipts["run.json"].body
        assert declaration_body is not None
        _check_stored_uid(grant.run_uid, declaration_body)
    if seal is not None and not file.member and kind != "evaluation":
        raise EtudeError("server_block_requires_evaluation", 422)
    return receipts.get(key)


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
    def __init__(self, url: str, path: Path | None) -> None:
        self.pool: ConnectionPool[Connection] = ConnectionPool(
            url, min_size=0, max_size=8, open=True
        )
        self._projector = ThreadPoolExecutor(
            max_workers=1, thread_name_prefix="etude-server-panels"
        )
        self._projection_lock = Lock()
        self._pending_projections: dict[str, None] = {}
        self._projecting = False
        self._closed = False
        self._keys: dict[str, bytes] = {}
        self._keys_read_at = -_KEY_REFRESH_SECONDS
        self._keys_error: Exception | None = None
        self._reading_keys = Lock()
        try:
            with self.pool.connection() as db:
                revision = db.execute("SELECT to_regclass('alembic_version')").fetchone()
                current = (
                    revision
                    and revision[0]
                    and db.execute("SELECT version_num FROM alembic_version").fetchone()
                )
                if current != (head(),):
                    raise ValueError("Etude Server schema needs etude server upgrade")
            self.path = path.absolute() if path else None
            self.files: dict[str, Path] = {}
            self.refresh_files()
            self._reports = ReportBuilds()
            self._declarations: dict[Path, ReportDeclaration] = {}
            self._reading_declarations = Lock()
            self._projector.submit(self._reconcile_projections)
        except BaseException:
            self.close()
            raise

    def close(self) -> None:
        with self._projection_lock:
            self._closed = True
            self._pending_projections.clear()
        self._projector.shutdown(cancel_futures=True)
        self.pool.close()

    def refresh_files(self) -> None:
        try:
            if self.path is not None:
                files = (
                    experiment_files(self.path, known=self.files.values())
                    if self.path.is_dir()
                    else [self.path]
                )
                self.files = {file.stem: file for file in files}
        except Exception as error:
            print(f"Experiment files: {explain(error)}", file=sys.stderr, flush=True)

    def public_key(self, kid: str) -> bytes | None:
        """An enrolled public key, rereading enrollments at most once per refresh interval.

        Unknown key ids cannot make unauthenticated traffic hold pool connections;
        a failed read answers every lookup in that interval as unavailable.
        """
        with self._reading_keys:
            if kid not in self._keys and (
                time.monotonic() - self._keys_read_at >= _KEY_REFRESH_SECONDS
            ):
                self._keys_read_at = time.monotonic()
                try:
                    with self.pool.connection() as db:
                        rows = db.execute(
                            "SELECT key_id,public_key FROM signing_keys WHERE revoked_at IS NULL"
                        ).fetchall()
                except Exception as error:
                    self._keys_error = error
                else:
                    self._keys_error = None
                    self._keys = {key: bytes(public) for key, public in rows}
            if kid not in self._keys and self._keys_error is not None:
                print(
                    f"Etude Server: signing keys: {explain(self._keys_error)}",
                    file=sys.stderr,
                    flush=True,
                )
                raise EtudeError("server_keys_unavailable", 503)
            return self._keys.get(kid)

    @contextmanager
    def _attempt(
        self, grant: ServerGrant, *, register: bool = True
    ) -> Iterator[tuple[Connection, int, str | None]]:
        with self.pool.connection() as db:
            if register:
                number, kind, pending = _register_attempt(db, grant)
            else:
                number, kind, registered = _lock_run(db, grant)
                if not registered:
                    raise EtudeError("server_block_prerequisites_pending", 409)
                pending = False
            yield db, number, kind
        if pending:
            self._queue_projection(grant.run_uid)

    def accept_observation(self, grant: ServerGrant, observation: AttemptObservation) -> None:
        if grant.repair:
            raise EtudeError("server_live_grant_required", 403)
        position = observation.console.position if observation.console else -1
        finished = observation.phase == "done"
        body = observation.model_dump_json()
        with self._attempt(grant) as (db, number, _):
            # Render headers on every tab without reading a retained console or job config.
            accepted = db.execute(
                """UPDATE attempts SET producer_seq=%s,console_position=%s,finished=%s,
                   summary=CASE WHEN repaired_exit IS NULL THEN %s ELSE summary END,observation=%s
                   WHERE run_uid=%s AND number=%s
                   AND producer_seq < %s AND console_position <= %s
                   AND ((NOT finished AND repaired_exit IS NULL) OR %s)
                   RETURNING repaired_exit IS NOT NULL""",
                (
                    observation.producer_seq,
                    position,
                    finished,
                    _attempt_summary(number, observation),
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

    def accept_exit(self, grant: ServerGrant, exited: AttemptExit) -> None:
        """Retain controller facts under the existing fence and leave producer cursors alone."""
        if grant.repair in (None, "files") or grant.attempt_number is None:
            raise EtudeError("server_repair_grant_required", 403)
        uid = grant.run_uid
        # A controller can record a ledger exit before a job starts tracking.
        with self._attempt(grant, register=grant.storage_root is None) as (db, number, _):
            if grant.storage_root is not None:
                declaration = db.execute(
                    "SELECT body FROM run_files WHERE run_uid=%s AND key='run.json'", (uid,)
                ).fetchone()
                if declaration is None:
                    raise EtudeError("server_block_prerequisites_pending", 409)
                _check_stored_uid(uid, declaration[0])
            body = Jsonb(exited.model_dump(mode="json"))
            accepted = db.execute(
                """UPDATE attempts SET repaired_exit=%s,summary=%s
                   WHERE run_uid=%s AND number=%s AND repaired_exit IS DISTINCT FROM %s
                   AND CASE repaired_exit->>'delivered'
                       WHEN 'true' THEN %s::boolean IS TRUE
                       WHEN 'false' THEN %s::boolean IS NOT NULL
                       ELSE true END
                   RETURNING 1""",
                (
                    body,
                    _attempt_summary(number, exited),
                    uid,
                    number,
                    body,
                    exited.delivered,
                    exited.delivered,
                ),
            ).fetchone()
            if accepted:
                db.execute(
                    """UPDATE runs SET attempt_state=%s,machine=%s,attempt_progress=%s,
                       accepted_rev=accepted_rev+1
                       WHERE uid=%s""",
                    (
                        "finished" if exited.outcome == "succeeded" else exited.outcome,
                        exited.context.machine,
                        AttemptProgress.of(exited).model_dump_json(),
                        uid,
                    ),
                )

    def accept_file(
        self, grant: ServerGrant, key: str, digest: str, modified: datetime, body: bytes
    ) -> None:
        _, name = split_run_key(key)
        if name.startswith("blocks/"):
            raise EtudeError("server_block_needs_objects", 422)
        self._accept(grant, _RunFile.read(grant, key, digest, body), key, digest, modified, body)

    def accept_block(self, grant: ServerGrant, seal: SealedBlock) -> None:
        """Probe new evaluation objects outside the lock, then commit the whole seal."""
        key = seal.key
        _, name = split_run_key(key)
        body = seal.body.encode()
        if (
            not (name.startswith("blocks/") and evaluation_file(name))
            or len(body) > MAX_FILE_BYTES
            or sha256(body).hexdigest() != seal.sha256
        ):
            raise EtudeError("invalid_server_block", 422)
        file = _RunFile.read(grant, key, seal.sha256, body)
        objects = {item.key: item for item in seal.objects}
        if len(objects) != len(seal.objects) or objects.keys() != file.objects.keys():
            raise EtudeError("server_block_objects_mismatch", 422)
        for object_key, pack in file.objects.items():
            obj = objects[object_key]
            if pack is not None and (pack.sha256, pack.size_bytes) != (obj.sha256, obj.size_bytes):
                raise EtudeError("server_block_pack_mismatch", 422)
        root = grant.storage_root
        if objects and root is None:
            raise EtudeError("server_objects_need_storage", 422)
        with self.pool.connection() as db, db.transaction(force_rollback=True):
            _, kind, _ = _lock_run(db, grant)
            prior = _file_receipt(db, grant, file, key, kind, seal)
        if prior is None:
            if grant.repair and root is not None:
                storage, declaration_key = _storage_location(root, "run.json")
                try:
                    declaration_body = storage.get_range(declaration_key, 0, MAX_FILE_BYTES + 1)
                except FileNotFoundError:
                    raise EtudeError("server_run_uid_mismatch", 422) from None
                _check_stored_uid(grant.run_uid, declaration_body)
            for obj in objects.values():
                assert root is not None
                try:
                    storage, object_key = _RunObject(root, obj.key, obj).location()
                    if not probe_artifact(storage, object_key):
                        raise FileNotFoundError(obj.key)
                except Exception as error:
                    self._block_failed(grant, error)
        # A replay keeps the committed index and object locations. The lock still
        # fences attempts that were replaced while the object store was being read.
        self._accept(grant, file, key, seal.sha256, seal.modified_at, body, seal=seal)

    def _block_failed(self, grant: ServerGrant, error: Exception) -> NoReturn:
        reason = " ".join(explain(error).splitlines())
        with self.pool.connection() as db:
            _, _, registered = _lock_run(db, grant)
            if isinstance(error, FileNotFoundError):
                raise EtudeError("server_block_objects_undelivered", 409) from None
            # A later attempt can clear the previous one's storage error on registration.
            if registered:
                db.execute("UPDATE runs SET block_error=%s WHERE uid=%s", (reason, grant.run_uid))
        print(
            f"Etude Server: evaluation storage probe failed: {reason}", file=sys.stderr, flush=True
        )
        raise EtudeError("server_block_storage_unavailable", 503) from None

    def _accept(
        self,
        grant: ServerGrant,
        file: _RunFile,
        key: str,
        digest: str,
        modified: datetime,
        body: bytes,
        *,
        seal: SealedBlock | None = None,
    ) -> None:
        """Retain one validated file, and a block's objects with its index, under the run lock."""
        block = file.block
        uid = grant.run_uid
        objects = seal.objects if seal else ()
        with self._attempt(grant) as (db, _, kind):
            record = file.record
            old = _file_receipt(db, grant, file, key, kind, seal)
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
            if objects:
                db.execute(
                    """INSERT INTO run_objects(run_uid,key,storage_root,sha256,size_bytes,
                                               modified_at)
                       SELECT %s,key,%s,sha256,size_bytes,modified_at
                       FROM unnest(%s::text[],%s::text[],%s::bigint[],%s::timestamptz[])
                           AS o(key,sha256,size_bytes,modified_at)""",
                    (
                        uid,
                        grant.storage_root,
                        [o.key for o in objects],
                        [o.sha256 for o in objects],
                        [o.size_bytes for o in objects],
                        [o.modified_at for o in objects],
                    ),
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
            db.execute(
                """UPDATE runs SET accepted_rev=accepted_rev+1,
                       projection_rev=projection_rev+%s,last_push_at=now(),
                       block_error=CASE WHEN %s THEN NULL ELSE block_error END
                   WHERE uid=%s""",
                (int(projects), bool(objects), uid),
            )
        if projects:
            self._queue_projection(uid)

    def _queue_projection(self, uid: str) -> None:
        with self._projection_lock:
            if self._closed:
                return
            self._pending_projections[uid] = None
            if not self._projecting:
                self._projecting = True
                self._projector.submit(self._project_pending)

    def _project_pending(self) -> None:
        while True:
            with self._projection_lock:
                if not self._pending_projections:
                    self._projecting = False
                    return
                uid = next(iter(self._pending_projections))
                del self._pending_projections[uid]
            try:
                self._project(uid)
            except (Exception, SystemExit) as error:
                print(f"Etude Server: project {uid}: {explain(error)}", file=sys.stderr, flush=True)

    def _panels(self, experiment: str) -> Report:
        file = self.files.get(experiment)
        if file is None:
            return DEFAULT_REPORT
        with self._reading_declarations:
            accepted = read_report(file, self._declarations.get(file))
            self._declarations[file] = accepted
            return accepted.report

    def _reconcile_projections(self) -> None:
        if self._closed:
            return
        try:
            self._refresh_projections()
        except (Exception, SystemExit) as error:
            print("Etude Server: " + explain(error), file=sys.stderr, flush=True)

    def _refresh_projections(self, experiment: str | None = None) -> None:
        # Find changed definitions from small summaries before reading any metric blocks.
        where = "AND experiment=%s" if experiment is not None else ""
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
            report = None
            definition = None
            if not evaluation:
                try:
                    report = self._panels(name)
                except (Exception, SystemExit):
                    continue  # Keep sibling charts and revisions on the last readable declaration.
                definition = panel_definition(report)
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
                    self._project(uid, report=report, expected_revision=row[0])

    def _project(
        self, uid: str, *, report: Report | None = None, expected_revision: int | None = None
    ) -> None:
        """Publish the chart projection if it still describes the current evidence."""
        with self.snapshot() as view:
            rows = view.db.execute(
                """SELECT projection_rev,key,sha256,modified_at,body
                   FROM runs LEFT JOIN run_files ON runs.uid=run_files.run_uid
                     AND (key=ANY(%s) OR key ~ '^metrics/[^/]+$'
                          OR (kind IS DISTINCT FROM 'evaluation' AND starts_with(key,'checkpoints/')))
                   WHERE runs.uid=%s AND published_rev<projection_rev
                     AND projection_rev=coalesce(%s,projection_rev)""",
                (["run.json", *OUTCOME_FILES], uid, expected_revision),
            ).fetchall()
            if not rows:
                return
            revision = rows[0][0]
            files = {key: _file(digest, at, body) for _, key, digest, at, body in rows if key}
            storage = EvidenceSnapshot(view.db, uid, files)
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
            report = DEFAULT_REPORT if evaluation else report or self._panels(record.experiment)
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

    def report(self, experiment: str, *, refresh: bool) -> str:
        saved = None
        if not refresh:
            with self.pool.connection() as db:
                saved = db.execute(
                    """SELECT html,evidence=(
                          SELECT coalesce(jsonb_object_agg(uid,accepted_rev),'{}'::jsonb)
                          FROM runs WHERE experiment=ANY(reports.dependencies) AND accepted_rev>0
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
        file = self.files.get(experiment)
        commit = declaration_commit(file) if file else None
        loaded = _ReportFile(file, ())
        if refresh:
            self._refresh_projections(experiment)
        full = {experiment, *(inc.experiment for inc in loaded.report.include)}
        lines: set[str] = set()
        while True:
            with self.snapshot() as view:
                evidence = _report_evidence(view.db, self.pool, experiment, full, lines)
                # Fence builds finishing out of order on separate web hosts.
                started = view.now

            def require_lines(names: set[str]) -> None:
                if missing := names.difference(evidence.experiments):
                    raise _ReportLines(missing)

            try:
                page = _build_page(
                    experiment,
                    loaded,
                    _ReportRuns(evidence.listing),
                    retained=(),
                    require_lines=require_lines,
                ).page
                break
            except _ReportLines as needed:
                # Authored eval_jobs can compute line references from the stored state.
                # Take a fresh coherent snapshot before resolving any of those lines.
                lines.update(needed.names)
        report = render_report(page, file, commit, built=started)
        with self.pool.connection() as db:
            db.execute(
                """INSERT INTO reports(experiment,html,built_at,declaration,headline,card_chart,runs_label,dependencies,evidence)
                   VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)
                   ON CONFLICT(experiment) DO UPDATE SET html=excluded.html,built_at=excluded.built_at,
                   declaration=excluded.declaration,headline=excluded.headline,card_chart=excluded.card_chart,
                   runs_label=excluded.runs_label,
                   dependencies=excluded.dependencies,evidence=excluded.evidence
                   WHERE reports.built_at<=excluded.built_at""",
                (
                    experiment,
                    report.html,
                    report.built,
                    report.declaration,
                    report.headline,
                    report.card_chart,
                    report.runs_label,
                    list(evidence.experiments),
                    Jsonb(evidence.revisions),
                ),
            )
        return report.html


class Snapshot:
    def __init__(self, db: Connection) -> None:
        self.db = db
        row = db.execute("SELECT now()").fetchone()
        assert row is not None
        self.now: datetime = row[0]

    def open_experiments(self) -> tuple[str, ...]:
        rows = self.db.execute(
            """SELECT DISTINCT experiment FROM runs
               WHERE last_push_at > %s-interval '10 minutes'
               AND state IN ('running','setting_up') ORDER BY experiment""",
            (self.now,),
        )
        return tuple(row[0] for row in rows)

    def rows(self, experiment: str | None, *, observe: bool = False) -> list[RunRow]:
        # Only the full cards render downsampled headlines. The experiment table needs the latest values.
        headline = "headline" if experiment is None and not observe else "NULL AS headline"
        latest = "latest" if experiment is not None else "NULL AS latest"
        where = "" if experiment is None else "WHERE experiment=%s"
        with self.db.cursor(row_factory=dict_row) as cursor:
            rows = cursor.execute(
                f"""SELECT uid,address,experiment,first_push_at,job,state,last_push_at AS received,
                       last_progress_at,reached,attempt_progress AS progress,run_clock,machine,
                       published_rev AS revision,panel_order AS "order",
                       panel_definition || ':' || run_clock AS definition,{headline},{latest}
                    FROM runs {where} ORDER BY experiment,address,first_push_at,uid""",
                () if experiment is None else (experiment,),
            )
            return [RunRow.model_validate(row) for row in rows]

    def report_cards(self, *, observe: bool) -> dict[str, ReportCard]:
        chart = "NULL" if observe else "card_chart"
        return {
            name: ReportCard(at, data)
            for name, at, data in self.db.execute(
                f"SELECT experiment,built_at,{chart} FROM reports"
            )
        }

    def report_index(self) -> dict[str, ReportSummary]:
        return {
            name: ReportSummary(at, declaration, headline, label)
            for name, at, declaration, headline, label in self.db.execute(
                "SELECT experiment,built_at,declaration,headline,runs_label FROM reports"
            )
        }

    def experiments(self) -> set[str]:
        return {r[0] for r in self.db.execute("SELECT DISTINCT experiment FROM runs")}

    def report_ready(self, experiment: str, *, declared: bool) -> bool | None:
        row = self.db.execute(
            """SELECT CASE
                 WHEN EXISTS(SELECT 1 FROM runs WHERE experiment=%s AND job IS NOT NULL) THEN true
                 WHEN %s OR EXISTS(SELECT 1 FROM runs WHERE experiment=%s) THEN false END""",
            (experiment, declared, experiment),
        ).fetchone()
        assert row
        return None if row[0] is None else bool(row[0])

    def detail(
        self, uid: str, *, tab: str, observe: bool, mounted: str | None = None
    ) -> RunDetail | None:
        payload = "NULL"
        if not observe and tab in ("overview", "charts", "curves"):
            payload = "overview" if tab == "overview" else "payload"
        marks = "checkpoints" if not observe and tab in ("overview", "checkpoints") else "NULL"
        join = (
            ""
            if marks == payload == "NULL"
            else "LEFT JOIN run_charts ON run_charts.run_uid=runs.uid"
        )
        args: tuple[str, ...] = (uid,)
        if mounted and payload != "NULL":
            # Publication advances this revision for both evidence and changed panel definitions.
            args = (mounted, uid)
            payload = f"CASE WHEN runs.uid || '-' || published_rev::text <> %s THEN {payload} END"
        attempt = "NULL"
        if not observe and tab != "files":
            attempt = (
                """CASE WHEN repaired_exit IS NULL THEN observation
                     ELSE (repaired_exit || jsonb_build_object('console',CASE
                         WHEN observation::jsonb->'console'->>'complete' = 'true'
                              OR console_position >
                                  coalesce((repaired_exit->'console'->>'position')::bigint,-1)
                         THEN observation::jsonb->'console'
                         ELSE repaired_exit->'console' END))::text END"""
                if tab in ("console", "overview", "config")
                else "CASE WHEN kind='evaluation' THEN coalesce(repaired_exit::text,observation) END"
            )
        files = (
            """ARRAY(SELECT key FROM run_files WHERE run_uid=runs.uid
                 UNION SELECT key FROM run_objects WHERE run_uid=runs.uid ORDER BY key)"""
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
                FROM runs AS source WHERE source.uid=runs.continuation->>'parent_uid'
                  AND source.experiment=runs.experiment AND source.uid<>runs.uid
                  AND source.job IS NOT NULL AND source.kind IS DISTINCT FROM 'evaluation')"""
            if tab == "overview"
            else "NULL"
        )
        with self.db.cursor(row_factory=dict_row) as cursor:
            row = cursor.execute(
                f"""SELECT runs.uid,address,published_rev AS revision,accepted_rev AS evidence_revision,
                           last_push_at AS received,last_progress_at,projection_error AS error,
                           {payload} AS payload,latest_attempt_number AS attempt_number,producer_seq AS sequence,
                           state,summary,reached,attempt_progress AS progress,run_clock,
                           {facts},{parent} AS parent,
                           {attempt} AS attempt,{marks} AS checkpoints,experiment,kind,{files} AS files,
                           runs.storage_root,block_error
                    FROM runs {join} LEFT JOIN attempts ON attempts.run_uid=runs.uid
                        AND attempts.number=runs.latest_attempt_number WHERE runs.uid=%s""",
                args,
            ).fetchone()
        return RunDetail.model_validate(row) if row is not None else None
