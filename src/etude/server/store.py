"""Postgres owns accepted evidence and independently versioned charts for the Etude Server.

Ingest serializes on a run row. Projection reads a committed run snapshot without
holding that lock, then publishes only if its revision still names that evidence.
"""

from __future__ import annotations

import os
import sys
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
from urllib.parse import unquote, urlsplit

from psycopg import Connection
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb
from psycopg_pool import ConnectionPool

from etude.block_file import BlockFile, parse
from etude.cache import Content, ContentMismatch
from etude.carriage import EVAL_BLOCK_PACK, immutable
from etude.checkpoints import CheckpointRecord
from etude.errors import EtudeError, explain
from etude.eval.block import Block
from etude.eval.records import Environment, TournamentRun, find_line_experiments
from etude.identity import resume_conflicts, run_address
from etude.local_files import open_regular_file
from etude.observations import (
    AttemptObservation,
    BlockObservation,
    EvidenceDelivery,
    ObjectObservation,
    ServerGrant,
    evidence_member,
    evidence_prerequisite,
    member_folder,
    required_evidence,
)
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
from etude.records import BUILT_IN_NAMES, RunOutcome, RunRecord, RunWriter, closes_attempt
from etude.report import Report
from etude.run import DeclarationCache, LocatedRun, RunListing
from etude.server.projection import (
    AttemptProgress,
    RunDelivery,
    RunDetail,
    RunRow,
    checkpoint_table,
    mean_pace,
    panel_definition,
    position,
)
from etude.server.reports import (
    ReportBuilds,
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
    verify_artifact,
)
from etude.storage_timeout import StorageUnavailable
from etude.train.block import decode
from etude.train.read import read_located
from etude.train.records import RowTable

_storage_lock = Lock()

# The partial index finds reported gaps. The attempt key covers the separate
# check for missing confirmations, including attempts with no closing push.
_EVIDENCE_STATE = """(
    SELECT CASE
        WHEN bool_or(gaps.delivery @> '{"missing":[{"refused":true}]}'::jsonb) THEN 'incomplete'
        WHEN bool_or(gaps.number=runs.latest_attempt_number)
             OR (runs.state='finished' AND attempts.delivery->'selected'='false'::jsonb) THEN 'pending'
        WHEN count(*)>0 OR (runs.state='finished' AND EXISTS (
            SELECT 1 FROM attempts AS unconfirmed WHERE unconfirmed.run_uid=runs.uid
              AND unconfirmed.delivery->'selected' IS DISTINCT FROM 'true'::jsonb
        )) THEN 'unconfirmed'
    END
    FROM attempts AS gaps WHERE gaps.run_uid=runs.uid
      AND gaps.delivery->'missing' <> '[]'::jsonb
)"""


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
        if self.root.startswith(("s3://", "r2://")):
            scheme, _, path = self.root.partition("://")
            bucket, _, prefix = path.partition("/")
            # Bucket URIs carry literal object keys, including URL punctuation.
            with _storage_lock:
                storage = _open_bucket(f"{scheme}://{bucket}")
            return storage, f"{prefix.rstrip('/')}/{self.key}" if prefix else self.key
        return _LocalRunFiles(unquote(urlsplit(self.root).path)), self.key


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
            if parse(value.key):
                # Metric blocks enter charts and reports only after a full digest check.
                length = min(length, max(0, value.content.size_bytes - start))
                return read_artifact(storage, object_key, value.content, start=start, length=length)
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


@dataclass(frozen=True)
class _ReportRun:
    allocation: int
    files: dict[str, _Evidence]


def _report_files(
    db: Connection, pool: ConnectionPool, experiments: set[str], *, lines_only: bool
) -> dict[str, _ReportRun]:
    # Relative seats only need learner provenance and checkpoint metadata.
    keys = (
        "AND kind IS DISTINCT FROM 'evaluation' AND "
        "(key IN ('run.json','outcome.json') OR starts_with(key,'checkpoints/') "
        r"OR key ~ '^metrics/[0-9a-f]{12}\.json$')"
        if lines_only
        else ""
    )
    files: dict[str, _ReportRun] = {}
    for uid, number, key, digest, at, body in db.execute(
        f"""SELECT uid,latest_attempt_number,key,sha256,modified_at,
                   CASE WHEN NOT starts_with(key,'artifacts/') THEN body END
            FROM runs JOIN run_files ON run_files.run_uid=runs.uid
            WHERE experiment=ANY(%s) AND job IS NOT NULL AND body IS NOT NULL
              AND (NOT (key='outcome.json' OR right(key,13)='/outcome.json')
                   OR attempt_number=latest_attempt_number) {keys}""",
        (sorted(experiments),),
    ):
        files.setdefault(uid, _ReportRun(number, {})).files[key] = (
            _file(digest, at, body)
            if body is not None
            else _Evidence(ObjectVersion(digest, at), _RowTableFile(pool, uid, key, digest))
        )
    return files


def _report_listing(db: Connection, experiment: str, files: dict[str, _ReportRun]) -> RunListing:
    entries: dict[str, _Evidence] = {}
    declarations: DeclarationCache = {}
    folders: dict[str, list[str]] = defaultdict(list)
    for uid, run in sorted(files.items()):
        evidence = run.files
        if (declaration := evidence.get("run.json")) is None:
            continue
        assert isinstance(declaration.value, bytes)
        record = RunRecord.model_validate_json(declaration.value)
        root = uid + "/"
        folders[uid].append(root)
        # The snapshot includes signed allocations even before their recipes open.
        projected = record.model_copy(update={"uid": uid, "attempt_number": run.allocation})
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
            # Keep independent members apart, including historical member declarations without UIDs.
            identity = nested.uid or sha256(folder.encode()).hexdigest()[:32]
            folders[identity].append(folder)
            declarations[folder + "run.json"] = (
                member_file.version,
                nested.model_copy(update={"uid": identity}),
            )
        for key, entry in evidence.items():
            member, _ = evidence_member(key, object_key=isinstance(entry.value, _RunObject))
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
    delivery: tuple[RunDelivery, ...]


def _report_evidence(
    db: Connection, pool: ConnectionPool, experiment: str, full: set[str], extra_lines: set[str]
) -> _ReportEvidence:
    files = _report_files(db, pool, full, lines_only=False)
    tournaments = (
        TournamentRun.model_validate_json(entry.value)
        for run in files.values()
        for key, entry in run.files.items()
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
        files[uid].files[key] = _Evidence(
            ObjectVersion(digest, at, size=size),
            _RunObject(root, key, Content(sha256=digest, size_bytes=size)),
        )
    experiments = tuple(sorted(full | lines))
    revisions: dict[str, int] = {}
    delivery: list[RunDelivery] = []
    for uid, revision, address, state, gap, owner in db.execute(
        f"""SELECT runs.uid,accepted_rev,address,state,{_EVIDENCE_STATE},experiment
            FROM runs LEFT JOIN attempts ON attempts.run_uid=runs.uid
                 AND attempts.number=runs.latest_attempt_number
            WHERE experiment=ANY(%s) AND accepted_rev>0 ORDER BY address,runs.uid""",
        (list(experiments),),
    ):
        revisions[uid] = revision
        if gap and owner in full:
            delivery.append(RunDelivery(uid=uid, address=address, state=state, delivery=gap))
    return _ReportEvidence(
        _report_listing(db, experiment, files), experiments, revisions, tuple(delivery)
    )


class _ReportLines(Exception):
    def __init__(self, names: set[str]) -> None:
        self.names = names


@dataclass(frozen=True)
class _LockedRun:
    current: bool
    kind: str | None


def _lock_run(db: Connection, grant: ServerGrant) -> _LockedRun:
    """Register the signed allocation and serialize evidence for one run."""
    uid, number = grant.run_uid, grant.attempt_number
    db.execute(
        """INSERT INTO runs(uid,address,experiment) VALUES (%s,%s,%s) ON CONFLICT DO NOTHING""",
        (uid, grant.run, grant.experiment),
    )
    row = db.execute(
        "SELECT latest_attempt_number,kind,address FROM runs WHERE uid=%s FOR UPDATE",
        (uid,),
    ).fetchone()
    assert row is not None
    latest, kind, address = row
    if address != grant.run:
        raise EtudeError("run_address_mismatch", 422)
    known = db.execute(
        """SELECT number,attempt_id FROM attempts WHERE run_uid=%s
           AND (number=%s OR attempt_id=%s)""",
        (uid, number, grant.attempt),
    ).fetchone()
    if known is not None:
        if known != (number, grant.attempt):
            raise EtudeError("server_attempt_conflict", 409)
        return _LockedRun(number == latest, kind)
    # Even a duplicate file can be the first contact from an older attempt.
    # Its appearance changes the report's evidence before it sends a receipt.
    db.execute(
        """WITH registered AS (
               INSERT INTO attempts(run_uid,number,attempt_id) VALUES (%s,%s,%s)
               RETURNING run_uid,number
           )
           UPDATE runs SET accepted_rev=accepted_rev+1
           FROM registered WHERE runs.uid=registered.run_uid
             AND latest_attempt_number>registered.number AND accepted_rev>0""",
        (uid, number, grant.attempt),
    )
    if number > latest:
        db.execute(
            """UPDATE runs SET latest_attempt_number=%s,storage_root=%s,last_push_at=now(),
               last_progress_at=NULL,attempt_state=NULL,machine=NULL,attempt_progress=NULL,
               accepted_rev=accepted_rev+(accepted_rev>0)::int,
               block_error=NULL WHERE uid=%s""",
            (number, grant.storage_root, uid),
        )
    return _LockedRun(number > latest, kind)


def _check_member(db: Connection, uid: str, member: str, record: RunRecord | None = None) -> None:
    if not member:
        return
    root = db.execute(
        """SELECT convert_from(body,'UTF8')::jsonb FROM run_files
           WHERE run_uid=%s AND key='run.json'""",
        (uid,),
    ).fetchone()
    if not root:
        raise EtudeError("server_block_prerequisites_pending", 409)
    if member not in (root[0].get("members") or ()):
        raise EtudeError("undeclared_server_member", 409)
    if record and record.experiment != root[0]["experiment"]:
        raise EtudeError("server_member_experiment_mismatch", 422)


@dataclass(frozen=True)
class _RunFile:
    """Facts established by the portable parser before taking the run's write lock."""

    member: str
    record: RunRecord | None
    block: BlockFile | None
    objects: dict[str, Content | None]
    writer: RunWriter | None
    checkpoint: CheckpointRecord | None
    outcome: RunOutcome | None

    def can_fill(self, grant: ServerGrant, name: str) -> bool:
        writer = self.writer
        if writer is None:
            return evidence_prerequisite(name)
        if writer.attempt_number not in (None, grant.attempt_number):
            return False
        if writer.attempt is not None:
            return writer.attempt == grant.attempt
        return writer.attempt_number == grant.attempt_number

    @classmethod
    def read(cls, grant: ServerGrant, key: str, digest: str, body: bytes) -> _RunFile:
        member, name = evidence_member(key)
        block = parse(name)
        objects: dict[str, Content | None] = {}
        record = None
        writer = None
        checkpoint = None
        outcome = None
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
            checkpoint = CheckpointRecord.model_validate_json(body)
            if checkpoint.ordinal > 2**63 - 1:
                raise EtudeError("server_checkpoint_ordinal_out_of_range", 422)
        elif name == "outcome.json":
            outcome = RunOutcome.model_validate_json(body)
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
                if evidence_member(object_key, object_key=True)[0] != member:
                    raise EtudeError("invalid_server_object", 422)
                objects[object_key] = index.pack if file == EVAL_BLOCK_PACK else None
        else:
            writer = RunWriter.model_validate_json(body)
            if name != f"metrics/{writer.writer}.json":
                raise EtudeError("writer_record_name_mismatch", 422)
        return cls(member, record, block, objects, writer, checkpoint, outcome)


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


@dataclass(frozen=True)
class _Seal:
    objects: tuple[ObjectObservation, ...]
    requires_tournament: bool
    verified_copy: bool


@dataclass(frozen=True)
class _SealedObjects:
    attempt_number: int | None
    objects: dict[str, _RunObject]


def _sealed_objects(
    db: Connection, uid: str, objects: tuple[ObjectObservation, ...]
) -> _SealedObjects:
    rows = db.execute(
        """SELECT latest_attempt_number,key,run_objects.storage_root,sha256,size_bytes
           FROM run_objects JOIN runs ON runs.uid=run_objects.run_uid
           WHERE run_uid=%s AND key=ANY(%s)""",
        (uid, [item.key for item in objects]),
    ).fetchall()
    return _SealedObjects(
        rows[0][0] if rows else None,
        {
            key: _RunObject(root, key, Content(sha256=digest, size_bytes=size))
            for _, key, root, digest, size in rows
        },
    )


def _check_sealed_content(
    retained: dict[str, _RunObject], objects: tuple[ObjectObservation, ...]
) -> None:
    if len(retained) != len(objects) or any(
        retained[item.key].content.sha256 != item.sha256
        or retained[item.key].content.size_bytes != item.size_bytes
        for item in objects
    ):
        raise EtudeError("server_evidence_conflict", 409)


def _replay_seal(db: Connection, grant: ServerGrant, seal: _Seal, *, current: bool) -> bool:
    """Check a replay's content and adopt its verified locator under the run lock."""
    uid = grant.run_uid
    retained = _sealed_objects(db, uid, seal.objects).objects
    _check_sealed_content(retained, seal.objects)
    if not current or all(item.root == grant.storage_root for item in retained.values()):
        return False
    if not seal.verified_copy:
        # Another receipt committed this seal after the preflight storage read.
        raise EtudeError("server_block_receipt_changed", 409)
    db.execute(
        """UPDATE run_objects SET storage_root=%s,attempt_number=%s
           WHERE run_uid=%s AND key=ANY(%s)""",
        (grant.storage_root, grant.attempt_number, uid, list(retained)),
    )
    db.execute(
        "UPDATE runs SET accepted_rev=accepted_rev+1,block_error=NULL WHERE uid=%s",
        (uid,),
    )
    return True


def _delivery(observation: AttemptObservation) -> Jsonb | None:
    delivery = observation.delivery
    if observation.phase != "done":
        return None
    if delivery is None:
        delivery = EvidenceDelivery(selected=False)
    missing = []
    for gap in delivery.missing:
        entry: dict[str, str | int | bool] = {"key": gap.key, "refused": gap.refused}
        if block := parse(gap.key):
            entry.update(writer=block.writer, first=block.first, last=block.last)
        missing.append(entry)
    return Jsonb({"selected": delivery.selected, "missing": missing})


class ServerStore:
    def __init__(self, url: str, path: Path | None) -> None:
        self.pool: ConnectionPool[Connection] = ConnectionPool(
            url, min_size=0, max_size=8, open=True
        )
        self._projecting = Lock()
        self._queued: set[str] = set()
        self._projector = ThreadPoolExecutor(
            max_workers=1, thread_name_prefix="etude-server-panels"
        )
        self._closed = False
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
        with self._projecting:
            self._closed = True
            self._queued.clear()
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

    def accept_observation(self, grant: ServerGrant, observation: AttemptObservation) -> None:
        position = observation.console.position if observation.console else -1
        finished = observation.phase == "done"
        body = observation.model_dump_json(exclude={"delivery"})
        delivery = _delivery(observation)
        context = observation.context
        with self.pool.connection() as db:
            run = _lock_run(db, grant)
            if not run.current:
                if observation.delivery is None:
                    raise EtudeError("superseded_attempt", 409)
                # An older publisher can still account for its own sealed evidence.
                db.execute(
                    """WITH receipt AS MATERIALIZED (
                           SELECT delivery,resolve_delivery(run_uid,delivery,%s) AS resolved
                           FROM attempts WHERE run_uid=%s AND number=%s
                       ), changed AS (
                           UPDATE attempts SET delivery=receipt.resolved FROM receipt
                           WHERE run_uid=%s AND number=%s
                             AND receipt.delivery IS DISTINCT FROM receipt.resolved
                           RETURNING 1
                       )
                       UPDATE runs SET accepted_rev=accepted_rev+1
                       WHERE uid=%s AND EXISTS (SELECT 1 FROM changed)""",
                    (
                        delivery,
                        grant.run_uid,
                        grant.attempt_number,
                        grant.run_uid,
                        grant.attempt_number,
                        grant.run_uid,
                    ),
                )
                return
            # Render headers on every tab without reading a retained console or job config.
            label = (
                f"Attempt {grant.attempt_number} of {context.max_attempts}"
                if context.max_attempts is not None
                else f"Attempt {grant.attempt_number}"
            )
            summary = " · ".join(
                part
                for part in (label, context.machine, context.hardware, observation.cause)
                if part
            )
            accepted = db.execute(
                """UPDATE attempts SET producer_seq=%s,console_position=%s,finished=%s,
                   summary=%s,observation=%s,delivery=receipt.resolved
                   FROM (
                       SELECT delivery,resolve_delivery(run_uid,delivery,%s) AS resolved
                       FROM attempts WHERE run_uid=%s AND number=%s
                   ) AS receipt
                   WHERE run_uid=%s AND number=%s
                   AND producer_seq < %s AND console_position <= %s AND (NOT finished OR %s)
                   RETURNING receipt.delivery IS DISTINCT FROM receipt.resolved""",
                (
                    observation.producer_seq,
                    position,
                    finished,
                    summary,
                    body,
                    delivery,
                    grant.run_uid,
                    grant.attempt_number,
                    grant.run_uid,
                    grant.attempt_number,
                    observation.producer_seq,
                    position,
                    finished,
                ),
            ).fetchone()
            if accepted is None:
                # A lost HTTP reply can replay the same snapshot. It was already counted as a push.
                replay = db.execute(
                    """SELECT 1 FROM attempts WHERE run_uid=%s AND number=%s
                       AND observation=%s
                       AND delivery IS NOT DISTINCT FROM resolve_delivery(run_uid,delivery,%s)""",
                    (grant.run_uid, grant.attempt_number, body, delivery),
                ).fetchone()
                if replay:
                    return
                raise EtudeError("server_attempt_conflict", 409)
            state = (
                "finished" if observation.outcome == "succeeded" else observation.outcome
            ) or observation.phase
            db.execute(
                """UPDATE runs SET last_push_at=now(),
                   last_progress_at=coalesce(now()-make_interval(secs => %s),last_progress_at),
                   attempt_state=%s,machine=%s,attempt_progress=%s,accepted_rev=accepted_rev+%s
                   WHERE uid=%s""",
                (
                    observation.progress_idle_seconds,
                    state,
                    observation.context.machine,
                    AttemptProgress.of(observation).model_dump_json(),
                    int(accepted[0]),
                    grant.run_uid,
                ),
            )

    def accept_file(
        self, grant: ServerGrant, key: str, digest: str, modified: datetime, body: bytes
    ) -> None:
        if key.endswith("/block.json"):
            raise EtudeError("server_block_needs_objects", 422)
        self._accept(grant, _RunFile.read(grant, key, digest, body), key, digest, modified, body)

    def accept_block(
        self, grant: ServerGrant, observation: BlockObservation | ObjectObservation
    ) -> None:
        """Admit a block once storage holds the objects it needs.

        Validation refuses before any write. Storage is probed outside the run lock;
        a block whose objects are still uploading is refused as retryable (409).
        """
        key = observation.key
        metric = isinstance(observation, ObjectObservation)
        if not required_evidence(key) or metric != (parse(key) is not None):
            raise EtudeError("invalid_server_block", 422)
        file = None
        if isinstance(observation, BlockObservation):
            body = observation.body.encode()
            if sha256(body).hexdigest() != observation.sha256:
                raise EtudeError("invalid_server_block", 422)
            file = _RunFile.read(grant, key, observation.sha256, body)
            objects = {o.key: o for o in observation.objects}
            if len(objects) != len(observation.objects) or objects.keys() != file.objects.keys():
                raise EtudeError("server_block_objects_mismatch", 422)
            for object_key, pack in file.objects.items():
                found = objects[object_key]
                if pack is not None and pack != Content(
                    sha256=found.sha256, size_bytes=found.size_bytes
                ):
                    raise EtudeError("server_block_pack_mismatch", 422)
            named = observation.objects
            tournament = observation.requires_tournament
        else:
            body = None
            named = (observation,)
            tournament = False
        root = grant.storage_root
        if named and root is None:
            raise EtudeError("server_objects_need_storage", 422)
        prior = _SealedObjects(None, {})
        if named:
            with self.pool.connection() as db:
                prior = _sealed_objects(db, grant.run_uid, named)
        retained = prior.objects
        if retained:
            _check_sealed_content(retained, named)
        stale = prior.attempt_number is not None and prior.attempt_number > grant.attempt_number
        copied = not stale and any(item.root != root for item in retained.values())
        for o in named if metric or not stale else ():
            assert root is not None
            try:
                locator = retained[o.key] if stale and retained else _RunObject(root, o.key, o)
                storage, object_key = locator.location()
                if metric:
                    body = read_artifact(
                        storage,
                        object_key,
                        o,
                        verify_location=not retained or copied,
                    )
                elif copied:
                    verify_artifact(storage, object_key, retained[o.key].content)
                elif not probe_artifact(storage, object_key):
                    raise FileNotFoundError(o.key)
            except ContentMismatch:
                raise EtudeError("server_evidence_conflict", 409) from None
            except Exception as error:
                reason = (
                    None
                    if isinstance(error, FileNotFoundError)
                    else " ".join(explain(error).splitlines())
                )
                with self.pool.connection() as db:
                    db.execute("SELECT uid FROM runs WHERE uid=%s FOR UPDATE", (grant.run_uid,))
                    if reason is None:
                        raise EtudeError("server_block_objects_undelivered", 409) from None
                    # Visible until this attempt verifies storage or a newer one starts.
                    db.execute(
                        """UPDATE runs SET block_error=%s
                           WHERE uid=%s AND latest_attempt_number=%s AND EXISTS(
                               SELECT 1 FROM attempts WHERE run_uid=runs.uid
                               AND number=runs.latest_attempt_number AND attempt_id=%s)""",
                        (reason, grant.run_uid, grant.attempt_number, grant.attempt),
                    )
                kind = "training" if metric else "evaluation"
                print(
                    f"Etude Server: {kind} storage probe failed: {reason}",
                    file=sys.stderr,
                    flush=True,
                )
                raise EtudeError("server_block_storage_unavailable", 503) from None
        assert body is not None
        if file is None:
            file = _RunFile.read(grant, key, observation.sha256, body)
        self._accept(
            grant,
            file,
            key,
            observation.sha256,
            observation.modified_at,
            None if metric else body,
            seal=_Seal(named, tournament, copied),
        )

    def _accept(
        self,
        grant: ServerGrant,
        file: _RunFile,
        key: str,
        digest: str,
        modified: datetime,
        body: bytes | None,
        *,
        seal: _Seal | None = None,
    ) -> None:
        """Retain one validated file, and a block's objects with its index, under the run lock."""
        block = file.block
        uid, number = grant.run_uid, grant.attempt_number
        objects = seal.objects if seal else ()
        result_seal = required_evidence(key)
        with self.pool.connection() as db:
            run = _lock_run(db, grant)
            name = key.removeprefix(file.member + "/") if file.member else key
            fill = not run.current and file.can_fill(grant, name)
            if not immutable(key) and not (run.current or fill):
                raise EtudeError("superseded_attempt", 409)
            record = file.record
            _check_member(db, uid, file.member, record)
            outcome = file.outcome
            evaluation = bool(file.member) or run.kind == "evaluation"
            writer_key = (
                f"metrics/{outcome.writer}.json"
                if outcome is not None and outcome.writer is not None and not evaluation
                else None
            )
            producer = outcome.attempt_number if outcome is not None and evaluation else None
            old: tuple[str, int] | None = None
            located = False
            if writer_key is not None:
                retained = db.execute(
                    """SELECT previous.sha256,previous.attempt_number,writer.body
                       FROM (VALUES (%s::text,%s::text)) AS requested(uid,key)
                       LEFT JOIN run_files previous
                         ON previous.run_uid=requested.uid AND previous.key=requested.key
                       LEFT JOIN run_files writer
                         ON writer.run_uid=requested.uid AND writer.key=%s""",
                    (uid, key, writer_key),
                ).fetchone()
                assert retained is not None
                prior_digest, prior_attempt, writer_body = retained
                if writer_body is not None:
                    producer = RunWriter.model_validate_json(writer_body).attempt_number
                elif number > 1:
                    raise EtudeError("server_block_prerequisites_pending", 409)
                if prior_digest is not None:
                    old = (prior_digest, prior_attempt)
            if outcome is not None:
                if producer is not None and producer > number:
                    raise EtudeError("server_outcome_attempt_mismatch", 422)
                if not closes_attempt(number, producer):
                    return  # A replacement can redeliver the file its predecessor wrote.
            folder = file.member + "/" if file.member else ""
            required: list[str] = []
            if seal is not None and block is None:
                required = ["run.json", folder + "environment.json"]
                if file.member:
                    required.append(folder + "run.json")
                if seal.requires_tournament:
                    required.append(folder + "tournament.json")
            elif fill and record is None:
                required = [folder + "run.json"]
            file_number = number
            if record is not None:
                previous = db.execute(
                    "SELECT sha256,attempt_number,body,modified_at "
                    "FROM run_files WHERE run_uid=%s AND key=%s",
                    (uid, key),
                ).fetchone()
                if previous is not None:
                    prior_digest, prior_number, prior_body, prior_modified = previous
                    if digest == prior_digest:
                        return
                    prior = RunRecord.model_validate_json(prior_body)
                    _check_declaration(prior, record)
                    merged = prior.with_clocks(record.clocks)
                    if not run.current:
                        # A late declaration only contributes its axes.
                        record = merged
                        file_number, modified = prior_number, prior_modified
                    elif merged.clocks != record.clocks:
                        record = record.model_copy(update={"clocks": merged.clocks})
                    if record == prior:
                        return
                    if record is not file.record:
                        body = record.model_dump_json().encode()
                        digest = sha256(body).hexdigest()
            elif required:
                rows = {
                    stored_key: (digest, attempt, located)
                    for stored_key, digest, attempt, located in db.execute(
                        """SELECT key,sha256,attempt_number,body IS NULL FROM run_files
                           WHERE run_uid=%s AND key=ANY(%s)""",
                        (uid, [key, *required]),
                    )
                }
                if not rows.keys() >= set(required):
                    raise EtudeError("server_block_prerequisites_pending", 409)
                if (
                    seal is not None
                    and block is None
                    and not file.member
                    and run.kind != "evaluation"
                ):
                    raise EtudeError("server_block_requires_evaluation", 422)
                if key in rows:
                    prior_digest, prior_attempt, located = rows[key]
                    old = (prior_digest, prior_attempt)
            elif writer_key is None:
                previous = db.execute(
                    "SELECT sha256,attempt_number,body IS NULL FROM run_files WHERE run_uid=%s AND key=%s",
                    (uid, key),
                ).fetchone()
                if previous is not None:
                    prior_digest, prior_attempt, located = previous
                    old = (prior_digest, prior_attempt)
            recovered = run.current and bool(objects)
            if old:
                if fill:
                    return
                if old[0] == digest and (
                    key.rsplit("/", 1)[-1] != "outcome.json" or old[1] == number
                ):
                    if seal is not None and objects and (block is None or located):
                        if _replay_seal(db, grant, seal, current=run.current):
                            return
                    if recovered:
                        db.execute(
                            "UPDATE runs SET block_error=NULL WHERE uid=%s AND block_error IS NOT NULL",
                            (uid,),
                        )
                    return
                if immutable(key):
                    raise EtudeError("server_evidence_conflict", 409)
            checkpoint = file.checkpoint
            allocation = (checkpoint.attempt_number or 0) if checkpoint else None
            if allocation is not None and allocation > number:
                raise EtudeError("server_checkpoint_attempt_mismatch", 422)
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
                    """WITH covered AS (
                           DELETE FROM run_files WHERE run_uid=%s AND writer=%s
                           AND seq_first>=%s AND seq_last<=%s RETURNING run_uid,key
                       )
                       DELETE FROM run_objects USING covered
                       WHERE run_objects.run_uid=covered.run_uid AND run_objects.key=covered.key""",
                    cover[:4],
                )
            if objects:
                db.execute(
                    """INSERT INTO run_objects(run_uid,key,storage_root,sha256,size_bytes,
                                               attempt_number,modified_at)
                       SELECT %s,key,%s,sha256,size_bytes,%s,modified_at
                       FROM unnest(%s::text[],%s::text[],%s::bigint[],%s::timestamptz[])
                           AS o(key,sha256,size_bytes,modified_at)""",
                    (
                        uid,
                        grant.storage_root,
                        number,
                        [o.key for o in objects],
                        [o.sha256 for o in objects],
                        [o.size_bytes for o in objects],
                        [o.modified_at for o in objects],
                    ),
                )
            db.execute(
                """
                INSERT INTO run_files(run_uid,key,sha256,body,attempt_number,modified_at,
                                      writer,seq_first,seq_last,level,checkpoint_ordinal,checkpoint_attempt)
                VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
                ON CONFLICT(run_uid,key) DO UPDATE SET sha256=excluded.sha256,body=excluded.body,
                    attempt_number=excluded.attempt_number,modified_at=excluded.modified_at,
                    checkpoint_ordinal=excluded.checkpoint_ordinal,checkpoint_attempt=excluded.checkpoint_attempt
                """,
                (
                    uid,
                    key,
                    digest,
                    body,
                    file_number,
                    modified,
                    block.writer if block else None,
                    block.first if block else None,
                    block.last if block else None,
                    block.level if block else None,
                    checkpoint.ordinal if checkpoint else None,
                    allocation,
                ),
            )
            kind = run.kind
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
                kind != "evaluation"
                or key in ("run.json", "outcome.json")
                or key.startswith("metrics/")
            )
            # Only a real storage probe from the current attempt can clear the notice.
            db.execute(
                """WITH repairs AS MATERIALIZED (
                       SELECT number,delivery,resolve_delivery(run_uid,delivery,NULL) AS resolved
                       FROM attempts WHERE run_uid=%s AND delivery->'missing' <> '[]'::jsonb AND %s
                   ), repaired AS (
                       UPDATE attempts SET delivery=repairs.resolved FROM repairs
                       WHERE run_uid=%s AND attempts.number=repairs.number
                         AND attempts.delivery->'missing' <> '[]'::jsonb
                         AND repairs.delivery IS DISTINCT FROM repairs.resolved
                   )
                   UPDATE runs SET accepted_rev=accepted_rev+1,
                       projection_rev=projection_rev+%s,
                       last_push_at=CASE WHEN latest_attempt_number=%s THEN now() ELSE last_push_at END,
                       block_error=CASE WHEN %s THEN NULL ELSE block_error END
                   WHERE uid=%s""",
                (uid, result_seal, uid, int(projects), number, recovered, uid),
            )
        if projects and (changed := self._project(uid)):
            self._queue_projections(*changed)

    def _panels(self, experiment: str) -> Report:
        file = self.files.get(experiment)
        if file is None:
            return DEFAULT_REPORT
        with self._reading_declarations:
            accepted = read_report(file, self._declarations.get(file))
            self._declarations[file] = accepted
            return accepted.report

    def _queue_projections(self, experiment: str, definition: str) -> None:
        # Index ranges find changed and failed siblings without walking matching runs.
        with self.pool.connection() as db:
            row = db.execute(
                """SELECT EXISTS(
                       SELECT 1 FROM runs WHERE experiment=%s AND panel_definition<%s
                       UNION ALL
                       SELECT 1 FROM runs WHERE experiment=%s AND panel_definition>%s
                       UNION ALL
                       SELECT 1 FROM runs WHERE experiment=%s
                           AND (published_rev<projection_rev OR projection_error IS NOT NULL)
                   )""",
                (experiment, definition, experiment, definition, experiment),
            ).fetchone()
        assert row is not None
        if not row[0]:
            return
        with self._projecting:
            if self._closed or experiment in self._queued:
                return
            self._queued.add(experiment)
            self._projector.submit(self._reproject, experiment)

    def _reproject(self, experiment: str) -> None:
        with self._projecting:
            self._queued.discard(experiment)
        self._reconcile_projections(experiment)

    def _reconcile_projections(self, experiment: str | None = None) -> None:
        if self._closed:
            return
        try:
            self._refresh_projections(experiment)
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
    ) -> tuple[str, str] | None:
        """Publish one run and return the current training panel definition."""
        with self.snapshot() as view:
            rows = view.db.execute(
                """SELECT projection_rev,key,sha256,modified_at,body,attempt_number,latest_attempt_number,
                          projected_run_files.storage_root,size_bytes
                   FROM runs LEFT JOIN projected_run_files ON runs.uid=projected_run_files.run_uid
                     AND (kind IS DISTINCT FROM 'evaluation'
                          OR key IN ('run.json','outcome.json') OR starts_with(key,'metrics/'))
                   WHERE runs.uid=%s""",
                (uid,),
            ).fetchall()
            assert rows
            revision, allocation = rows[0][0], rows[0][6]
            if expected_revision is not None and expected_revision != revision:
                return None
            outcome_attempt = next((row[5] for row in rows if row[1] == "outcome.json"), None)
            storage = EvidenceSnapshot(
                view.db,
                uid,
                {
                    key: _file(digest, at, body)
                    if body is not None
                    else _Evidence(
                        ObjectVersion(digest, at, size=size),
                        _RunObject(root, key, Content(sha256=digest, size_bytes=size)),
                    )
                    for _, key, digest, at, body, _, _, root, size in rows
                    if key
                },
            )
        file_state = None
        try:
            record = RunRecord.model_validate_json(storage.get("run.json"))
            run = LocatedRun(
                name=record.name,
                file=record.model_copy(update={"uid": uid, "attempt_number": allocation}),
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
            if file_state is None and outcome_attempt is not None:
                file_state = RunOutcome.model_validate_json(storage.get("outcome.json")).state
        with self.pool.connection() as db:
            if error is not None:
                db.execute(
                    """UPDATE runs SET projection_error=%s,outcome_attempt=%s,file_state=%s
                       WHERE uid=%s AND projection_rev=%s""",
                    (error, outcome_attempt, file_state, uid, revision),
                )
                return None
            published = db.execute(
                """UPDATE runs SET published_rev=projection_rev,projection_error=NULL,outcome_attempt=%s,file_state=%s,
                       reached=%s,headline=%s,latest=%s,panel_order=%s,panel_definition=%s,run_clock=%s,
                       continuation=%s,pace=%s
                   WHERE uid=%s AND projection_rev=%s""",
                (
                    outcome_attempt,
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
                return None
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
            if definition is not None:
                return record.experiment, definition
            return None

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
        else:
            # A declaration edited since the last build also redraws sibling panels, off this request.
            self._queue_projections(experiment, panel_definition(loaded.report))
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
        report = render_report(page, file, commit, delivery=evidence.delivery)
        with self.pool.connection() as db:
            db.execute(
                """INSERT INTO reports(experiment,html,built_at,declaration,headline,runs_label,dependencies,evidence)
                   VALUES (%s,%s,%s,%s,%s,%s,%s,%s)
                   ON CONFLICT(experiment) DO UPDATE SET html=excluded.html,built_at=excluded.built_at,
                   declaration=excluded.declaration,headline=excluded.headline,runs_label=excluded.runs_label,
                   dependencies=excluded.dependencies,evidence=excluded.evidence
                   WHERE reports.built_at<=excluded.built_at""",
                (
                    experiment,
                    report.html,
                    started,
                    report.declaration,
                    report.headline,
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

    def rows(self, experiment: str | None) -> list[RunRow]:
        # Cards need downsampled headlines; the experiment table only needs their latest values.
        # Definitions are shared across a report, but only like clocks can share a chart.
        panel = "headline,NULL" if experiment is None else "NULL,latest"
        where = "" if experiment is None else "WHERE experiment=%s"
        rows = self.db.execute(
            f"""SELECT experiment,address,job,state,last_push_at,last_progress_at,
                   reached,attempt_progress,run_clock,machine,panel_order,
                   panel_definition || ':' || run_clock,{panel},uid,first_push_at
                FROM runs {where} ORDER BY experiment,address,first_push_at,uid""",
            () if experiment is None else (experiment,),
        )
        return [
            RunRow(
                experiment=row[0],
                address=row[1],
                job=row[2],
                state=row[3],
                received=row[4],
                last_progress_at=row[5],
                position=_position(row[6], row[7], row[8]),
                machine=row[9],
                order=row[10],
                definition=row[11],
                headline=row[12],
                latest=row[13],
                uid=row[14],
                first_push_at=row[15],
            )
            for row in rows
        ]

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
                "observation"
                if tab in ("console", "overview", "config")
                else "CASE WHEN kind='evaluation' THEN observation END"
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
                           runs.storage_root,block_error,{_EVIDENCE_STATE} AS delivery
                    FROM runs {join} LEFT JOIN attempts ON attempts.run_uid=runs.uid
                        AND attempts.number=runs.latest_attempt_number WHERE runs.uid=%s""",
                args,
            ).fetchone()
        if row is None:
            return None
        progress = AttemptProgress.model_validate(row["progress"]) if row["progress"] else None
        row["progress"] = progress
        row["position"] = position(row["reached"], progress, row["run_clock"])
        row["payload"] = row["payload"] or None
        if row["attempt"] is not None:
            row["attempt"] = AttemptObservation.model_validate_json(row["attempt"])
        return RunDetail.model_validate(row)


def _position(
    reached: dict[str, float] | None, progress: dict[str, object] | None, run_clock: str | None
) -> str:
    """Format the clock facts psycopg decoded from `runs.reached` and `runs.attempt_progress`."""
    live = AttemptProgress.model_validate(progress) if progress else None
    return position(reached, live, run_clock)
