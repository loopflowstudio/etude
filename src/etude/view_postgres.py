"""Postgres owns accepted evidence and independently versioned charts for the hosted view.

Ingest serializes on a run row. Projection reads a committed run snapshot without
holding that lock, then publishes only if its revision still names that evidence.
"""

from __future__ import annotations

import os
import sys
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

from alembic import command
from alembic.config import Config
from alembic.script import ScriptDirectory
from psycopg import Connection
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb
from psycopg_pool import ConnectionPool
from sqlalchemy import create_engine
from sqlalchemy.engine import make_url

from etude.block_file import BlockFile, parse
from etude.cache import Content, ContentMismatch
from etude.carriage import EVAL_BLOCK_PACK, immutable
from etude.checkpoints import CheckpointRecord
from etude.errors import EtudeError, explain
from etude.eval.block import Block
from etude.eval.records import Environment, TournamentRun, find_line_experiments
from etude.identity import run_address
from etude.local_files import open_regular_file
from etude.observations import (
    AttemptObservation,
    ObjectObservation,
    ViewGrant,
    evidence_member,
    member_folder,
)
from etude.page import (
    DEFAULT_REPORT,
    Pages,
    ReportDeclaration,
    _build_page,
    _ReportFile,
    read_report,
    run_chart_data,
)
from etude.records import BUILT_IN_NAMES, RunOutcome, RunRecord, RunWriter
from etude.report import Report
from etude.run import LocatedRun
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
from etude.view import (
    ReportBuilds,
    ReportSummary,
    RunDetail,
    RunRow,
    attempt_position,
    checkpoint_table,
    declaration_commit,
    discover_files,
    format_position,
    panel_definition,
    render_report,
    stale_report,
)


def _migrations() -> Config:
    cfg = Config()
    cfg.set_main_option("script_location", str(Path(__file__).with_name("view_migrations")))
    return cfg


def upgrade(url: str) -> None:
    engine = create_engine(make_url(url).set(drivername="postgresql+psycopg"))
    try:
        with engine.begin() as connection:
            cfg = _migrations()
            cfg.attributes["connection"] = connection
            command.upgrade(cfg, "head")
    finally:
        engine.dispose()


_storage_lock = Lock()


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
class _Evidence:
    version: ObjectVersion
    value: bytes | _RunObject


class EvidenceSnapshot:
    """Committed evidence only. Fetch threads share bytes and locators without a database."""

    name = "Hosted push feed"

    def __init__(self, db: Connection, scope: str, entries: dict[str, _Evidence]) -> None:
        self._entries: Mapping[str, _Evidence] = MappingProxyType(entries)
        info = db.info
        location = sha256(f"{info.host}/{info.port}/{info.dbname}".encode()).hexdigest()[:20]
        self._uri = f"etude-view://{location}/{scope}/"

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
            try:
                storage, object_key = value.location()
                return read_artifact(storage, object_key, value.content)
            except ContentMismatch as error:
                raise ContentMismatch(f"{key}: {error}") from None
            except (EtudeError, OSError) as error:
                raise StorageUnavailable(f"{key}: {error}") from None
        return value

    def get_range(self, key: str, start: int, length: int) -> bytes:
        value = self._entry(key).value
        if isinstance(value, _RunObject):
            try:
                storage, object_key = value.location()
                return storage.get_range(object_key, start, length)
            except (EtudeError, OSError) as error:
                raise StorageUnavailable(f"{key}: {error}") from None
        return value[start : start + length]

    def uri(self, key: str) -> str:
        return self._uri + key

    def put(self, key: str, data: bytes) -> None:
        raise TypeError("view evidence is read-only")

    def put_file(self, key: str, path: Path) -> None:
        raise TypeError("view evidence is read-only")

    def delete(self, key: str) -> bool:
        raise TypeError("view evidence is read-only")


def _file(digest: str, at: datetime, body: bytes) -> _Evidence:
    return _Evidence(ObjectVersion(digest, at), body)


def _report_files(
    db: Connection, experiments: set[str], *, lines_only: bool
) -> dict[str, _Evidence]:
    # Relative seats only need learner provenance and checkpoint metadata.
    keys = (
        "AND kind IS DISTINCT FROM 'evaluation' AND "
        "(key IN ('run.json','outcome.json') OR starts_with(key,'checkpoints/'))"
        if lines_only
        else ""
    )
    return {
        f"{address.replace('/', '!')}/{address}/{key}": _file(digest, at, body)
        for address, key, digest, at, body in db.execute(
            f"""SELECT address,key,sha256,modified_at,body FROM runs JOIN run_files USING(address)
                WHERE experiment=ANY(%s) {keys}""",
            (sorted(experiments),),
        )
    }


@dataclass(frozen=True)
class _ReportEvidence:
    storage: EvidenceSnapshot
    experiments: tuple[str, ...]
    revisions: dict[str, int]


def _report_evidence(
    db: Connection, experiment: str, full: set[str], extra_lines: set[str]
) -> _ReportEvidence:
    entries = _report_files(db, full, lines_only=False)
    tournaments = (
        TournamentRun.model_validate_json(entry.value)
        for key, entry in entries.items()
        if key.endswith("/tournament.json") and isinstance(entry.value, bytes)
    )
    lines = (find_line_experiments(tournaments) | extra_lines) - full
    if lines:
        entries.update(_report_files(db, lines, lines_only=True))
    for address, key, root, digest, size, at in db.execute(
        """SELECT address,key,run_objects.storage_root,sha256,size_bytes,modified_at
           FROM runs JOIN run_objects USING(address) WHERE experiment=ANY(%s) AND visible""",
        (sorted(full),),
    ):
        entries[f"{address.replace('/', '!')}/{address}/{key}"] = _Evidence(
            ObjectVersion(digest, at, size=size),
            _RunObject(root, key, Content(sha256=digest, size_bytes=size)),
        )
    experiments = tuple(sorted(full | lines))
    revisions: dict[str, int] = dict(
        db.execute(
            "SELECT address,accepted_rev FROM runs WHERE experiment=ANY(%s) AND accepted_rev>0",
            (list(experiments),),
        ).fetchall()
    )
    return _ReportEvidence(EvidenceSnapshot(db, experiment, entries), experiments, revisions)


class _ReportLines(Exception):
    def __init__(self, names: set[str]) -> None:
        self.names = names


@dataclass(frozen=True)
class _LockedRun:
    attempt_number: int
    kind: str | None
    run_clock: str | None
    projected: bool


def _lock_run(db: Connection, grant: ViewGrant) -> _LockedRun:
    """All evidence for an address is ordered by the same row lock."""
    db.execute(
        """INSERT INTO runs(address,experiment,latest_attempt_number,storage_root)
           VALUES (%s,%s,%s,%s) ON CONFLICT DO NOTHING""",
        (grant.run, grant.experiment, grant.attempt_number, grant.storage_root),
    )
    row = db.execute(
        """SELECT latest_attempt_number,kind,run_clock,published_rev>0 FROM runs
           WHERE address=%s FOR UPDATE""",
        (grant.run,),
    ).fetchone()
    assert row is not None
    if grant.attempt_number > row[0]:
        db.execute(
            """UPDATE runs SET latest_attempt_number=%s,storage_root=%s,last_push_at=now(),
               last_progress_at=NULL,attempt_state=NULL,machine=NULL,attempt_position=NULL
               WHERE address=%s""",
            (grant.attempt_number, grant.storage_root, grant.run),
        )
    return _LockedRun(max(int(row[0]), grant.attempt_number), row[1], row[2], row[3])


def _check_member(
    db: Connection, address: str, member: str, record: RunRecord | None = None
) -> None:
    if not member:
        return
    root = db.execute(
        """SELECT convert_from(body,'UTF8')::jsonb FROM run_files
           WHERE address=%s AND key='run.json'""",
        (address,),
    ).fetchone()
    if not root or member not in (root[0].get("members") or ()):
        raise EtudeError("undeclared_view_member", 409)
    if record and record.experiment != root[0]["experiment"]:
        raise EtudeError("view_member_experiment_mismatch", 422)


@dataclass(frozen=True)
class _RunFile:
    """Facts established by the portable parser before taking the run's write lock."""

    member: str
    record: RunRecord | None
    block: BlockFile | None
    objects: dict[str, Content | None]

    @classmethod
    def read(cls, grant: ViewGrant, key: str, digest: str, body: bytes) -> _RunFile:
        member, name = evidence_member(key)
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
        elif name.startswith("checkpoints/"):
            CheckpointRecord.model_validate_json(body)
        elif name == "outcome.json":
            RunOutcome.model_validate_json(body)
        elif name.startswith("artifacts/"):
            if name != f"artifacts/{digest}.json":
                raise EtudeError("view_artifact_digest_mismatch", 422)
            RowTable.model_validate_json(body)
        elif name == "environment.json":
            Environment.model_validate_json(body)
        elif name == "tournament.json":
            TournamentRun.model_validate_json(body, context={"experiment": grant.experiment})
        elif name.endswith("/block.json"):
            index = Block.model_validate_json(body, context={"experiment": grant.experiment})
            if name != f"blocks/{index.name}/block.json":
                raise EtudeError("view_block_name_mismatch", 422)
            folder = key.rsplit("/", 1)[0]
            for file in index.files:
                object_key = f"{folder}/{file}"
                if evidence_member(object_key, object_key=True)[0] != member:
                    raise EtudeError("invalid_view_object", 422)
                objects[object_key] = index.pack if file == EVAL_BLOCK_PACK else None
        else:
            writer = RunWriter.model_validate_json(body)
            if name != f"metrics/{writer.writer}.json":
                raise EtudeError("writer_record_name_mismatch", 422)
        return cls(member, record, block, objects)


class PostgresView:
    def __init__(self, url: str, path: Path | None) -> None:
        self.pool: ConnectionPool[Connection] = ConnectionPool(
            url, min_size=0, max_size=8, open=True
        )
        self._projecting = Lock()
        self._queued: set[str] = set()
        self._projector = ThreadPoolExecutor(max_workers=1, thread_name_prefix="etude-view-panels")
        self._closed = False
        try:
            with self.pool.connection() as db:
                revision = db.execute("SELECT to_regclass('alembic_version')").fetchone()
                current = (
                    revision
                    and revision[0]
                    and db.execute("SELECT version_num FROM alembic_version").fetchone()
                )
                if current != (ScriptDirectory.from_config(_migrations()).get_current_head(),):
                    raise ValueError("hosted view schema needs etude view-upgrade")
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
            self.files = discover_files(self.path, self.files)
        except Exception as error:
            print(f"Experiment files: {explain(error)}", file=sys.stderr, flush=True)

    def accept_observation(self, grant: ViewGrant, observation: AttemptObservation) -> None:
        number = grant.attempt_number
        position = observation.console.position if observation.console else -1
        finished = observation.phase == "done"
        body = observation.model_dump_json()
        context = observation.context
        # Render headers on every tab without reading a retained console or job config.
        summary = " · ".join(
            part
            for part in (
                f"Attempt {number} of {context.max_attempts}",
                context.machine,
                str(context.hardware) if context.hardware else "",
                observation.cause,
            )
            if part
        )
        with self.pool.connection() as db:
            run = _lock_run(db, grant)
            if number < run.attempt_number:
                raise EtudeError("superseded_attempt", 409)
            accepted = db.execute(
                """INSERT INTO attempts(address,number,attempt_id,producer_seq,console_position,finished,summary,observation)
                   VALUES (%s,%s,%s,%s,%s,%s,%s,%s)
                   ON CONFLICT(address,number) DO UPDATE SET producer_seq=excluded.producer_seq,
                   console_position=excluded.console_position,finished=excluded.finished,
                   summary=excluded.summary,observation=excluded.observation
                   WHERE attempts.attempt_id=excluded.attempt_id
                     AND attempts.producer_seq < excluded.producer_seq
                     AND attempts.console_position <= excluded.console_position
                     AND (NOT attempts.finished OR excluded.finished)
                   RETURNING xmax = 0""",
                (
                    grant.run,
                    number,
                    grant.attempt,
                    observation.producer_seq,
                    position,
                    finished,
                    summary,
                    body,
                ),
            )
            if not accepted.rowcount:
                # A lost HTTP reply can replay the same snapshot. It was already counted as a push.
                replay = db.execute(
                    """SELECT 1 FROM attempts WHERE address=%s AND number=%s
                       AND attempt_id=%s AND observation=%s""",
                    (grant.run, number, grant.attempt, body),
                ).fetchone()
                if replay:
                    return
                raise EtudeError("view_attempt_conflict", 409)
            # xmax is 0 only for an inserted row: the attempt's first observation.
            # Its target joins the sealed position, which a projection formats.
            (first,) = accepted.fetchone() or (False,)
            reproject = (
                bool(first)
                and context.until is not None
                and run.projected
                and run.kind != "evaluation"
            )
            state = (
                ("delivering" if observation.awaiting_delivery else "finished")
                if observation.outcome == "succeeded"
                else observation.outcome or observation.phase
            )
            db.execute(
                """UPDATE runs SET last_push_at=now(),
                   last_progress_at=coalesce(now()-make_interval(secs => %s),last_progress_at),
                   attempt_state=%s,machine=%s,attempt_position=%s,
                   projection_rev=projection_rev+%s
                   WHERE address=%s""",
                (
                    observation.progress_idle_seconds,
                    state,
                    observation.context.machine,
                    attempt_position(observation, run.run_clock),
                    int(reproject),
                    grant.run,
                ),
            )
        if reproject:
            self._project(grant.run)

    def accept_file(
        self, grant: ViewGrant, key: str, digest: str, modified: datetime, body: bytes
    ) -> None:
        file = _RunFile.read(grant, key, digest, body)
        block = file.block
        address = grant.run
        if file.objects:
            self._probe_objects(address, file.objects)
        with self.pool.connection() as db:
            run = _lock_run(db, grant)
            if not immutable(key) and grant.attempt_number < run.attempt_number:
                raise EtudeError("superseded_attempt", 409)
            _check_member(db, address, file.member, file.record)
            old = db.execute(
                "SELECT sha256,attempt_number FROM run_files WHERE address=%s AND key=%s",
                (address, key),
            ).fetchone()
            if old:
                if old[0] == digest and (key != "outcome.json" or old[1] == grant.attempt_number):
                    return
                if immutable(key):
                    raise EtudeError("view_evidence_conflict", 409)
            if file.objects:
                db.execute(
                    "UPDATE run_objects SET visible=true WHERE address=%s AND key=ANY(%s) AND NOT visible",
                    (address, list(file.objects)),
                )
            if block:
                cover = (
                    address,
                    block.writer,
                    block.first,
                    block.last,
                    block.first,
                    block.last,
                    block.level,
                )
                # Same ordering as block_file.select: wider coverage, then higher level.
                if db.execute(
                    """SELECT 1 FROM run_files WHERE address=%s AND writer=%s
                       AND seq_first<=%s AND seq_last>=%s
                       AND (seq_first<>%s OR seq_last<>%s OR level>=%s) LIMIT 1""",
                    cover,
                ).fetchone():
                    return
                db.execute(
                    """DELETE FROM run_files WHERE address=%s AND writer=%s
                       AND seq_first>=%s AND seq_last<=%s""",
                    cover[:4],
                )
            db.execute(
                """
                INSERT INTO run_files(address,key,sha256,body,attempt_number,modified_at,
                                      writer,seq_first,seq_last,level)
                VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
                ON CONFLICT(address,key) DO UPDATE SET sha256=excluded.sha256,body=excluded.body,
                    attempt_number=excluded.attempt_number,modified_at=excluded.modified_at
                """,
                (
                    address,
                    key,
                    digest,
                    body,
                    grant.attempt_number,
                    modified,
                    block.writer if block else None,
                    block.first if block else None,
                    block.last if block else None,
                    block.level if block else None,
                ),
            )
            kind = run.kind
            if (record := file.record) and not file.member:
                kind = record.kind
                db.execute(
                    "UPDATE runs SET experiment=%s,job=%s,kind=%s WHERE address=%s",
                    (
                        record.experiment or address,
                        record.job_name or record.name,
                        kind,
                        address,
                    ),
                )
            # Report freshness includes every file. An eval table, block index
            # or member file cannot change the run's own status projection.
            projects = not file.member and (
                kind != "evaluation"
                or key in ("run.json", "outcome.json")
                or key.startswith("metrics/")
            )
            db.execute(
                """UPDATE runs SET accepted_rev=accepted_rev+1,
                       projection_rev=projection_rev+%s,
                       last_push_at=CASE WHEN latest_attempt_number=%s THEN now() ELSE last_push_at END
                   WHERE address=%s""",
                (int(projects), grant.attempt_number, address),
            )
        if projects and (changed := self._project(address)):
            self._queue_projections(*changed)

    def accept_object(self, grant: ViewGrant, observation: ObjectObservation) -> None:
        if grant.storage_root is None:
            raise EtudeError("view_objects_need_storage", 422)
        member, _ = evidence_member(observation.key, object_key=True)
        with self.pool.connection() as db:
            _lock_run(db, grant)
            _check_member(db, grant.run, member)
            staged = db.execute(
                """INSERT INTO run_objects(address,key,storage_root,sha256,size_bytes,attempt_number,modified_at)
                   VALUES (%s,%s,%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING""",
                (
                    grant.run,
                    observation.key,
                    grant.storage_root,
                    observation.sha256,
                    observation.size_bytes,
                    grant.attempt_number,
                    observation.modified_at,
                ),
            )
            if staged.rowcount:
                return
            row = db.execute(
                "SELECT sha256,size_bytes FROM run_objects WHERE address=%s AND key=%s",
                (grant.run, observation.key),
            ).fetchone()
            if row != (observation.sha256, observation.size_bytes):
                raise EtudeError("view_object_conflict", 409)

    def _probe_objects(self, address: str, expected: dict[str, Content | None]) -> None:
        # Registrations are immutable. Release the connection before probing storage;
        # visibility changes only in the transaction that commits the sealed index.
        with self.pool.connection() as db:
            rows = db.execute(
                """SELECT key,storage_root,sha256,size_bytes,visible FROM run_objects
                   WHERE address=%s AND key=ANY(%s)""",
                (address, list(expected)),
            ).fetchall()
        if len(rows) != len(expected):
            raise EtudeError("view_block_objects_missing", 409)
        for key, root, digest, size, visible in rows:
            content = Content(sha256=digest, size_bytes=size)
            if expected[key] is not None and expected[key] != content:
                raise EtudeError("view_block_pack_mismatch", 409)
            if visible:
                continue
            try:
                storage, object_key = _RunObject(root, key, content).location()
                if not probe_artifact(storage, object_key):
                    raise FileNotFoundError(key)
            except FileNotFoundError:
                raise EtudeError("view_block_objects_undelivered", 409) from None
            except Exception as error:
                print(
                    "hosted view: evaluation storage probe failed: "
                    + " ".join(explain(error).splitlines()),
                    file=sys.stderr,
                    flush=True,
                )
                raise EtudeError("view_block_storage_unavailable", 503) from None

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
            print("hosted view: " + explain(error), file=sys.stderr, flush=True)

    def _refresh_projections(self, experiment: str | None = None) -> None:
        # Find changed definitions from small summaries before reading any metric blocks.
        where = "AND experiment=%s" if experiment is not None else ""
        args: tuple[str, ...] = (experiment,) if experiment is not None else ()
        with self.pool.connection() as db:
            rows = db.execute(
                f"""SELECT address,experiment,kind,panel_definition,projection_rev,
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
            for address, _, _, previous, revision, pending in siblings:
                if self._closed:
                    return
                if not pending and previous == definition:
                    continue
                # Fence concurrent projections and preserve a new ingest's ownership of its run.
                with self.pool.connection() as db:
                    row = db.execute(
                        """UPDATE runs SET projection_rev=projection_rev+1
                           WHERE address=%s AND projection_rev=%s RETURNING projection_rev""",
                        (address, revision),
                    ).fetchone()
                if row is not None:
                    self._project(address, report=report, expected_revision=row[0])

    def _project(
        self, address: str, *, report: Report | None = None, expected_revision: int | None = None
    ) -> tuple[str, str] | None:
        """Publish one run and return the current training panel definition."""
        with self.snapshot() as view:
            rows = view.db.execute(
                """SELECT projection_rev,key,sha256,modified_at,body,attempt_number
                   FROM runs LEFT JOIN run_files ON runs.address=run_files.address
                     AND (kind IS DISTINCT FROM 'evaluation'
                          OR key IN ('run.json','outcome.json') OR starts_with(key,'metrics/'))
                   WHERE runs.address=%s""",
                (address,),
            ).fetchall()
            assert rows
            revision = rows[0][0]
            if expected_revision is not None and expected_revision != revision:
                return None
            outcome_attempt = next((row[5] for row in rows if row[1] == "outcome.json"), None)
            latest = view.db.execute(
                "SELECT observation FROM attempts WHERE address=%s ORDER BY number DESC LIMIT 1",
                (address,),
            ).fetchone()
            until = (
                AttemptObservation.model_validate_json(latest[0]).context.until if latest else None
            )
            storage = EvidenceSnapshot(
                view.db,
                address,
                {key: _file(digest, at, body) for _, key, digest, at, body, _ in rows if key},
            )
        file_state = None
        try:
            record = RunRecord.model_validate_json(storage.get("run.json"))
            run = LocatedRun(name=address.rsplit("/", 1)[-1], file=record, folders=("",))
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
            # Sealed progress leads the live attempt's; an evaluation's match tally leads instead.
            target = until if until and until.clock in data.reached else None
            position = "" if evaluation else format_position(data.reached, clock, target)
            error = None
        except (Exception, SystemExit) as exc:
            charts, error = None, explain(exc)
            if file_state is None and outcome_attempt is not None:
                file_state = RunOutcome.model_validate_json(storage.get("outcome.json")).state
        with self.pool.connection() as db:
            if error is not None:
                db.execute(
                    """UPDATE runs SET projection_error=%s,outcome_attempt=%s,file_state=%s
                       WHERE address=%s AND projection_rev=%s""",
                    (error, outcome_attempt, file_state, address, revision),
                )
                return None
            published = db.execute(
                """UPDATE runs SET published_rev=projection_rev,projection_error=NULL,outcome_attempt=%s,file_state=%s,
                       position=%s,headline=%s,latest=%s,panel_order=%s,panel_definition=%s,run_clock=%s
                   WHERE address=%s AND projection_rev=%s""",
                (
                    outcome_attempt,
                    file_state,
                    position,
                    headline.model_dump_json(exclude_defaults=True) if headline else None,
                    " · ".join(headline.latest()) if headline else None,
                    headline.order if headline else None,
                    definition,
                    clock,
                    address,
                    revision,
                ),
            )
            if not published.rowcount:
                return None
            if not evaluation:
                # Keep checkpoints available while the run waits for its first block.
                db.execute(
                    """
                    INSERT INTO run_charts(address,overview,payload,checkpoints) VALUES (%s,%s,%s,%s)
                    ON CONFLICT(address) DO UPDATE SET overview=excluded.overview,payload=excluded.payload, checkpoints=excluded.checkpoints
                    """,
                    (
                        address,
                        charts.overview if charts else "",
                        charts.payload if charts else "",
                        checkpoints,
                    ),
                )
            if definition is not None:
                return record.experiment, definition
            return None

    @contextmanager
    def snapshot(self) -> Iterator[PostgresSnapshot]:
        with self.pool.connection() as db:
            db.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            yield PostgresSnapshot(db)

    def report(self, experiment: str, *, refresh: bool) -> str:
        saved = None
        if not refresh:
            with self.pool.connection() as db:
                saved = db.execute(
                    """SELECT html,evidence=(
                          SELECT coalesce(jsonb_object_agg(address,accepted_rev),'{}'::jsonb)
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
                evidence = _report_evidence(view.db, experiment, full, lines)
                # Fence builds finishing out of order on separate web hosts.
                started = view.now

            def require_lines(names: set[str]) -> None:
                if missing := names.difference(evidence.experiments):
                    raise _ReportLines(missing)

            try:
                page = _build_page(
                    experiment,
                    loaded,
                    Pages(evidence.storage, local=False)._listings(),
                    require_lines=require_lines,
                ).page
                break
            except _ReportLines as needed:
                # Authored eval_jobs can compute line references from the stored state.
                # Take a fresh coherent snapshot before resolving any of those lines.
                lines.update(needed.names)
        report = render_report(page, file, commit)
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


class PostgresSnapshot:
    def __init__(self, db: Connection) -> None:
        self.db = db
        row = db.execute("SELECT now()").fetchone()
        assert row is not None
        self.now: datetime = row[0]

    def open_experiments(self) -> tuple[str, ...]:
        rows = self.db.execute(
            """SELECT DISTINCT experiment FROM runs
               WHERE last_push_at > %s-interval '10 minutes'
               AND state IN ('running','setting_up','delivering') ORDER BY experiment""",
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
                   coalesce(nullif(position,''),attempt_position),machine,panel_order,
                   panel_definition || ':' || run_clock,{panel}
                FROM runs {where} ORDER BY experiment,address""",
            () if experiment is None else (experiment,),
        )
        return [RunRow(*row) for row in rows]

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
        self, address: str, *, tab: str, observe: bool, mounted: str | None = None
    ) -> RunDetail | None:
        payload = "NULL"
        if not observe and tab in ("overview", "charts", "curves"):
            payload = "overview" if tab == "overview" else "payload"
        marks = "checkpoints" if not observe and tab in ("overview", "checkpoints") else "NULL"
        join = "" if marks == payload == "NULL" else "LEFT JOIN run_charts USING(address)"
        args: tuple[str, ...] = (address,)
        if mounted and payload != "NULL":
            # Publication advances this revision for both evidence and changed panel definitions.
            args = (mounted, address)
            payload = f"CASE WHEN published_rev::text<>%s THEN {payload} END"
        attempt = "NULL"
        if not observe and tab != "files":
            attempt = (
                "observation"
                if tab in ("console", "overview", "config")
                else "CASE WHEN kind='evaluation' THEN observation END"
            )
        files = (
            """ARRAY(SELECT key FROM run_files WHERE address=runs.address
                 UNION ALL SELECT key FROM run_objects WHERE address=runs.address AND visible ORDER BY key)"""
            if tab == "files" and not observe
            else "ARRAY[]::text[]"
        )
        unverified = (
            f"(kind='evaluation' OR {'true' if tab == 'files' else 'false'}) AND EXISTS "
            "(SELECT 1 FROM run_objects WHERE address=runs.address AND NOT visible)"
        )
        with self.db.cursor(row_factory=dict_row) as cursor:
            row = cursor.execute(
                f"""SELECT published_rev AS revision,accepted_rev AS evidence_revision,
                           last_push_at AS received,last_progress_at,projection_error AS error,
                           {payload} AS payload,latest_attempt_number AS attempt_number,producer_seq AS sequence,
                           state,summary,coalesce(nullif(position,''),attempt_position) AS position,
                           {attempt} AS attempt,{marks} AS checkpoints,experiment,kind,{files} AS files,
                           runs.storage_root,
                           coalesce({unverified},false) AS unverified_blocks
                    FROM runs {join} LEFT JOIN attempts ON attempts.address=runs.address
                        AND attempts.number=runs.latest_attempt_number WHERE runs.address=%s""",
                args,
            ).fetchone()
        if row is None:
            return None
        row["payload"] = row["payload"] or None
        if row["attempt"] is not None:
            row["attempt"] = AttemptObservation.model_validate_json(row["attempt"])
        return RunDetail.model_validate(row)
