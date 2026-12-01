"""Live run and experiment pages for the local index and hosted push feed.

ChartIndex joins discovered metadata and launcher standing through state_of.
Chart readers publish sealed measurements independently, one experiment at a
time. EtudeServer accepts worker updates and renders committed Postgres
snapshots. Both modes build reports on demand.
"""

from __future__ import annotations

import fcntl
import json
import re
import shlex
import signal
import socket
import sqlite3
import subprocess
import sys
import threading
import time
from collections import Counter, defaultdict
from collections.abc import Callable, Collection, Iterator, Mapping
from concurrent.futures import Future, ThreadPoolExecutor
from contextlib import ExitStack, closing, contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from functools import cached_property, partial
from hashlib import sha256
from html import escape
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from importlib.metadata import version
from itertools import groupby
from operator import itemgetter
from pathlib import Path
from types import FrameType
from typing import TYPE_CHECKING, Protocol
from urllib.parse import parse_qs, quote, unquote, urlsplit

from pydantic import TypeAdapter

from etude.cache import Cache, ContentMismatch
from etude.errors import EtudeError, LauncherError, explain
from etude.experiment import find_eval_groups, locate_evaluation_members, state_of
from etude.home import home
from etude.identity import SAFE_NAME, run_address
from etude.jobs import EvalRunSummary, RunState, TrainingRunSummary
from etude.launch.listing import describe_machine, launcher_facts, machine_warning
from etude.launch.logs import ConsoleTail
from etude.launch.records import ExperimentLimit, MachineStatus, Standing, Status, group_standing
from etude.launch.remote_controller import LauncherObservation, PythonClient, selected
from etude.launch.source import line
from etude.observations import (
    MAX_BLOCK_REQUEST_BYTES,
    MAX_FILE_BYTES,
    MAX_OBSERVATION_BYTES,
    AttemptObservation,
    BlockObservation,
    ConsoleObservation,
    ServerGrant,
    evidence_member,
)
from etude.page import (
    DEFAULT_REPORT,
    Page,
    Pages,
    ReportDeclaration,
    experiment_files,
    read_asset,
    read_report,
    render,
    render_overview,
    render_run,
    run_chart_data,
)
from etude.records import BUILT_IN_NAMES, Continuation, RunRecord, Tally
from etude.report import Report
from etude.run import DeclarationCache, LocatedRun, RunListing, as_storage
from etude.spec import Record, Until, declared_address, number
from etude.storage import ListedStorage, ObjectVersion, S3Storage, Storage
from etude.storage_timeout import StorageUnavailable
from etude.train.read import RunData, RunSources, read_located, read_run_metadata, writer_name
from etude.view_link import advertise, run_path

if TYPE_CHECKING:
    from etude.view_postgres import PostgresSnapshot, ServerStore

_REFRESH = 5
_REPORT_ROUTE = re.compile(r"/experiments/([^/]+)/report")
_EXPERIMENT_ROUTE = re.compile(r"/experiments/([^/]+)(/status/?|/)?")
_RUN_TABS = ("overview", "charts", "console", "config", "checkpoints", "files")
_DETAIL_TABS = ("console", "curves", "config", "checkpoints")
_REMOTE_STANDING = 30
_SILENT = timedelta(minutes=10)
_CLOCKS = TypeAdapter(dict[str, float])
_METRICS = TypeAdapter(list[str])
_MACHINES = TypeAdapter(tuple[MachineStatus, ...])

# Bump when stored projections change independently of their SQL schema.
_INDEX_VERSION = 3
_MAY_BE_OPEN = "file_state IN ('running','queued') OR phase != 'done'"
_SCHEMA = f"""
CREATE TABLE IF NOT EXISTS runs (
    address TEXT PRIMARY KEY, experiment TEXT NOT NULL, kind TEXT NOT NULL,
    eval_last_write TEXT, file_job TEXT, file_state TEXT, recorded INTEGER NOT NULL, file_config TEXT, file_continues TEXT,
    launched_as TEXT, launcher_job TEXT, launcher_state TEXT,
    launcher_config TEXT, launcher_continues TEXT, source TEXT, status TEXT, max_attempts INTEGER, machine_rate TEXT,
    phase TEXT GENERATED ALWAYS AS (json_extract(status,'$.phase')) VIRTUAL
);
CREATE INDEX IF NOT EXISTS launcher_address ON runs(launched_as,experiment) WHERE launched_as IS NOT NULL;
CREATE INDEX IF NOT EXISTS experiment_runs ON runs(experiment, address);
CREATE INDEX IF NOT EXISTS open_runs ON runs(experiment) WHERE {_MAY_BE_OPEN};
CREATE TABLE IF NOT EXISTS files (
    address TEXT PRIMARY KEY, experiment TEXT NOT NULL, meta_inputs TEXT NOT NULL,
    folders TEXT NOT NULL, clock TEXT, target TEXT NOT NULL, chart_error TEXT, chart_observed_at TEXT,
    last_write TEXT, metadata TEXT NOT NULL, names TEXT, names_version TEXT
);
CREATE INDEX IF NOT EXISTS experiment_files ON files(experiment,address);
CREATE TABLE IF NOT EXISTS viewed (
    address TEXT PRIMARY KEY REFERENCES files(address) ON DELETE CASCADE
);
CREATE TABLE IF NOT EXISTS held_files (
    address TEXT PRIMARY KEY, observed_at TEXT
);
CREATE TABLE IF NOT EXISTS charts (
    address TEXT PRIMARY KEY REFERENCES files(address) ON DELETE CASCADE,
    panel_order INTEGER GENERATED ALWAYS AS (json_extract(headline,'$.order')) STORED,
    inputs TEXT NOT NULL, reached TEXT NOT NULL, preferred TEXT, pace TEXT NOT NULL, sample_ms INTEGER, checkpoints TEXT,
    definition TEXT NOT NULL, latest TEXT, headline TEXT, overview TEXT NOT NULL, payload TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS consoles (
    run TEXT PRIMARY KEY, body TEXT NOT NULL, collected TEXT, gaps INTEGER NOT NULL, final_attempt INTEGER
);
CREATE TABLE IF NOT EXISTS observation (
    id INTEGER PRIMARY KEY, at TEXT, file_error TEXT, launcher_at TEXT, server TEXT, machine_rail TEXT, spending TEXT, standing TEXT,
    last_loop TEXT GENERATED ALWAYS AS (json_extract(standing,'$.last_loop')) STORED,
    machines TEXT GENERATED ALWAYS AS (json_extract(standing,'$.machines')) STORED
);
CREATE TABLE IF NOT EXISTS declarations (
    experiment TEXT PRIMARY KEY, file TEXT NOT NULL, accepted TEXT, error TEXT
);
-- Run declarations that are not Etude's, by the listing version that was rejected.
CREATE TABLE IF NOT EXISTS ignored_declarations (
    key TEXT PRIMARY KEY, version TEXT NOT NULL
);
"""


# A file generation survives a change of launcher. Its optional launcher columns
# all belong to the endpoint in the observation committed in the same transaction.
_OBSERVED = """
WITH observed AS (
    SELECT at, file_error, server IS :remote AS matches,
           CASE WHEN server IS :remote THEN launcher_at END AS launcher_at,
           CASE WHEN server IS :remote THEN last_loop END AS last_loop,
           CASE WHEN server IS :remote THEN machine_rail END AS machine_rail
    FROM observation WHERE id=1
)
"""
_VISIBLE = f"""{_OBSERVED}, visible AS (
    SELECT runs.address, runs.experiment, kind, ({_MAY_BE_OPEN}) AS may_be_open,
           CASE WHEN matches THEN phase END AS phase, coalesce(eval_last_write,files.last_write) AS last_write, recorded,
           held_files.address IS NULL AS discovered,
           held_files.address IS NULL AND files.chart_observed_at IS NULL AS listed,
           CASE WHEN held_files.address IS NULL THEN coalesce(files.chart_observed_at,at) ELSE held_files.observed_at END AS at,
           launcher_at, last_loop, files.names_version, files.chart_error,
           CASE WHEN kind='training' THEN files.target END AS target,
           CASE WHEN matches THEN machine_rate END AS machine_rate,
           coalesce(CASE WHEN matches THEN launcher_job END, file_job) AS job,
           coalesce(CASE WHEN matches THEN launcher_state END, file_state) AS state,
           coalesce(file_config, CASE WHEN matches THEN launcher_config END) AS config,
           coalesce(CASE WHEN matches THEN launcher_continues END, file_continues) AS continues,
           CASE WHEN matches THEN source END AS source,
           CASE WHEN matches THEN launched_as END AS launched_as,
           CASE WHEN matches THEN status END AS status,
           CASE WHEN matches THEN max_attempts END AS max_attempts
    FROM observed CROSS JOIN runs LEFT JOIN files USING(address) LEFT JOIN held_files USING(address)
    WHERE file_state IS NOT NULL OR matches
)
"""


@dataclass(frozen=True)
class _PendingReport:
    previous: str | None
    future: Future[ReportDeclaration]


@dataclass(frozen=True)
class ReportSummary:
    built: datetime
    declaration: str
    headline: str | None
    runs_label: str


@dataclass(frozen=True)
class ServedReport(ReportSummary):
    html: str


@dataclass(frozen=True)
class _LauncherRead:
    at: datetime
    observation: LauncherObservation

    @classmethod
    def read(cls, remote: str | None, consoles: tuple[str, ...]) -> _LauncherRead:
        observation = (
            PythonClient(remote).observation(consoles)
            if remote
            else LauncherObservation.read(consoles, machines=True)
        )
        return cls(datetime.now(UTC), observation)


class ChartIndex:
    def __init__(self, source: Storage, path: Path | None) -> None:
        self.source = source
        self.source_uri = source.uri("run.json").removesuffix("run.json")
        # A view of edited report code and one using the default panels may
        # run side by side. Neither may serve the other's last generation.
        identity = "\0".join(
            (
                self.source_uri,
                str(path.resolve()) if path else "",
                version("etude-sdk"),
                _SCHEMA,
                str(_INDEX_VERSION),
            )
        )
        directory = home() / "views"
        directory.mkdir(mode=0o700, parents=True, exist_ok=True)
        self.database = directory / (sha256(identity.encode()).hexdigest() + ".sqlite")
        with self._connect() as db:
            db.execute("PRAGMA journal_mode=WAL")
            db.executescript(_SCHEMA)
            self._known: DeclarationCache = {
                key: (tag, None)
                for key, tag in db.execute("SELECT key,version FROM ignored_declarations")
            }
        self._cache = Cache()
        self._requests = ThreadPoolExecutor(1, thread_name_prefix="view-charts")
        self._chart_lock = threading.Lock()
        self._requested: set[str] = set()
        self._declarations = ThreadPoolExecutor(1, thread_name_prefix="view-report")
        self._reports: dict[Path, _PendingReport] = {}
        self._ssh = ThreadPoolExecutor(1, thread_name_prefix="view-launcher")
        self._remote_read: Future[_LauncherRead] | None = None
        self._wanted: set[str] = set()
        self._console_lock = threading.Lock()
        self._server = selected()
        self._next_standing = 0.0
        self._launcher_error: tuple[str | None, str] | None = None

    @contextmanager
    def _connect(self) -> Iterator[sqlite3.Connection]:
        with closing(sqlite3.connect(self.database)) as db, db:
            db.row_factory = sqlite3.Row
            db.execute("PRAGMA foreign_keys=ON")
            yield db

    def close(self) -> None:
        self._requests.shutdown()
        self._declarations.shutdown(cancel_futures=True)
        self._ssh.shutdown(cancel_futures=True)

    def declared_files(self) -> dict[str, Path]:
        with self._connect() as db:
            return {
                row[0]: Path(row[1])
                for row in db.execute("SELECT experiment,file FROM declarations")
            }

    def _poll_launcher(self, remote: str | None) -> _LauncherRead | None:
        if remote != self._server:
            if self._remote_read:
                self._remote_read.cancel()
            self._remote_read = None
            self._next_standing = 0
            self._launcher_error = None
            with self._console_lock:
                self._wanted.clear()
                self._server = remote
        if remote and self._remote_read is None and time.monotonic() < self._next_standing:
            return None
        try:
            if self._remote_read is None:
                with self._console_lock:
                    consoles = tuple(sorted(self._wanted))
                    self._wanted.clear()
                if remote is None:
                    return _LauncherRead.read(None, consoles)
                self._remote_read = self._ssh.submit(_LauncherRead.read, remote, consoles)
            if not self._remote_read.done():
                return None
            answer = self._remote_read.result()
        except Exception as error:
            self._launcher_error = (remote, f"Launcher: {explain(error)}")
            self._remote_read = None
            self._next_standing = time.monotonic() + _REMOTE_STANDING
            return None
        return answer

    def refresh_launcher(self) -> None:
        remote = selected()
        answer = self._poll_launcher(remote)
        if answer is None:
            return
        try:
            with self._connect() as db:
                db.execute("BEGIN IMMEDIATE")
                if remote == selected():
                    self._publish_launcher(db, remote, answer)
        except Exception as error:
            self._launcher_error = (remote, f"Launcher: {explain(error)}")
            return
        self._launcher_error = None
        if self._remote_read:
            self._remote_read = None
            self._next_standing = time.monotonic() + _REMOTE_STANDING

    def _publish_launcher(
        self, db: sqlite3.Connection, remote: str | None, answer: _LauncherRead
    ) -> None:
        launcher = answer.observation
        stamp = answer.at.isoformat()
        previous = db.execute("SELECT server,launcher_at FROM observation WHERE id=1").fetchone()
        if previous and previous["server"] != remote:
            # Different launchers can reuse a run address. Its console belongs to the old one.
            db.execute("DELETE FROM consoles")
        elif previous and previous["launcher_at"] and previous["launcher_at"] >= stamp:
            return  # Another view has already published a newer answer.

        standing = group_standing(launcher.runs)
        db.execute(
            """INSERT INTO observation(id,server,launcher_at,machine_rail,spending,standing) VALUES(1,?,?,?,?,?)
               ON CONFLICT(id) DO UPDATE SET server=excluded.server,launcher_at=excluded.launcher_at,
                   machine_rail=excluded.machine_rail,spending=excluded.spending,standing=excluded.standing""",
            (
                remote,
                stamp,
                _held_machines(launcher.machines) if launcher.machines is not None else None,
                json.dumps(_experiment_spending(launcher.limits, standing)),
                launcher.model_dump_json(exclude={"consoles"}, round_trip=True),
            ),
        )
        db.executemany(
            """INSERT OR REPLACE INTO consoles(run,body,collected,gaps,final_attempt)
               VALUES(:run,:body,:collected,:gaps,:final_attempt)""",
            (
                tail.model_dump(mode="json") | {"run": run}
                for run, tail in launcher.consoles.items()
            ),
        )
        previous_experiments = db.execute(
            "SELECT DISTINCT experiment FROM runs WHERE launched_as IS NOT NULL"
        )
        self._publish_runs(
            db,
            launcher.machines,
            standing,
            {row[0] for row in previous_experiments} | standing.keys(),
        )

    def refresh_files(self, files: dict[str, Path], discovery_error: str | None) -> None:
        # File ownership spans storage I/O. A competing view can still publish its launcher.
        with self.database.with_suffix(".lock").open("a") as lock:
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                return
            try:
                with self._connect() as db:
                    observed_at, vanished = self._prepare_files(db, files)
                    # Release the preparation snapshot before reading the latest launcher.
                    db.commit()
                    db.execute("BEGIN IMMEDIATE")
                    previous = db.execute("SELECT at FROM observation WHERE id=1").fetchone()
                    self._publish_files(db, observed_at, vanished, discovery_error)
                    groups = self._charts_to_read(db)
                    db.commit()
                    for experiment, addresses in groups:
                        self._chart(experiment, addresses, previous[0] if previous else None)
            except Exception as failure:
                with self._connect() as db:
                    db.execute(
                        """INSERT INTO observation(id,file_error) VALUES(1,?)
                           ON CONFLICT(id) DO UPDATE SET file_error=excluded.file_error""",
                        (f"Run files: {explain(failure)}",),
                    )

    def _report(self, db: sqlite3.Connection, experiment: str, file: Path | None) -> Report:
        if file is None:
            return DEFAULT_REPORT
        row = db.execute(
            "SELECT accepted,error FROM next_declarations WHERE experiment=?", (experiment,)
        ).fetchone()
        encoded = row["accepted"] if row else None
        accepted = ReportDeclaration.model_validate_json(encoded) if encoded else None
        pending = self._reports.get(file)
        if pending is None or pending.future.done():
            error = row["error"] if row else None
            # Another view may have accepted newer panels during this read.
            if pending and pending.previous == encoded:
                try:
                    accepted = pending.future.result()
                    encoded = accepted.encoded()
                    error = None
                except (Exception, SystemExit) as failure:
                    error = f"Report declaration: {explain(failure)}"
            if row is None or (encoded, error) != (row["accepted"], row["error"]):
                db.execute(
                    """INSERT OR REPLACE INTO next_declarations(experiment,file,accepted,error)
                       VALUES(?,?,?,?)""",
                    (experiment, str(file), encoded, error),
                )
            self._reports[file] = _PendingReport(
                encoded, self._declarations.submit(read_report, file, accepted)
            )
        return accepted.report if accepted else DEFAULT_REPORT

    def _prepare_files(
        self, db: sqlite3.Connection, paths: dict[str, Path]
    ) -> tuple[datetime, dict[str, str]]:
        db.execute("PRAGMA temp_store=FILE")
        db.execute("CREATE TEMP TABLE next_files AS SELECT * FROM files WHERE 0")
        db.execute("CREATE UNIQUE INDEX temp.file_address ON next_files(address)")
        db.execute("CREATE TEMP TABLE next_declarations AS SELECT * FROM declarations")
        db.execute("CREATE UNIQUE INDEX temp.declared_experiment ON next_declarations(experiment)")
        for row in db.execute("SELECT experiment,file FROM declarations"):
            path = Path(row["file"])
            if paths.get(row["experiment"]) != path:
                db.execute("DELETE FROM next_declarations WHERE experiment=?", (row["experiment"],))
                if pending := self._reports.pop(path, None):
                    pending.future.cancel()

        # A slow pass can only confirm silence as of the start of its listing.
        observed_at = datetime.now(UTC)
        objects = self.source.versions("")
        storage = ListedStorage(self.source, objects, self._cache)
        vanished: dict[str, str] = {}

        def missing_declaration(folder: str, error: FileNotFoundError) -> RunRecord | None:
            vanished[folder] = explain(error)
            with self._connect() as reader:
                row = reader.execute(
                    """SELECT metadata FROM files,json_each(files.folders) WHERE value=? LIMIT 1""",
                    (folder,),
                ).fetchone()
                return RunData.model_validate_json(row[0]).file if row else None

        previous = dict(db.execute("SELECT address,meta_inputs FROM files"))
        active = {
            row[0]
            for row in db.execute(
                _VISIBLE + "SELECT address FROM visible WHERE may_be_open AND phase != 'done'",
                {"remote": selected()},
            )
        }
        remote = isinstance(self.source, S3Storage)
        with ExitStack() as stack:
            pool = stack.enter_context(ThreadPoolExecutor(16)) if remote else None
            listing = RunListing(
                storage, objects, missing=missing_declaration, known=self._known, executor=pool
            )
            reads: dict[str, Callable[[], RunData]] = {}
            for experiment, members in groupby(listing.declarations, lambda r: r.file.experiment):
                runs = list(members)
                training = [r.file for r in runs if r.file.kind != "evaluation"]
                report = self._report(db, experiment, paths.get(experiment)) if training else None
                clocks = dict.fromkeys(c.name for file in training for c in file.clocks)
                clocks.update(dict.fromkeys(BUILT_IN_NAMES))
                clock = report.clock if report and report.clock in clocks else next(iter(clocks))
                definition = panel_definition(report, clock) if report else None
                for run in runs:
                    evaluation = run.file.kind == "evaluation"
                    address = run.folders[0] if evaluation else run_address(run.file.id, experiment)
                    job = run.file.job_name or run.file.job
                    alias = (
                        declared_address(experiment, job, run.file.seed)
                        if job and run.file.seed is not None and not run.file.continues
                        else None
                    )
                    read = _stage_discovery(
                        db,
                        listing,
                        storage,
                        run,
                        address,
                        None if evaluation else clock,
                        definition if not evaluation else None,
                        address in active or alias in active,
                        previous.get(address),
                    )
                    if read:
                        reads[address] = pool.submit(read).result if pool else read

            # Bucket reads can overlap. SQLite stays on the observing thread.
            for address, finish in reads.items():
                try:
                    data = finish()
                    db.execute(
                        "UPDATE next_files SET metadata=? WHERE address=?",
                        (
                            data.model_dump_json(exclude={"last_write"}, round_trip=True),
                            address,
                        ),
                    )
                except FileNotFoundError as missing:
                    vanished[address] = explain(missing)

        return observed_at, _hold_files(db, listing, vanished) if vanished else {}

    def _publish_files(
        self,
        db: sqlite3.Connection,
        observed_at: datetime,
        vanished: dict[str, str],
        discovery_error: str | None,
    ) -> None:
        ignored = {
            key: tag
            for key, (tag, record) in self._known.items()
            if record is None and tag is not None
        }
        previous = dict(db.execute("SELECT key,version FROM ignored_declarations"))
        db.executemany(
            "DELETE FROM ignored_declarations WHERE key=?",
            ((key,) for key in previous.keys() - ignored.keys()),
        )
        db.executemany(
            "INSERT OR REPLACE INTO ignored_declarations(key,version) VALUES(?,?)",
            ignored.items() - previous.items(),
        )
        # Only missed runs need a date of their own. Freeze the old listing date
        # on the first miss, or NULL if this run has never supplied file facts.
        held = {row[0] for row in db.execute("SELECT address FROM held_files")}
        db.executemany(
            """INSERT INTO held_files(address,observed_at) VALUES(:address,
               (SELECT at FROM observation, runs WHERE observation.id=1 AND runs.address=:address AND file_state IS NOT NULL))""",
            ({"address": address} for address in vanished.keys() - held),
        )
        gaps = (
            f"Run files: {address}: {reason}"
            for address, reason in vanished.items()
            if address in held
        )
        error = "\n".join(filter(None, (discovery_error, *gaps))) or None
        removed = db.execute(
            """DELETE FROM files WHERE NOT EXISTS
               (SELECT 1 FROM next_files n WHERE n.address=files.address AND n.experiment=files.experiment)
               RETURNING experiment"""
        ).fetchall()
        changed = {row[0] for row in removed}
        changed.update(
            row[0]
            for row in db.execute(
                """SELECT DISTINCT n.experiment FROM next_files n LEFT JOIN files f USING(address)
               WHERE n.metadata IS NOT NULL OR (n.clock IS NULL AND n.meta_inputs IS NOT NULL
               AND n.last_write IS NOT f.last_write)"""
            )
        )
        db.execute(
            """UPDATE files SET folders=n.folders, clock=n.clock,target=n.target,
                      last_write=n.last_write,names=n.names,names_version=n.names_version,
                      metadata=coalesce(n.metadata,files.metadata),meta_inputs=n.meta_inputs
               FROM next_files n WHERE n.address=files.address AND n.meta_inputs IS NOT NULL
               AND (n.target != files.target OR n.meta_inputs != files.meta_inputs OR
                    n.last_write IS NOT files.last_write OR n.names_version IS NOT files.names_version)"""
        )
        # A listing can return to the last charted generation after a missed block.
        db.execute("""UPDATE files SET chart_error=NULL,chart_observed_at=NULL FROM charts
                      WHERE files.chart_error IS NOT NULL AND files.address=charts.address
                      AND files.target=charts.inputs""")
        db.executemany(
            "DELETE FROM held_files WHERE address=?",
            ((address,) for address in held - vanished.keys()),
        )
        db.execute(
            """INSERT INTO files(address,experiment,folders,clock,target,meta_inputs,metadata,last_write,names,names_version)
               SELECT n.address,n.experiment,n.folders,n.clock,n.target,n.meta_inputs,n.metadata,n.last_write,n.names,n.names_version
               FROM next_files n WHERE NOT EXISTS (SELECT 1 FROM files WHERE address=n.address)"""
        )
        db.execute(
            """DELETE FROM declarations WHERE experiment NOT IN (SELECT experiment FROM next_declarations)"""
        )
        db.execute("""INSERT OR REPLACE INTO declarations(experiment,file,accepted,error)
                      SELECT * FROM next_declarations EXCEPT SELECT * FROM declarations""")
        # File scans use the retained standing. Only a launcher reply replaces its endpoint.
        db.execute(
            """INSERT INTO observation(id,at,file_error) VALUES(1,?,?)
               ON CONFLICT(id) DO UPDATE SET at=excluded.at,file_error=excluded.file_error""",
            (observed_at.isoformat(), error),
        )
        if changed:
            (standing,) = db.execute("SELECT standing FROM observation WHERE id=1").fetchone()
            launcher = (
                LauncherObservation.model_validate_json(standing)
                if standing
                else LauncherObservation()
            )
            self._publish_runs(db, launcher.machines, group_standing(launcher.runs), changed)

    def _charts_to_read(self, db: sqlite3.Connection) -> list[tuple[str, list[str]]]:
        local = not isinstance(self.source, S3Storage)
        rows = db.execute(
            _VISIBLE
            + """
            SELECT experiment,address,state,phase,last_write,at,inputs,viewed.address IS NOT NULL AS viewed
            FROM visible LEFT JOIN viewed USING(address) LEFT JOIN charts USING(address)
            WHERE target IS NOT NULL AND target IS NOT inputs
            AND discovered AND (:local OR may_be_open OR viewed.address IS NOT NULL OR inputs IS NOT NULL)
            ORDER BY experiment,address
            """,
            {"remote": selected(), "local": local},
        )
        groups: dict[tuple[bool, str], list[str]] = defaultdict(list)
        retired: list[tuple[str]] = []
        for row in rows:
            priority = bool(row["viewed"]) or _is_open(row, _display_state(row))
            if priority or local:
                groups[not priority, row["experiment"]].append(row["address"])
            elif row["inputs"]:
                # A formerly open run closed with new inputs. Its old chart can no
                # longer describe it; opening it will fetch the final generation.
                retired.append((row["address"],))
        db.executemany("DELETE FROM charts WHERE address=?", retired)
        db.executemany(
            "UPDATE files SET chart_error=NULL,chart_observed_at=NULL WHERE address=?", retired
        )
        return [(experiment, addresses) for (_, experiment), addresses in sorted(groups.items())]

    def request_chart(self, experiment: str, address: str) -> None:
        with self._chart_lock:
            if address not in self._requested:
                self._requested.add(address)
                self._requests.submit(self._chart_requested, experiment, address)

    def _chart_requested(self, experiment: str, address: str) -> None:
        try:
            with self._connect() as db:
                db.execute(
                    "INSERT OR IGNORE INTO viewed(address) SELECT address FROM files WHERE address=?",
                    (address,),
                )
            self._chart(experiment, [address], None)
        except Exception as failure:
            print(explain(failure), file=sys.stderr, flush=True)
        finally:
            with self._chart_lock:
                self._requested.discard(address)

    def _chart(self, experiment: str, addresses: list[str], previous_at: str | None) -> None:
        # A competing reader of the same index rechecks inputs after acquiring ownership.
        ownership = self.database.with_suffix(f".{sha256(experiment.encode()).hexdigest()}.lock")
        with ownership.open("a") as lock, self._connect() as db:
            fcntl.flock(lock, fcntl.LOCK_EX)
            db.execute("PRAGMA temp_store=FILE")
            db.execute("""CREATE TEMP TABLE built(address TEXT PRIMARY KEY,target TEXT,
                       reached TEXT, preferred TEXT, checkpoints TEXT, pace TEXT, sample_ms INTEGER,
                       definition TEXT,headline TEXT,latest TEXT,overview TEXT,payload TEXT,error TEXT)""")
            rows = db.execute(
                """SELECT f.address,inputs,target,metadata,clock,folders,names,accepted
                   FROM files f LEFT JOIN declarations USING(experiment) LEFT JOIN charts USING(address)
                   WHERE f.address IN (SELECT value FROM json_each(?)) AND f.experiment=? AND inputs IS NOT target""",
                (json.dumps(addresses), experiment),
            )
            for row in rows:
                try:
                    self._stage_chart(db, row)
                except Exception as failure:
                    if row["inputs"] and not isinstance(failure, FileNotFoundError):
                        raise
                    db.execute(
                        "INSERT INTO built(address,target,error) VALUES(?,?,?)",
                        (row["address"], row["target"], explain(failure)),
                    )
            db.commit()
            db.execute("BEGIN IMMEDIATE")
            # Discovery may have advanced during a requested read.
            db.execute("""DELETE FROM built WHERE NOT EXISTS
                       (SELECT 1 FROM files f WHERE f.address=built.address AND f.target=built.target)""")
            # Date a retained chart from the observation before its first missed block.
            # A cold run still has current discovery metadata and no prior chart to retain.
            gaps = [
                f"Run files: {miss['address']}: {miss['error']}"
                for miss in db.execute("""SELECT address,error FROM built JOIN files USING(address)
                                       WHERE error IS NOT NULL AND chart_observed_at IS NOT NULL""")
            ]
            db.execute(
                """UPDATE files SET chart_error=b.error,
                          chart_observed_at=CASE WHEN b.error IS NOT NULL AND charts.address IS NOT NULL
                              THEN coalesce(files.chart_observed_at,?,(SELECT at FROM observation WHERE id=1)) END
                          FROM built b LEFT JOIN charts USING(address) WHERE files.address=b.address
                          AND (b.error IS NOT NULL OR files.chart_error IS NOT NULL)""",
                (previous_at,),
            )
            if gaps:
                db.execute(
                    """UPDATE observation SET file_error=coalesce(file_error || char(10),'') || ?
                           WHERE id=1""",
                    ("\n".join(gaps),),
                )
            db.execute("""INSERT OR REPLACE INTO charts(address,inputs,reached,preferred,pace,sample_ms,
                           checkpoints,definition,headline,latest,overview,payload)
                       SELECT address,target,reached,preferred,pace,sample_ms,
                           checkpoints,definition,headline,latest,overview,payload FROM built WHERE error IS NULL""")

    def _stage_chart(self, db: sqlite3.Connection, row: sqlite3.Row) -> None:
        metadata = RunData.model_validate_json(row["metadata"])
        assert metadata.file is not None
        run = LocatedRun(name=metadata.name, file=metadata.file, folders=json.loads(row["folders"]))
        inventory: dict[str, str] = json.loads(row["names"])
        objects = {
            k: ObjectVersion(v, etag=v or None) if isinstance(self.source, S3Storage) else v
            for k, v in inventory.items()
            if not k.endswith(".open")
        }
        storage = ListedStorage(self.source, objects, self._cache)
        data = read_located(storage, run, sorted(objects), whole_blocks=True)
        report = (
            ReportDeclaration.model_validate_json(row["accepted"]).report
            if row["accepted"]
            else DEFAULT_REPORT
        )
        charts = run_chart_data(storage.storage, data, report, row["clock"])
        headline = charts.headline
        reached = data.reached
        preferred = (
            report.clock
            if report.clock in reached
            else next((c.name for c in data.clocks if c.name in reached), next(iter(reached), None))
        )
        db.execute(
            """INSERT INTO built(address,target,reached,preferred,checkpoints,pace,sample_ms,
               definition,headline,latest,overview,payload) VALUES(?,?,?,?,?,?,?,?,?,?,?,?)""",
            (
                row["address"],
                row["target"],
                _CLOCKS.dump_json(reached).decode(),
                preferred,
                checkpoint_table(data),
                _CLOCKS.dump_json(_mean_pace(data, reached)).decode(),
                data.blocks[-1].header.wall_last if data.blocks else None,
                panel_definition(report, row["clock"]),
                headline.model_dump_json(exclude_defaults=True) if headline else None,
                json.dumps(headline.latest()) if headline else None,
                charts.overview,
                charts.payload,
            ),
        )

    def _publish_runs(
        self,
        db: sqlite3.Connection,
        machines: tuple[MachineStatus, ...] | None,
        standing: dict[str, list[Standing]],
        experiments: set[str],
    ) -> None:
        rates = {
            run: machine.cost.rental.usd_per_hour
            for machine in machines or ()
            if machine.cost
            for run in machine.runs
        }
        for experiment in experiments:
            rows = db.execute(
                """SELECT metadata, last_write
                   FROM files WHERE experiment=? ORDER BY address""",
                (experiment,),
            )
            metadata = [
                RunData.model_validate_json(row["metadata"]).model_copy(
                    update={
                        "last_write": datetime.fromisoformat(row["last_write"])
                        if row["last_write"]
                        else None
                    }
                )
                for row in rows
            ]
            removed = {
                row[0]
                for row in db.execute("SELECT address FROM runs WHERE experiment=?", (experiment,))
            }
            file_sources = RunSources(
                (data.address, data.file)
                for data in metadata
                if data.file and data.file.kind != "evaluation"
            )
            state = state_of(metadata, experiment, retained=tuple(standing.get(experiment, ())))
            summaries: tuple[TrainingRunSummary | EvalRunSummary, ...] = (
                *state.runs,
                *state.eval_runs,
            )
            for run in summaries:
                # Stored charts keep their compact address through a launcher alias.
                address = run.stored_address or run.address
                _store_run(
                    db,
                    address,
                    experiment,
                    run,
                    file_sources,
                    rates.get(run.status.run) if run.status else None,
                )
                removed.discard(address)
            db.executemany("DELETE FROM runs WHERE address=?", ((a,) for a in removed))
        db.execute(
            "DELETE FROM consoles WHERE NOT EXISTS (SELECT 1 FROM runs WHERE launched_as=consoles.run)"
        )

    @contextmanager
    def snapshot(self) -> Iterator[_ViewSnapshot]:
        with self._connect() as db:
            db.execute("BEGIN")
            remote = selected()
            error = self._launcher_error
            yield _ViewSnapshot(
                db, remote, self, error[1] if error and error[0] == remote else None
            )

    def request_console(self, remote: str | None, run: str) -> None:
        with self._console_lock:
            if remote == self._server:
                self._wanted.add(run)


@dataclass(frozen=True)
class _ViewSnapshot:
    """One index snapshot for the page and its rail, scoped to the selected launcher."""

    db: sqlite3.Connection
    remote: str | None
    index: ChartIndex
    launcher_error: str | None

    def _errors(self, report: str | None = None) -> str:
        row = self._observation
        return "\n".join(
            filter(None, (row["file_error"] if row else None, self.launcher_error, report))
        )

    def _read_run(
        self,
        address: str,
        tab: str,
        *,
        observe: bool = False,
        mounted: str | None = None,
        standalone: bool = False,
    ) -> sqlite3.Row | None:
        # Fetch only the requested payload, and leave a mounted chart in the browser.
        row: sqlite3.Row | None = self.db.execute(
            _VISIBLE
            + """
            SELECT visible.*, viewed.address IS NOT NULL AS viewed, inputs, reached, preferred,
                   pace, sample_ms, checkpoints,
                   CASE WHEN inputs IS :mounted THEN NULL
                        WHEN :chart='overview' THEN charts.overview
                        WHEN :chart IS NOT NULL THEN charts.payload END AS payload,
                   json_extract(charts.latest,'$[0]') AS metric, declarations.error AS report_error,
                   consoles.body, consoles.collected, consoles.gaps, consoles.final_attempt AS console_attempt
            FROM visible
            LEFT JOIN viewed USING(address)
            LEFT JOIN charts USING(address)
            LEFT JOIN consoles ON consoles.run=CASE
                WHEN :console OR (:standalone AND visible.kind='evaluation') THEN visible.launched_as END
            LEFT JOIN declarations USING(experiment)
            WHERE visible.address=coalesce(
                (SELECT address FROM runs WHERE address=:address),
                (SELECT address FROM runs WHERE launched_as=:address AND (SELECT matches FROM observed))
            )
            """,
            {
                "remote": self.remote,
                "address": address,
                "mounted": mounted,
                "chart": tab if not observe and tab in ("overview", "charts", "curves") else None,
                "console": tab in ("overview", "console"),
                "standalone": standalone,
            },
        ).fetchone()
        if (
            row
            and isinstance(self.index.source, S3Storage)
            and row["target"]
            and (standalone or tab in ("curves", "checkpoints"))
            and (not row["viewed"] or not row["inputs"])
        ):
            self.index.request_chart(row["experiment"], row["address"])
        return row

    def run(self, address: str, *, tab: str, observe: bool = False) -> str | None:
        row = self._read_run(address, tab, observe=observe, standalone=True)
        if row is None:
            return self.waiting() if observe else None
        now = datetime.now(UTC)
        state = _display_state(row)
        status = _status(row)
        evaluation = row["kind"] == "evaluation"
        overview = tab == "overview" and not evaluation
        run_line = _run_line(row, state, status, overview=overview)
        error = self._errors("\n".join(filter(None, (row["report_error"], row["chart_error"]))))
        console = evaluation or tab in ("overview", "console")
        collected = self._observe_console(row, status, now) if console else ""

        # inputs identifies the sealed files and their report panels. Hash the displayed
        # launcher facts at their rendered precision so a sub-cent change leaves the chart mounted.
        facts = (
            row["address"],
            row["experiment"],
            row["kind"],
            row["inputs"],
            row["names_version"] if tab == "files" else None,
            run_line,
            _position(row, status),
            status.formatted_spend if status else None,
            row["machine_rate"] if overview else None,
            row["continues"],
            row["config"] if tab == "config" else None,
            row["source"] if tab == "config" else None,
            row["launched_as"],
            row["body"],
            row["gaps"],
            bool(row["at"]),
            bool(row["launcher_at"]),
            error,
        )
        token = sha256(json.dumps(facts, ensure_ascii=False).encode()).hexdigest()
        written = "no files yet" if _no_files(row) else _age(row["last_write"], now)
        ages = _observation_ages(row, now, launcher=status is not None, files="files observed")
        if not overview:
            ages.insert(0, written if _no_files(row) else f"last file write {written}")
        observation = _observation("run", token, " · ".join(ages), collected, written)
        if observe:
            return observation
        experiment = escape(row["experiment"])
        page = f"/experiments/{quote(row['experiment'])}"
        title = f"Evaluation · {escape(address)}" if evaluation else escape(address)
        heading = (
            _breadcrumbs(row["experiment"], run=address)
            + f'<header class="head"><h1>{title}</h1></header>'
            f"<p>{run_line}</p>"
            f"{row['continues'] or ''}"
        )
        if evaluation:
            heading += f'<p>Scores are in the <a href="{page}#report">{experiment} report</a>.</p>'
        if state == "no end recorded":
            heading += (
                f"<p>The last file observation found at least {_SILENT // timedelta(minutes=1)} "
                "minutes without a write.</p>"
            )
        if error:
            heading += f'<p role="status">{escape(error)}</p>'
        if evaluation:
            return _document(
                address, heading + observation + (_console(row, collected) if status else "")
            )
        heading += _run_tabs(tab)
        if tab == "overview":
            heading += _run_numbers(row, status, state, written)
        heading += observation
        if tab not in ("overview", "charts"):
            return _document(address, heading + self._section(tab, row, collected))
        side = _console(row, collected) + _checkpoint_section(row) if tab == "overview" else ""
        return _chart_page(
            address,
            row["payload"],
            heading,
            side,
            _empty_section(row, "Curves", "No metric curves recorded."),
        )

    def _observe_console(self, row: sqlite3.Row, status: Status | None, now: datetime) -> str:
        # Session shutdown can still retain final logs after the run itself ended.
        if status is not None and (not status.done or row["console_attempt"] != status.attempts):
            self.index.request_console(self.remote, row["launched_as"])
        return f"Last collected {_age(row['collected'], now)}" if row["collected"] else ""

    def _section(self, tab: str, row: sqlite3.Row, collected: str) -> str:
        if tab == "console":
            return _console(row, collected)
        if tab == "config":
            return _config(row)
        if tab == "checkpoints":
            return _checkpoint_section(row)
        assert tab == "files"
        files = self.db.execute(
            "SELECT key FROM files,json_each(files.names) WHERE files.address=?",
            (row["address"],),
        )
        names = "".join(f"<li><code>{escape(key)}</code></li>" for (key,) in files)
        body = (
            f'<ul class="file-keys">{names}</ul>'
            if names
            else _empty_section(row, "Files", "No files recorded.")
        )
        return f'<section class="sec"><h2>Files</h2>{body}</section>'

    def waiting(self) -> str:
        message = f"Waiting for the run to appear in {self.index.source_uri}."
        if error := self._errors():
            message += " " + error
        return _observation("run", "waiting", message)

    def _list_runs(self, experiment: str | None = None) -> list[sqlite3.Row]:
        if self._observation is None:
            return []
        # Lists read the panel projection they display, never a full run chart.
        if experiment is None:
            projection, selection = "headline", "ORDER BY experiment,address"
        else:
            projection, selection = (
                "latest,launched_as,target,inputs",
                "WHERE experiment=:experiment ORDER BY address",
            )
        return self.db.execute(
            _VISIBLE
            + f"""
            SELECT experiment,address,job,state,phase,recorded,preferred,reached,status,last_write,at,
                   continues,listed,definition,panel_order,{projection}
            FROM visible LEFT JOIN charts USING(address) {selection}
            """,
            {"experiment": experiment, "remote": self.remote},
        ).fetchall()

    def experiments(self) -> str:
        observation = self._observation
        rows = self._list_runs()
        now = datetime.now(UTC)
        opened: list[str] = []
        completed: list[str] = []
        stale = False
        for name, members in groupby(rows, itemgetter("experiment")):
            runs = list(members)
            panel = _first_panel(runs)
            counts: Counter[str] = Counter()
            active = False
            latest: str | None = None
            dots = []
            costs = []
            panels: list[str] = []
            for run in runs:
                state = _display_state(run)
                counts[state] += 1
                active |= _is_open(run, state)
                if (written := run["last_write"]) and (latest is None or written > latest):
                    latest = written
                status = _status(run)
                if status is not None:
                    costs.append(status)
                address = run["address"]
                dots.append(
                    _run_dot(
                        address, state, _position(run, status), status.machine if status else None
                    )
                )
                if (run["definition"], run["panel_order"]) == panel and run["headline"]:
                    panels.append(run["headline"])
            stale |= "no end recorded" in counts
            group = opened if active else completed
            spend = ""
            if costs:
                usd = sum((s.usd for s in costs), Decimal(0))
                spend = f"{'~' if any(s.estimated for s in costs) else ''}${usd:.2f} · "
            dated = (
                "no files yet"
                if all(_no_files(run) for run in runs)
                else "File observation unavailable"
            )
            if latest:
                dated = f"last write <span>{_age(latest, now)}</span>"
            group.append(_card(name, panels, dots, counts, spend + dated))
        if observation:
            body = (
                _experiment_cards("Open", opened) + _experiment_cards("Completed", completed)
                if rows
                else "<p>Waiting for runs.</p>"
            )
            ages = _observation_ages(observation, now, launcher=any(row["status"] for row in rows))
            body += f'<p class="context">{escape(" · ".join(ages))}</p>'
        else:
            body = "<p>Waiting for the first observation.</p>"
        return _live_status(body, stale=stale, error=self._errors())

    def machines(self) -> str:
        if remote := self.remote:
            return _live_status(
                f"<p>The launcher database is on {escape(remote)}. "
                "Run <code>etude machines</code> to list its machines.</p>",
            )
        row = self._observation
        error = self._errors()
        if row is None or (row["launcher_at"] is None and not error):
            body = "<p>Waiting for the first local observation.</p>"
        elif row["launcher_at"] is None:
            body = "<p>Machine listing unavailable.</p>"
        else:
            # Only the Machines page needs the full table.
            (machines,) = self.db.execute("SELECT machines FROM observation WHERE id=1").fetchone()
            if machines is None:
                body = "<p>No launcher is used here.</p>"
            else:
                ages = " · ".join(_observation_ages(row, datetime.now(UTC), launcher=True))
                body = (
                    _machines_table(self.db, _MACHINES.validate_json(machines))
                    + f'<p class="context">{escape(ages)}</p>'
                )
        return _live_status(body, error=error)

    def reports(self, declared: dict[str, Path], served: dict[str, ServedReport]) -> str:
        visible = {
            row[0]
            for row in self.db.execute(
                _VISIBLE + "SELECT DISTINCT experiment FROM visible", {"remote": self.remote}
            )
        }
        row = self._observation
        unstarted = "Not started" if row and row["at"] else "Waiting"
        return _reports(
            visible, self._open_experiments, declared, served, unstarted, self._errors()
        )

    @cached_property
    def _open_experiments(self) -> dict[str, set[str]]:
        # The partial index skips completed history, and no chart or console is selected.
        rows = self.db.execute(
            _VISIBLE
            + "SELECT experiment,state,phase,last_write,at FROM visible WHERE may_be_open ORDER BY experiment",
            {"remote": self.remote},
        )
        opened = {}
        for name, runs in groupby(rows, itemgetter("experiment")):
            states = {state for row in runs if _is_open(row, state := _display_state(row))}
            if states:
                opened[name] = states
        return opened

    @cached_property
    def _observation(self) -> sqlite3.Row | None:
        row: sqlite3.Row | None = self.db.execute(
            _OBSERVED + "SELECT * FROM observed",
            {"remote": self.remote},
        ).fetchone()
        return row

    def rail(self, section: str) -> str:
        links = []
        for name, states in self._open_experiments.items():
            label = escape(", ".join(sorted(states)))
            links.append(
                f'<a href="/experiments/{quote(name)}"><i class="state-dot" '
                f'role="img" aria-label="{label}" title="{label}"></i>{escape(name)}</a>'
            )
        row = self._observation
        empty = "None" if row and row["at"] else "Awaiting file observation"
        opened = "".join(links) or f"<span>{empty}</span>"
        launcher_at = row["launcher_at"] if row else None
        machines = row["machine_rail"] if row else None
        outage = ""
        if self.launcher_error:
            outage = "Server unavailable" if self.remote is not None else "Launcher unavailable"
        loop = ""
        if self.remote is not None or machines is not None:
            if row and row["last_loop"]:
                age = "last loop " + _age(row["last_loop"], datetime.now(UTC))
                loop = f"{outage} · {age}" if outage else age
            else:
                loop = outage or ("No server loop" if launcher_at else "Awaiting server")
            loop = f'<div class="rail-loop">{loop}</div>'
        if self.remote is not None:
            machines = f'<a href="/machines">On {escape(self.remote)}</a>'
        elif machines is None:
            label = outage or ("No launcher" if launcher_at else "Awaiting launcher")
            machines = f"<span>{label}</span>"
        return _rail(section, opened, machines, loop)

    def report_ready(self, experiment: str, *, declared: bool) -> bool | None:
        """Whether a known experiment has indexed files. Unknown experiments have no page."""
        row = self.db.execute(
            _VISIBLE
            + """SELECT CASE
                    WHEN EXISTS (SELECT 1 FROM files WHERE experiment=:experiment) THEN 1
                    WHEN :declared OR EXISTS (SELECT 1 FROM visible WHERE experiment=:experiment) THEN 0
                 END""",
            {"experiment": experiment, "declared": declared, "remote": self.remote},
        ).fetchone()
        return bool(row[0]) if row[0] is not None else None

    def experiment_status(
        self,
        experiment: str,
        *,
        file: Path | None,
        run: str | None,
        tab: str,
        curves: str | None,
        observe: bool = False,
    ) -> str | None:
        observation = self._observation
        rows = self._list_runs(experiment)
        if file is None and not rows:
            return None
        now = datetime.now(UTC)
        base = f"/experiments/{quote(experiment)}"
        addresses = {row["address"] for row in rows}
        selected = rows[0]["address"] if rows else None
        if run:
            qualified = f"{experiment}/{run}"
            # Delivery can match a queued launch to a differently named stored run.
            candidates = (run, qualified)
            selected = next((key for key in candidates if key in addresses), None)
            if selected is None:
                selected = next(
                    (r["address"] for r in rows if r["launched_as"] in candidates), None
                )
        panel = _first_panel(rows)
        stale = False
        body = []
        unfinished = []
        cold_bucket_runs = False
        detail = ""
        for row in rows:
            address = row["address"]
            short = address.removeprefix(experiment + "/")
            # Historical compact and qualified addresses can coexist.
            compact = short == experiment or short.startswith(experiment + "@")
            key = address if compact or short in addresses else short
            pick = f"{base}?run={quote(key, safe='@')}&amp;tab="
            state = _display_state(row)
            stale |= state == "no end recorded"
            status = _status(row)
            if status and not status.done:
                unfinished.append(status.run)
            metric = (
                " · ".join(_METRICS.validate_json(row["latest"]))
                if row["latest"] and (row["definition"], row["panel_order"]) == panel
                else None
            )
            last_write = (
                "no files yet" if _no_files(row) else f"last write {_age(row['last_write'], now)}"
            )
            if observation and row["at"] != observation["at"]:
                last_write += f" · {_file_age(row['at'], now, 'files observed')}"
            reason = _state_reason(state, status)
            machine = escape(status.machine) if status and status.machine else "—"
            current = ' aria-current="true"' if address == selected else ""
            position = _position(row, status)
            if _uncharted(row):
                position = position or "Not loaded"
                cold_bucket_runs |= isinstance(self.index.source, S3Storage) and not _is_open(
                    row, state
                )
            body.append(
                f'<tr><td><a title="{escape(address)}" href="{pick}{tab}#run-detail"{current}>{escape(short)}</a>'
                f"<small>{escape(row['job'])}</small>{row['continues'] or ''}</td>"
                f'<td><span class="pill">{escape(state)}</span><small>{escape(reason)}</small></td>'
                f"<td>{escape(position or '—')}<small>{last_write}</small></td>"
                f"<td>{escape(metric or '—')}</td><td>{machine}</td>"
                f"<td>{escape(status.formatted_spend) if status else '—'}</td></tr>"
            )
            if address == selected:
                detail = self._detail(address, pick, tab, curves, now, observe=observe)
        if rows and not detail:
            detail = "<p>The selected run is unavailable in this experiment.</p>"
        empty = (
            "No runs recorded."
            if observation and observation["at"]
            else "Waiting for the first file observation."
        )
        note = (
            "Completed bucket runs load clock, metrics and checkpoints when opened."
            if cold_bucket_runs
            else ""
        )
        spending, error = self.db.execute(
            """SELECT (SELECT value FROM observation, json_each(spending)
                       WHERE observation.id=1 AND server IS :remote AND key=:experiment),
                      (SELECT error FROM declarations WHERE experiment=:experiment)""",
            {"experiment": experiment, "remote": self.remote},
        ).fetchone()
        ages = ""
        if observation:
            ages = " · ".join(_observation_ages(observation, now, launcher=spending is not None))
        return _live_status(
            f'<p class="experiment-spending">{escape(spending or "$0.00 committed")}</p>'
            + _command_bar(file, self.index.source_uri, unfinished)
            + _experiment_table(body, detail, empty, note=note)
            + f'<section><p class="context">{escape(ages)}</p>'
            '<p class="lbl">No machine samples recorded.</p></section>',
            stale=stale,
            error=self._errors(error),
        )

    def _detail(
        self,
        address: str,
        pick: str,
        tab: str,
        curves: str | None,
        now: datetime,
        *,
        observe: bool = False,
    ) -> str:
        row = self._read_run(address, tab, mounted=curves, observe=observe and tab == "curves")
        assert row is not None  # Selected from this read transaction.
        status = _status(row)
        if tab != "curves":
            collected = self._observe_console(row, status, now) if tab == "console" else ""
            section = self._section(tab, row, collected)
        elif row["inputs"] or row["kind"] == "evaluation":
            section = _curves_section(row["kind"], row["inputs"], row["payload"])
        else:
            section = _empty_section(row, "Curves", "No metric curves recorded.")
        if row["chart_error"] and tab in ("curves", "checkpoints"):
            section += f'<p role="status">{escape(row["chart_error"])}</p>'
        return _run_detail(address, pick, tab, section, _run_line(row, _display_state(row), status))


def _experiment_table(rows: list[str], detail: str, empty: str, *, note: str = "") -> str:
    columns = ("Run", "State", "Clock", "Latest metric", "Machine", "Dollars")
    table = _table(columns, rows) if rows else f"<p>{empty}</p>"
    if note:
        table += f"<p>{escape(note)}</p>"
    return f'<div class="experiment-split"><section class="sec"><h2>Runs</h2>{table}</section>{detail}</div>'


def _reports(
    visible: set[str],
    opened: Collection[str],
    declared: Collection[str],
    served: Mapping[str, ReportSummary],
    unstarted: str,
    error: str | None = None,
) -> str:
    rows = []
    for name in sorted(visible | set(declared)):
        report = served.get(name)
        state = "Completed" if name in visible else unstarted
        if name in opened:
            state = "Open"
        built = (
            f'<time datetime="{report.built.isoformat()}">{report.built:%Y-%m-%d %H:%M:%S UTC}</time>'
            if report
            else "Never"
        )
        declaration = report.declaration if report else ("—" if name in declared else "Default")
        headline = escape(report.headline) if report and report.headline else "—"
        rows.append(
            f'<tr><td><a href="/experiments/{quote(name)}/report">{escape(name)}</a></td>'
            f"<td>{state}</td><td>{built}</td><td>{escape(declaration)}</td>"
            f"<td>{headline}</td><td>{escape(report.runs_label) if report else '—'}</td></tr>"
        )
    columns = (
        "Experiment",
        "State",
        "Built in this view",
        "Declared at",
        "Headline",
        "Runs drawn",
    )
    return _live_status(
        f'<div class="reports-index">{_table(columns, rows)}</div>'
        if rows
        else "<p>No experiments yet.</p>",
        error=error,
    )


def _curves_section(kind: str | None, generation: str, payload: str | None) -> str:
    if kind == "evaluation":
        return '<p>Evaluation scores are in the <a href="#report">Report</a> tab.</p>'
    # A refresh can keep the chart mounted in the browser without resending its payload.
    data = f'<script type="application/json">{payload}</script>' if payload else ""
    return f'<div class="run-curves" data-generation="{generation}">{data}</div>'


def _run_detail(address: str, pick: str, tab: str, section: str, summary: str) -> str:
    tabs = "".join(
        f'<a id="detail-{name}" href="{pick}{name}#run-detail"'
        + (' aria-current="page"' if name == tab else "")
        + f">{name.title()}</a>"
        for name in _DETAIL_TABS
    )
    return (
        f'<aside id="run-detail" class="run-detail"><h2>{_run_link(address)}</h2>'
        f"<p>{summary}</p>"
        f'<nav aria-label="Run detail">{tabs}</nav>{section}</aside>'
    )


def _rail(section: str, opened: str, machines: str, loop: str = "") -> str:
    nav = []
    for path, label in (
        ("/", "Experiments"),
        ("/machines", "Machines"),
        ("/reports", "Reports"),
    ):
        current = ' aria-current="location"' if path == section else ""
        nav.append(f'<a href="{path}"{current}>{label}</a>')
    return (
        f'<nav id="view-rail" aria-label="Live view" data-refresh="{_REFRESH * 1000}">'
        f'<div class="rail-pages">{"".join(nav)}</div>'
        f'<div class="rail-group"><h2>Open experiments</h2>{opened}</div>'
        f'<div class="rail-group"><h2>Held machines</h2>{machines}</div>'
        f"{loop}</nav>"
    )


def _experiment_tabs(title: str, status: str) -> str:
    return (
        '<nav class="tabs" id="experiment-tabs" aria-label="Experiment">'
        '<a href="#status" aria-current="page">Status</a><a href="#report">Report</a></nav>'
        f'{status}<iframe hidden id="report" title="Experiment report" '
        f'data-src="/experiments/{quote(title)}/report?embed=1"></iframe>'
    )


def _list_page(title: str, status: str, rail: str, section: str, breadcrumbs: str) -> str:
    if section == "/":
        status += (
            f"<style>{read_asset('vendor/uPlot.min.css')}</style>"
            f"<script>{read_asset('vendor/uPlot.iife.min.js')}</script>"
            f"<script>{read_asset('charts.js')}</script>"
        )
    return _shell(_status_page(title, status), rail, breadcrumbs)


def _command_bar(file: Path | None, source: str, unfinished: list[str]) -> str:
    commands: list[tuple[str, ...]] = []
    if file:
        commands.extend(
            ("etude", action, str(file), "--source", source)
            for action in ("launch", "eval", "report")
        )
    if unfinished:
        commands.append(("etude", "cancel", *unfinished))
    if not commands:
        return ""
    buttons = "".join(
        f'<button type="button" id="copy-{cmd[1]}"><code>{escape(shlex.join(cmd))}</code></button>'
        for cmd in commands
    )
    return f'<div class="command-bar"><span class="lbl" aria-live="polite">Copy command</span>{buttons}</div>'


def _first_panel(rows: list[sqlite3.Row]) -> tuple[str, int] | None:
    # Held files from an older report or clock cannot contribute a comparable metric.
    newest = max((r for r in rows if r["definition"]), key=itemgetter("listed", "at"), default=None)
    if newest is None:
        return None
    orders = [
        r["panel_order"]
        for r in rows
        if r["definition"] == newest["definition"] and r["panel_order"] is not None
    ]
    return (newest["definition"], min(orders)) if orders else None


def _hold_files(
    db: sqlite3.Connection, listing: RunListing, vanished: dict[str, str]
) -> dict[str, str]:
    # A group is observed as one run. Keep its previous generation in full
    # if a member or its root changed again during the read.
    addresses: dict[str, str] = {}
    if any(key.endswith("/") for key in vanished):
        folders = {
            run.folders[0]: run.file
            for run in listing.declarations
            if run.file.kind == "evaluation"
        }
        # Only removed or missed copies lack a staged row. Each contains metadata
        # for one physical folder, independent of how many matches it delivered.
        old = db.execute("""SELECT address,metadata FROM files
                WHERE address LIKE '%/' AND NOT EXISTS
                    (SELECT 1 FROM next_files n WHERE n.address=files.address)""")
        for row in old:
            if row["address"] not in folders:
                data = RunData.model_validate_json(row["metadata"])
                if data.file:
                    folders[row["address"]] = data.file
        previous_launcher = db.execute("SELECT standing FROM observation WHERE id=1").fetchone()
        standing = (
            LauncherObservation.model_validate_json(previous_launcher[0]).runs
            if previous_launcher and previous_launcher[0]
            else ()
        )
        owners = locate_evaluation_members(folders, find_eval_groups(standing))
        addresses = (
            {
                folder: run_address(run.file.id, run.file.experiment)
                for run in listing.declarations
                for folder in run.folders
            }
            | {key: run_address(file.id, file.experiment) for key, file in folders.items()}
            | owners
        )
    for key, reason in vanished.items():
        if key.endswith("/") and key not in addresses:
            # The discovery itself is incomplete. Until its declaration can
            # be read, there is no experiment to which we can assign this loss.
            raise FileNotFoundError(reason)
    held = {addresses.get(key, key): reason for key, reason in vanished.items()}
    keep = (
        vanished.keys()
        | held.keys()
        | {key for key, address in addresses.items() if address in held}
    )
    for key in keep:
        db.execute("DELETE FROM next_files WHERE address=?", (key,))
        db.execute(
            """INSERT INTO next_files(address,experiment)
               SELECT address,experiment FROM files WHERE address=?""",
            (key,),
        )
    return held


def _stage_discovery(
    db: sqlite3.Connection,
    listing: RunListing,
    storage: ListedStorage,
    run: LocatedRun,
    address: str,
    clock: str | None,
    definition: str | None,
    writers: bool,
    previous: str | None,
) -> Callable[[], RunData] | None:
    """Keep each owned key and its freshness evidence for a later single-run read."""
    remote = isinstance(storage.storage, S3Storage)
    inventory: dict[str, str] = {}
    meta: dict[str, str] = {}
    digest = sha256()
    if definition:
        digest.update(definition.encode())
    for folder in run.folders:
        for key in listing.keys_in((folder,)):
            name = key[len(folder) :]
            version = storage.objects[key]
            if name in ("run.json", "outcome.json", "state.json") or writer_name(name) is not None:
                meta[key] = version
            if clock is not None:
                inventory[key] = (
                    (version.etag or "")
                    if remote and isinstance(version, ObjectVersion)
                    else version
                )
                if not key.endswith(".open"):
                    digest.update(f"{key}\0{version}\0".encode())
    meta_inputs = sha256(json.dumps([meta, writers]).encode()).hexdigest()
    names = json.dumps(inventory) if clock is not None else None
    db.execute(
        """INSERT INTO next_files(address,experiment,folders,clock,target,meta_inputs,last_write,names,names_version)
           VALUES(?,?,?,?,?,?,?,?,?)""",
        (
            address,
            run.file.experiment,
            json.dumps(run.folders),
            clock,
            digest.hexdigest(),
            meta_inputs,
            run.last_write.isoformat() if run.last_write else None,
            names,
            sha256(json.dumps(list(inventory)).encode()).hexdigest() if names else None,
        ),
    )
    if meta_inputs != previous:
        return partial(read_run_metadata, storage, run, sorted(meta), require_writers=writers)
    return None


def panel_definition(report: Report, clock: str = "") -> str:
    """Fingerprint the panel settings, including the effective clock when supplied."""
    return sha256(
        (clock + "\0" + report.model_dump_json(include=report.model_fields_set)).encode()
    ).hexdigest()


def _mean_pace(data: RunData, reached: dict[str, float]) -> dict[str, float]:
    """Clock units per second between this run's first and latest sealed rows."""
    if not data.blocks:
        return {}
    first, last = data.blocks[0].header, data.blocks[-1].header
    seconds = (last.wall_last - first.wall_first) / 1000
    if seconds <= 0:
        return {}
    # Subtract the first recorded coordinate so the child never claims its parent's steps.
    start = {c.name: c.first for c in first.clocks if c.first is not None}
    return {
        c.name: (c.last - start[c.name]) / seconds
        for c in last.clocks
        if c.last is not None
        and c.name in start
        and c.last >= start[c.name]
        and c.last == reached.get(c.name)
    }


def _store_run(
    db: sqlite3.Connection,
    address: str,
    experiment: str,
    run: TrainingRunSummary | EvalRunSummary,
    file_sources: RunSources,
    machine_rate: Decimal | None,
) -> None:
    stored = run.stored
    file = stored.file if stored else None
    record = run.standing.record if run.standing else None
    job = record.launch.spec if record else None
    status = run.status
    training = isinstance(run, TrainingRunSummary)
    file_state: RunState | None
    file_continues = joined_continues = None
    if isinstance(run, TrainingRunSummary):
        file_job = run.job if file else None
        file_state = stored.stored_state if stored else None
        if file and file.continues:
            parent = file_sources.parent(experiment, file.continues)
            file_continues = _handoff(experiment, file.continues, parent)
        if run.continues:
            joined_continues = _handoff(experiment, run.continues, run.parent_address)
    else:
        # A tournament can arrive before the root that names its evaluation launch.
        file_state = run.file_state
        file_job = (file.job_name or file.job) if file else None
        if file_state and not file_job:
            file_job = "Evaluation"

    file_config = file.config_json if file else None
    fields = {
        "address": address,
        "file_continues": file_continues,
        "launcher_continues": joined_continues if joined_continues != file_continues else None,
        "experiment": experiment,
        "kind": "training" if training else "evaluation",
        "eval_last_write": run.last_write.isoformat()
        if isinstance(run, EvalRunSummary) and run.last_write
        else None,
        "file_job": file_job,
        "file_state": file_state,
        "recorded": stored is not None,
        "file_config": file_config,
        "launched_as": status.run if status else None,
        "launcher_job": (job.name or "Evaluation") if job and not (file and training) else None,
        "launcher_state": (run.allocation_phase or run.state).replace("_", " ") if status else None,
        "launcher_config": record.config_json if record and file_config is None else None,
        "source": _source(record) if record and training else None,
        "status": status.model_dump_json() if status else None,
        "machine_rate": f"${machine_rate:.2f}/hour" if machine_rate is not None else None,
        "max_attempts": job.max_attempts if job else None,
    }
    # Keep unchanged rows out of the WAL. Only the fixed column names form SQL.
    columns = ",".join(fields)
    values = ",".join(":" + key for key in fields)
    db.execute(
        f"INSERT OR REPLACE INTO runs({columns}) SELECT {values} "
        f"EXCEPT SELECT {columns} FROM runs WHERE address=:address",
        fields,
    )


def _run_link(address: str) -> str:
    return f'<a href="{run_path(address)}">{escape(address)}</a>'


def _handoff(experiment: str, edge: Continuation, parent: str | None) -> str:
    name = edge.parent.source_id
    recorded = run_address(name, experiment) if SAFE_NAME.fullmatch(name) else name
    link = _run_link(parent) if parent else escape(recorded)
    return f'<div class="context">Continued from {link} at {escape(edge.clock)} {number(edge.value)}</div>'


def _experiment_spending(
    limits: tuple[ExperimentLimit, ...], standing: dict[str, list[Standing]]
) -> dict[str, str]:
    # Only a launcher observation changes these amounts, including when a ceiling is removed.
    spending = {limit.experiment: limit.format_committed(show_limit=True) for limit in limits}
    for experiment, runs in standing.items():
        if experiment not in spending:
            committed = sum((run.committed_usd for run in runs), Decimal(0))
            amount = ExperimentLimit.format_usd(
                committed, estimated=any(run.commitment_estimated for run in runs)
            )
            spending[experiment] = f"{amount} committed"
    return spending


def _held_machines(machines: tuple[MachineStatus, ...]) -> str:
    links = []
    for status in machines:
        name = status.machine.name
        idle = ' <span class="idle">idle</span>' if not status.runs else ""
        links.append(f'<a href="/machines#machine-{quote(name)}">{escape(name)}{idle}</a>')
    rate = sum(status.cost.rental.usd_per_hour for status in machines if status.cost)
    held = "".join(links) or "<span>None</span>"
    return f'{held}<span class="rail-rate">${rate:.2f} an hour</span>'


def _machines_table(db: sqlite3.Connection, machines: tuple[MachineStatus, ...]) -> str:
    if not machines:
        return "<p>No machines held.</p>"
    occupied = [run for status in machines for run in status.runs]
    placements = {}
    if occupied:
        allocated = db.execute(
            """SELECT launched_as,address,launcher_state AS state,recorded,reached,preferred,
                      status,max_attempts
               FROM runs LEFT JOIN charts USING(address) WHERE launched_as IN (SELECT value FROM json_each(?))""",
            (json.dumps(occupied),),
        )
        placements = {row["launched_as"]: row for row in allocated}
    rows = []
    for status in machines:
        machine = status.machine
        runs = []
        for run in status.runs:
            row = placements.get(run)
            address = row["address"] if row else run
            detail = (
                _run_line(row, row["state"], _status(row), on_machine=machine.name) if row else ""
            )
            runs.append(f"<div>{_run_link(address)}{(' · ' + detail) if detail else ''}</div>")
        description = escape(describe_machine(status, available="ready"))
        if warning := machine_warning(status):
            description += f"<div>{escape(warning)}</div>"
        rows.append(
            f'<tr id="machine-{escape(machine.name)}"><th scope="row">{escape(machine.name)}</th><td>{escape(machine.supply)}</td>'
            f"<td>{description}</td><td>{''.join(runs) or 'Idle'}</td></tr>"
        )
    return _table(
        ("Machine", "Pool or on-demand", "Readiness, window and cost", "Occupied slots"), rows
    )


def _status(row: sqlite3.Row) -> Status | None:
    return Status.model_validate_json(row["status"]) if row["status"] is not None else None


def _state_reason(state: str, status: Status | None) -> str:
    if status is None:
        return ""
    if state == "queued":
        return status.reason or ""
    if not status.done:
        return ""
    outcome = (
        status.outcome
        if status.outcome != state and (state, status.outcome) != ("finished", "succeeded")
        else None
    )
    return " · ".join(filter(None, (outcome, status.cause)))


def _run_line(
    row: sqlite3.Row,
    state: str,
    status: Status | None,
    *,
    on_machine: str | None = None,
    overview: bool = False,
) -> str:
    parts = [f'<span class="pill">{escape(state)}</span>']
    facts = [] if overview else [_position(row, status)]
    if status:
        facts.append(_state_reason(state, status))
        facts.extend(
            fact
            for fact in launcher_facts(status, row["max_attempts"], on_machine=on_machine)
            if not overview or fact != status.formatted_spend
        )
    parts.extend(f"<span>{escape(fact)}</span>" for fact in facts if fact)
    return " · ".join(parts)


def _run_numbers(row: sqlite3.Row, status: Status | None, state: str, written: str) -> str:
    target = status.until if status else None
    clock = target.clock if target else row["preferred"]
    rates = _CLOCKS.validate_json(row["pace"]) if row["pace"] else {}
    rate = rates.get(clock) if clock else None
    values = [
        ("Clock", _position(row, status)),
        ("Latest metric", row["metric"]),
        ("Mean pace", f"{rate:.4g} {clock}/s" if rate is not None else None),
    ]
    if state == "running" and target and rate:
        reached = _CLOCKS.validate_json(row["reached"])[target.clock]
        seconds = max(0, target.value - reached) / rate
        try:
            end = datetime.fromtimestamp(row["sample_ms"] / 1000, UTC) + timedelta(seconds=seconds)
        except (OverflowError, ValueError, OSError):
            pass  # The projected date lies outside the calendar.
        else:
            values.append(("Ends about", end.strftime("%Y-%m-%d %H:%M UTC")))
    values.extend(
        (
            ("Dollars", status.formatted_spend if status else None),
            ("Machine rate", row["machine_rate"]),
        )
    )
    return (
        '<dl class="run-numbers">'
        + "".join(
            f"<div><dt>{label}</dt><dd>{escape(value or '—')}</dd></div>" for label, value in values
        )
        + f'<div><dt>Last file write</dt><dd id="last-write">{escape(written)}</dd></div></dl>'
    )


def _is_open(row: sqlite3.Row, state: str) -> bool:
    return row["phase"] != "done" if row["phase"] else state in ("queued", "running")


def _live_status(body: str, *, stale: bool = False, error: str | None = None) -> str:
    if error:
        body = f'<p role="status">{escape(error)}</p>' + body
    if stale:
        body += (
            f"<p>Runs with no launcher record show “no end recorded” after "
            f"a file observation confirms {_SILENT // timedelta(minutes=1)} minutes without a write.</p>"
        )
    return f'<div id="experiment-status" data-refresh="{_REFRESH * 1000}">{body}</div>'


def _table(columns: tuple[str, ...], rows: list[str]) -> str:
    headers = "".join(f"<th>{escape(column)}</th>" for column in columns)
    return (
        f'<div class="scroll"><table><thead><tr>{headers}</tr></thead>'
        f"<tbody>{''.join(rows)}</tbody></table></div>"
    )


def _run_dot(
    address: str, state: str, position: str | None, machine: str | None, *, freshness: str = ""
) -> str:
    facts = (address, state, position, machine, freshness)
    label = escape(" · ".join(fact for fact in facts if fact))
    return (
        f'<a class="run-dot" href="{run_path(address)}" aria-label="{label}" title="{label}">'
        f'<i class="state-dot" aria-hidden="true" data-state="{escape(state)}"></i></a>'
    )


def _card(name: str, panels: list[str], dots: list[str], counts: Counter[str], footer: str) -> str:
    totals = " · ".join(f"{count} {escape(state)}" for state, count in sorted(counts.items()))
    chart = ""
    if panels:
        data = ",".join(panels).replace("<", "\\u003c")
        chart = f'<div class="card-charts"><script type="application/json">[{data}]</script></div>'
    return (
        f'<article class="card experiment-card"><h3><a href="/experiments/{quote(name)}">{escape(name)}</a></h3>'
        f'{chart}<div class="run-dots">{"".join(dots)}</div>'
        f"<p>{totals}</p><footer>{footer}</footer></article>"
    )


def _experiment_cards(title: str, cards: list[str]) -> str:
    body = (
        f'<div class="grid multiples">{"".join(cards)}</div>'
        if cards
        else f"<p>No {title.lower()} experiments.</p>"
    )
    return f'<section class="sec"><h2>{title}</h2>{body}</section>'


def _status_page(title: str, status: str) -> str:
    return _document(
        title,
        f'<header class="head"><h1>{escape(title)}</h1></header>{status}',
    )


def _display_state(row: sqlite3.Row) -> str:
    state: str = row["state"]
    if state == "running" and row["phase"] is None and row["last_write"]:
        if datetime.fromisoformat(row["at"]) - datetime.fromisoformat(row["last_write"]) >= _SILENT:
            return "no end recorded"
    return state


def _uncharted(row: sqlite3.Row) -> bool:
    return row["target"] is not None and row["inputs"] is None


def _empty_section(row: sqlite3.Row, subject: str, recorded: str) -> str:
    # Only a successful listing can establish that a section is empty.
    if subject in ("Curves", "Checkpoints") and _uncharted(row):
        content = "Charts" if subject == "Curves" else "Checkpoints"
        if row["chart_error"]:
            return f"<p>{content} could not be read; retrying.</p>"
        return f"<p>Loading {content.lower()}…</p>"
    message = recorded if row["at"] else f"{subject} appear once the view has read the run files."
    return f"<p>{message}</p>"


def _no_files(row: sqlite3.Row) -> bool:
    """An accepted listing found no file for the run; without one, its last write is unknown."""
    return row["last_write"] is None and bool(row["at"])


def _file_age(at: str | None, now: datetime, label: str) -> str:
    return f"{label} {_age(at, now)}" if at else "File observation unavailable"


def _observation_ages(
    row: sqlite3.Row, now: datetime, *, launcher: bool, files: str = "Run files listed"
) -> list[str]:
    ages = [_file_age(row["at"], now, files)]
    if row["launcher_at"] is None:
        ages.append("Launcher observation unavailable")
    elif launcher:
        if row["last_loop"]:
            ages.append(f"last loop {_age(row['last_loop'], now)}")
        if not row["at"] or abs(
            datetime.fromisoformat(row["at"]) - datetime.fromisoformat(row["launcher_at"])
        ) > timedelta(seconds=_REFRESH):
            ages.append(f"launcher observed {_age(row['launcher_at'], now)}")
    return ages


def _position(row: sqlite3.Row, status: Status | None) -> str:
    # Once a run has a record, its sealed clocks own the position. The
    # launcher can still supply a target before any rows arrive.
    clocks = _CLOCKS.validate_json(row["reached"]) if row["reached"] else {}
    if status and not row["recorded"]:
        clocks = status.clocks
    return format_position(clocks, row["preferred"], status.until if status else None)


def format_position(
    clocks: dict[str, float], preferred: str | None, target: Until | None = None
) -> str:
    if target:
        limit = number(target.value)
        at = clocks.get(target.clock)
        if at is None:
            return f"Target {target.clock} {limit}"
        return f"{target.clock} {number(at)} / {limit}"
    clock = preferred if preferred in clocks else next(iter(clocks), None)
    return f"{clock} {number(clocks[clock])}" if clock else ""


def _retained_output(body: str, gaps: bool) -> str:
    html = (
        '<pre id="retained-output" class="console" tabindex="0" aria-label="Retained console">'
        f"{escape(body)}</pre>"
    )
    return html + ("<p>Some console output is missing from retention.</p>" if gaps else "")


def _console(row: sqlite3.Row, collected: str) -> str:
    if row["body"] is not None:
        console = _retained_output(row["body"], row["gaps"])
        hidden = "" if collected else " hidden"
        console = f'<p id="console-collected"{hidden}>{collected}</p>' + console
    elif row["launched_as"]:
        console = "<p>Waiting for retained console.</p>"
    elif row["launcher_at"] is None:
        console = "<p>Waiting for the selected launcher.</p>"
    else:
        console = "<p>Console was not recorded.</p>"
    if row["launched_as"]:
        console += (
            f"<p>Showing up to {ConsoleTail.max_lines} lines. Read the full retained console with "
            f"<code>etude logs --run {escape(shlex.quote(row['launched_as']))}</code></p>"
        )
    return f'<section class="sec" id="console"><h2>Console</h2>{console}</section>'


def _source(record: RunRecord) -> str:
    job = record.launch.spec
    if not job.repo or not job.revision:
        return ""
    source = f"<p>Source {escape(line(record.launch.source, job.revision))}</p>"
    if record.launch.source:
        source += f"<p>Commit <code>{escape(job.revision)}</code></p>"
    return source


def checkpoint_table(stored: RunData) -> str | None:
    rows = []
    for checkpoint in stored.checkpoints:
        # Wall clocks are fractional hours; four significant digits read as a position.
        clocks = ", ".join(
            f"{k} {number(v) if float(v).is_integer() else f'{v:.4g}'}"
            for k, v in checkpoint.at.items()
        )
        marker = (
            f' data-last-checkpoint="{escape(json.dumps(checkpoint.at))}"'
            if checkpoint is stored.checkpoints[-1]
            else ""
        )
        rows.append(
            f"<tr{marker}><td>{checkpoint.ordinal}</td><td>{escape(checkpoint.name)}</td><td>{escape(clocks)}</td></tr>"
        )
    return _table(("Ordinal", "Checkpoint", "Clock position"), rows) if rows else None


def _config(row: sqlite3.Row) -> str:
    config = row["config"]
    if config is not None:
        shown = f'<pre class="scroll">{escape(config)}</pre>'
    else:
        shown = _empty_section(row, "Config details", "No config recorded.")
    source = row["source"] or ""
    return f'<section class="sec" id="config"><h2>Config</h2>{shown}{source}</section>'


def _checkpoint_section(row: sqlite3.Row) -> str:
    checkpoints = row["checkpoints"] or _empty_section(
        row, "Checkpoints", "No checkpoints recorded."
    )
    return f'<section class="sec" id="checkpoints"><h2>Checkpoints</h2>{checkpoints}</section>'


def _age(at: datetime | str | None, now: datetime) -> str:
    if at is None:
        return "unknown"
    if isinstance(at, str):
        at = datetime.fromisoformat(at)
    seconds = max(0, int((now - at).total_seconds()))
    for unit, scale in (("d", 86400), ("h", 3600), ("min", 60)):
        if seconds >= scale:
            return f"{seconds // scale} {unit} ago"
    return f"{seconds} s ago"


def _observation(
    page: str, token: str, message: str, collected: str = "", written: str = ""
) -> str:
    return (
        f'<p class="context" id="{page}-observation" data-refresh="{_REFRESH * 1000}" '
        f'data-version="{token}" data-collected="{escape(collected)}" data-written="{escape(written)}">{escape(message)}</p>'
    )


def _breadcrumbs(experiment: str | None, *, run: str | None = None, report: bool = False) -> str:
    pages = [("Experiments", "/")]
    if experiment is not None:
        path = f"/experiments/{quote(experiment, safe='')}"
        pages.append((experiment, path))
        if report:
            pages.append(("Report", path + "/report"))
    if run is not None:
        label = run.removeprefix(experiment + "/") if experiment else run
        pages.append((label, run_path(run)))
    links = []
    for i, (label, url) in enumerate(pages):
        current = ' aria-current="page"' if i == len(pages) - 1 else ""
        links.append(f'<a href="{escape(url)}"{current}>{escape(label)}</a>')
    separator = '<span aria-hidden="true">›</span>'
    return f'<nav class="breadcrumbs" aria-label="Breadcrumb">{separator.join(links)}</nav>'


def _shell(html: str, rail: str, breadcrumbs: str = "") -> str:
    # Both document templates put body tags outside escaped author content.
    opening = (
        f'<body>{rail}<div class="view-body"><p id="status-error" role="status"></p>{breadcrumbs}'
    )
    closing = f"</div><script>{read_asset('refresh_status.js')}</script></body>"
    return html.replace("<body>", opening, 1).replace("</body>", closing, 1)


def _waiting_run_page(address: str, notice: str, rail: str) -> str:
    experiment, _, _ = address.rpartition("/")
    return _shell(_document("Run", notice), rail, _breadcrumbs(experiment or None, run=address))


def _report_error_page(experiment: str, reason: str, rail: str) -> str:
    html = _document(
        "Experiment report",
        f'<p role="status">Report build failed: {escape(reason)}</p>'
        '<button onclick="location.reload()">Retry report</button>',
    )
    return _shell(html, rail, _breadcrumbs(experiment, report=True)) if rail else html


def _run_tabs(tab: str) -> str:
    links = "".join(
        f'<a href="?tab={name}"'
        + (' aria-current="page"' if name == tab else "")
        + f">{name.title()}</a>"
        for name in _RUN_TABS
    )
    return f'<nav class="tabs" aria-label="Run tabs">{links}</nav>'


def _chart_page(address: str, payload: str | None, heading: str, side: str, empty: str) -> str:
    if payload is not None:
        return render_run(address, payload, heading, side)
    body = f'<section class="sec" id="charts"><h2>Charts</h2>{empty}</section>'
    return _document(address, heading + (render_overview(body, side) if side else body))


def _document(title: str, body: str) -> str:
    css = read_asset("page.css")
    return (
        f'<!doctype html><html lang="en"><meta charset="utf-8">'
        f'<meta name="viewport" content="width=device-width, initial-scale=1">'
        f'<title>{escape(title)} · Etude</title><style>{css}</style><body><main class="wrap">{body}</main></body></html>'
    )


def declaration_commit(file: Path) -> str | None:
    """Only attribute a local declaration to HEAD when its file is clean and tracked."""
    try:
        status = subprocess.run(
            [
                "git",
                "--no-optional-locks",
                "--literal-pathspecs",
                "-C",
                str(file.parent),
                "status",
                "--porcelain=v2",
                "--branch",
                "--no-ahead-behind",
                "--ignored",
                "--untracked-files=all",
                "--",
                file.name,
            ],
            capture_output=True,
        )
    except OSError:
        return None
    lines = status.stdout.splitlines()
    if status.returncode or any(not line.startswith(b"# ") for line in lines):
        return None
    return next(
        (
            m[1].decode()
            for line in lines
            if (m := re.fullmatch(rb"# branch\.oid ([0-9a-f]+)", line))
        ),
        None,
    )


class _PageSnapshot(Protocol):
    def run(self, address: str, *, tab: str, observe: bool = False) -> str | None: ...
    def rail(self, section: str) -> str: ...
    def experiments(self) -> str: ...
    def machines(self) -> str: ...
    def experiment_status(
        self,
        experiment: str,
        *,
        file: Path | None,
        run: str | None,
        tab: str,
        curves: str | None,
        observe: bool = False,
    ) -> str | None: ...


def _report_page(
    experiment: str, ready: bool, rail: str, observe: bool, refresh: bool, build: Callable[[], str]
) -> str:
    breadcrumbs = _breadcrumbs(experiment, report=True) if rail and not observe else ""
    if not ready:
        if refresh:
            raise ValueError("Waiting for run files.")
        notice = _observation("report", "waiting", "Waiting for run files.")
        return (
            notice + rail if observe else _shell(_document(experiment, notice), rail, breadcrumbs)
        )
    if observe:
        return _observation("report", "ready", "Building report…") + rail
    report_html = build()
    return _shell(report_html, rail, breadcrumbs) if rail else report_html


def _browse_page(
    view: _PageSnapshot,
    path: str,
    query: dict[str, list[str]],
    files: Mapping[str, Path],
    reports: Callable[[], str],
    *,
    observe: bool,
) -> str | None:
    tab = query.get("tab", [""])[0]
    if path.startswith("/runs/"):
        html = view.run(
            path.removeprefix("/runs/"),
            tab=tab if tab in _RUN_TABS else "overview",
            observe=observe,
        )
        if html is None:
            return None
        rail = view.rail("/")
        return html + rail if observe else _shell(html, rail)

    fragment = observe or path.endswith("/status")
    route = path.removesuffix("/status") or "/"
    section = "/"
    breadcrumbs = ""
    if route == "/":
        title, status = "Experiments", view.experiments()
    elif route == "/machines":
        title, status = "Machines", view.machines()
        section = route
    elif route == "/reports":
        title, status = "Reports", reports()
        section = route
    elif match := _EXPERIMENT_ROUTE.fullmatch(path):
        fragment = observe or match[2] == "/status"
        title = match[1]
        found = view.experiment_status(
            title,
            file=files.get(title),
            run=query.get("run", [""])[0] or None,
            tab=tab if tab in _DETAIL_TABS else "console",
            curves=query.get("curves", [None])[0] if fragment else None,
            observe=observe,
        )
        if found is None:
            return None
        status = found
        if not fragment:
            breadcrumbs = _breadcrumbs(title)
            status = _experiment_tabs(title, status)
    else:
        return None
    rail = view.rail(section)
    if fragment:
        return status + rail
    return _list_page(title, status, rail, section, breadcrumbs)


def discover_files(path: Path | None, known: Mapping[str, Path]) -> dict[str, Path]:
    if path is None:
        return {}
    files = experiment_files(path, known=known.values()) if path.is_dir() else [path]
    return {file.stem: file for file in files}


_DISCONNECTED = (BrokenPipeError, ConnectionResetError, ConnectionAbortedError)


class _ViewServer(ThreadingHTTPServer):
    def __init__(self, address: tuple[str, int], handler: type[BaseHTTPRequestHandler]) -> None:
        super().__init__(address, handler)
        host = address[0] if address[0] not in ("", "0.0.0.0") else "127.0.0.1"
        self.origin = f"http://{host}:{self.server_port}"

    def handle_error(
        self, request: socket.socket | tuple[bytes, socket.socket], client_address: object
    ) -> None:
        # A reload, closed tab or cancelled fetch drops its connection mid-reply.
        if isinstance(sys.exc_info()[1], _DISCONNECTED):
            return
        super().handle_error(request, client_address)


class ReportBuilds:
    """Share an in-flight report and keep builds from competing for the report store."""

    def __init__(self) -> None:
        self._building = threading.Lock()
        self._sharing = threading.Lock()
        self._pending: dict[str, Future[str]] = {}

    def build(self, experiment: str, generate: Callable[[], str]) -> str:
        with self._sharing:
            shared = self._pending.get(experiment)
            if shared is None:
                self._pending[experiment] = Future()
        if shared is not None:
            return shared.result()

        # The request's thread owns the build so closing the listener never waits for it.
        try:
            with self._building:
                html = generate()
        except BaseException as error:
            with self._sharing:
                self._pending.pop(experiment).set_exception(error)
            raise
        with self._sharing:
            self._pending.pop(experiment).set_result(html)
        return html


class Server(_ViewServer):
    def __init__(
        self, source: Storage | Path | str, path: Path | None, address: tuple[str, int]
    ) -> None:
        self.path = path.absolute() if path else None
        self.index = ChartIndex(as_storage(source), path)
        self.files = self.index.declared_files()
        self.pages = Pages(self.index.source)
        self._find_files()
        self._lock = threading.Lock()
        self._reports = ReportBuilds()
        self._served: dict[str, ServedReport] = {}
        self._address = ExitStack()
        super().__init__(address, _Handler)
        try:
            self._reclaim = self._address.enter_context(advertise(self.origin))
        except BaseException:
            self.server_close()
            raise

    def server_close(self) -> None:
        try:
            self._address.close()
            self.index.close()
        finally:
            super().server_close()

    def _find_files(self) -> str | None:
        """Update `files`, or say why the folder's files cannot be told apart.

        The last known files keep their reports meanwhile; runs come from the
        source and keep refreshing.
        """
        if self.path is None:
            return None
        try:
            self.files = discover_files(self.path, self.files)
        except Exception as error:
            return f"Experiment files: {explain(error)}"
        return None

    def refresh_files(self) -> None:
        error = self._find_files()
        self.index.refresh_files(self.files, error)

    def refresh_launcher(self) -> None:
        self._reclaim()
        self.index.refresh_launcher()

    def serve_forever(self, poll_interval: float = 0.5) -> None:
        stop = threading.Event()

        def poll(refresh: Callable[[], None]) -> None:
            while not stop.is_set():
                try:
                    refresh()
                except Exception as error:
                    # Publication itself can fail (for example, a full index disk).
                    print(explain(error), file=sys.stderr, flush=True)
                stop.wait(_REFRESH)

        with ThreadPoolExecutor(2, thread_name_prefix="etude-view") as readers:
            readers.submit(poll, self.refresh_launcher)
            readers.submit(poll, self.refresh_files)
            try:
                super().serve_forever(poll_interval)
            finally:
                stop.set()

    def page(self, route: str, *, refresh: bool = False) -> str | None:
        url = urlsplit(route)
        path = unquote(url.path)
        query = parse_qs(url.query)
        observe = query.get("observe") == ["1"]
        if report := _REPORT_ROUTE.fullmatch(path):
            return self._report_page(
                report[1], observe=observe, embed=query.get("embed") == ["1"], refresh=refresh
            )

        with self.index.snapshot() as view:

            def reports() -> str:
                with self._lock:
                    served = self._served.copy()
                return view.reports(self.files, served)

            return _browse_page(view, path, query, self.files, reports, observe=observe)

    def _report_page(
        self, experiment: str, *, observe: bool, embed: bool, refresh: bool
    ) -> str | None:
        with self.index.snapshot() as view:
            ready = view.report_ready(experiment, declared=experiment in self.files)
            if ready is None:
                return None
            rail = "" if embed else view.rail("/reports")
        # Release the index snapshot before building or waiting on an authored report.
        with self._lock:
            waiting = not ready and experiment not in self._served
        return _report_page(
            experiment,
            not waiting,
            rail,
            observe,
            refresh,
            lambda: self._report(experiment, refresh=refresh),
        )

    def _report(self, experiment: str, *, refresh: bool) -> str:
        def build() -> str:
            with self._lock:
                report = self._served.get(experiment)
                if not refresh and report is not None:
                    return report.html
            report = self._build_report(experiment)
            with self._lock:
                self._served[experiment] = report
            return report.html

        with self._lock:
            report = self._served.get(experiment)
            if not refresh and report is not None:
                return report.html
        return self._reports.build(experiment, build)

    def _build_report(self, experiment: str) -> ServedReport:
        file = self.files.get(experiment)
        commit = declaration_commit(file) if file else None
        page = self.pages.build(file, experiment=experiment)
        return render_report(page, file, commit)


def stale_report(html: str) -> str:
    notice = "New evidence is available. Showing the last successful report."
    return html.replace("<body>", f'<body><p role="status">{notice}</p>', 1)


def render_report(page: Page, file: Path | None, commit: str | None) -> ServedReport:
    control = (
        '<button id="refresh-report">Refresh report</button> '
        '<span id="refresh-status" role="status"></span>'
        f"<script>{read_asset('refresh_report.js')}</script>"
    )
    html = render(page, heading=control)
    declaration = "Default"
    if page.origin:
        declaration = (
            commit[:12]
            if file and commit and declaration_commit(file) == commit
            else "Working tree"
        )
    return ServedReport(
        html=html,
        built=datetime.now(UTC),
        declaration=declaration,
        headline=page.headline(),
        runs_label="Eval only"
        if page.selections and not page.training.runs
        else str(len(page.training.runs)),
    )


class _ViewHandler(BaseHTTPRequestHandler):
    def do_GET(self) -> None:  # noqa: N802
        if urlsplit(self.path).path == "/favicon.ico":
            self.send_response(204)
            self.end_headers()
            return
        self._respond(refresh=False)

    def _respond(self, *, refresh: bool) -> None:
        raise NotImplementedError

    def _reply(self, status: int, body: str | bytes = "", media: str = "text/plain") -> None:
        data = body.encode() if isinstance(body, str) else body
        self.send_response(status)
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Content-Type", media + "; charset=utf-8")
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(data)

    def log_message(self, format: str, *args: object) -> None:
        pass


class _Handler(_ViewHandler):
    server: Server

    def do_POST(self) -> None:  # noqa: N802
        if not self._report_route():
            self.send_error(405)
            return
        self._respond(refresh=True)

    def _report_route(self) -> re.Match[str] | None:
        return _REPORT_ROUTE.fullmatch(unquote(urlsplit(self.path).path))

    def _respond(self, *, refresh: bool) -> None:
        html: str | None = None
        try:
            html = self.server.page(self.path, refresh=refresh)
            status = 200 if html else 404
            if html is None and urlsplit(self.path).path.startswith("/runs/"):
                # A train prints its link before the next listing can discover it.
                with self.server.index.snapshot() as view:
                    address = unquote(urlsplit(self.path).path.removeprefix("/runs/"))
                    html = _waiting_run_page(address, view.waiting(), view.rail("/"))
            body = (html or "Not found.").encode()
        except (Exception, SystemExit) as error:
            reason = explain(error)
            if not refresh and (route := self._report_route()):
                rail = ""
                if parse_qs(urlsplit(self.path).query).get("embed") != ["1"]:
                    with self.server.index.snapshot() as view:
                        rail = view.rail("/reports")
                html = _report_error_page(route[1], reason, rail)
                body, status = html.encode(), 500
            else:
                body, status = reason.encode(), 404 if isinstance(error, ValueError) else 500
        self._reply(status, body, "text/html" if html else "text/plain")


def serve(source: Storage, path: Path | None, address: tuple[str, int]) -> None:
    with Server(source, path, address) as server:
        run_view(server, server.origin)


def run_view(server: ThreadingHTTPServer, origin: str) -> None:
    def stop_view(signum: int, frame: FrameType | None) -> None:
        raise KeyboardInterrupt

    previous = signal.signal(signal.SIGTERM, stop_view)
    try:
        print(origin + "/", flush=True)
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        signal.signal(signal.SIGTERM, previous)


class RunDetail(Record):
    revision: int
    evidence_revision: int
    received: datetime
    last_progress_at: datetime | None
    error: str | None
    payload: str | None
    attempt_number: int
    sequence: int | None
    state: str
    summary: str | None
    position: str | None
    attempt: AttemptObservation | None
    checkpoints: str | None
    experiment: str
    kind: str | None
    files: tuple[str, ...]
    storage_root: str | None
    # Why the latest attempt's last evaluation block could not be read from storage.
    block_error: str | None


class AttemptProgress(Record):
    """How far the hosted run's latest attempt says it has got."""

    clocks: dict[str, float]
    tally: Tally | None
    until: Until | None

    @classmethod
    def of(cls, attempt: AttemptObservation) -> AttemptProgress:
        return cls(clocks=attempt.clocks, tally=attempt.tally, until=attempt.context.until)


def hosted_position(
    reached: dict[str, float] | None, progress: AttemptProgress | None, run_clock: str | None
) -> str:
    """One position for a hosted run, with the rules of the local view's `_position`.

    Sealed clocks lead once any block has arrived; the live attempt supplies the
    target and, before the first seal, its own clocks. An evaluation shows its tally.
    """
    if progress and progress.tally:
        return str(progress.tally)
    until = progress.until if progress else None
    if reached:
        return format_position(
            reached, run_clock, until if until and until.clock in reached else None
        )
    return format_position(progress.clocks, run_clock, until) if progress else ""


def _block_error(chart: RunDetail) -> str:
    if chart.block_error:
        return (
            '<p role="status">The view could not read an evaluation block from storage; '
            f"the worker will send it again. {escape(chart.block_error)}</p>"
        )
    return ""


def _evaluation_storage(chart: RunDetail) -> str:
    """Where an evaluation's tables can be read, or why the view cannot read them."""
    if chart.storage_root is None:
        return (
            '<p role="status">No shared storage is configured for this attempt; '
            "evaluation tables remain on its machine.</p>"
        )
    return _block_error(chart)


def _attempt_panel(chart: RunDetail, tab: str) -> str:
    attempt = chart.attempt
    if tab == "files":
        files = "".join(f"<li><code>{escape(key)}</code></li>" for key in chart.files)
        notice = _block_error(chart) if chart.kind != "evaluation" else ""
        return f'<section class="sec"><h2>Files</h2><p>Evidence received by this view. Checkpoint weights and job outputs remain in canonical storage.</p>{notice}<ul class="file-keys">{files}</ul></section>'
    marks = chart.checkpoints or "<p>No checkpoint records received.</p>"
    checkpoints = f'<section class="sec"><h2>Checkpoints</h2>{marks}</section>'
    if tab == "checkpoints":
        return checkpoints
    if tab == "console":
        return _attempt_console(attempt.console if attempt else None)
    if attempt is None:
        waiting = "<p>Waiting for an attempt observation.</p>"
        return waiting + checkpoints if tab == "overview" else waiting
    context = attempt.context
    config = ""
    if context.source:
        config += f"<p>Source <code>{escape(context.source)}</code></p>"
    if context.config is not None:
        config += (
            f'<section class="sec"><h2>Config</h2><pre>{escape(context.config)}</pre></section>'
        )
    if tab == "config":
        return config or "<p>No config received.</p>"
    return config + checkpoints + _attempt_console(attempt.console)


def _attempt_console(console: ConsoleObservation | None) -> str:
    label = "Waiting for retained console."
    if console:
        label = "Final output" if console.complete else "Incomplete output"
        if not console.body:
            label += " · silent" if console.complete else " · no output yet"
    output = _retained_output(console.body, console.gaps) if console else ""
    return f'<section class="sec" id="console"><h2>Console</h2><p>{label}</p>{output}</section>'


def _hosted_state(
    state: str, received: datetime, last_progress_at: datetime | None, now: datetime
) -> str:
    if now - received >= _SILENT:
        if state == "delivering":
            return "delivery unconfirmed"
        if state in ("running", "setting_up"):
            return "no end recorded"
    if state == "running" and last_progress_at is not None and now - last_progress_at >= _SILENT:
        return "stalled"
    return state.replace("_", " ")


def _hosted_freshness(received: datetime, last_progress_at: datetime | None, now: datetime) -> str:
    push = "Last push " + _age(received, now)
    return (
        push
        if last_progress_at is None
        else push + " · Last progress " + _age(last_progress_at, now)
    )


@dataclass(frozen=True)
class RunRow:
    experiment: str
    address: str
    job: str | None
    state: str
    received: datetime
    last_progress_at: datetime | None
    position: str | None
    machine: str | None
    order: int | None
    definition: str | None
    headline: str | None
    latest: str | None

    def display_state(self, now: datetime) -> str:
        return _hosted_state(self.state, self.received, self.last_progress_at, now)


def _hosted_panel(rows: list[RunRow]) -> tuple[str | None, int | None]:
    newest = max((r for r in rows if r.order is not None), key=lambda r: r.received, default=None)
    if newest is None:
        return None, None
    return newest.definition, min(
        r.order for r in rows if r.definition == newest.definition and r.order is not None
    )


def _waiting_for_push() -> str:
    return _observation("run", "waiting", "Waiting for the run to appear in the hosted push feed.")


_WAITING_FOR_METRICS = "<p>Waiting for sealed metrics.</p>"


def _hosted_run_summary(chart: RunDetail, state: str) -> str:
    facts = (chart.summary or f"Attempt {chart.attempt_number}", chart.position)
    return " · ".join(
        (f'<span class="pill">{escape(state)}</span>', *(escape(f) for f in facts if f))
    )


class _ServerPages:
    """Render a single committed push snapshot with the same routes as the pull view."""

    def __init__(self, view: PostgresSnapshot) -> None:
        self.view = view
        self.open_experiments = view.open_experiments()

    def rail(self, section: str) -> str:
        links = "".join(
            f'<a href="/experiments/{quote(name)}">{escape(name)}</a>'
            for name in self.open_experiments
        )
        return _rail(
            section, links or "<span>None</span>", "<span>Machine inventory unavailable here</span>"
        )

    def run(self, address: str, *, tab: str, observe: bool = False) -> str | None:
        chart = self.view.detail(address, tab=tab, observe=observe)
        if chart is None:
            return _waiting_for_push() if observe else None
        now = self.view.now
        message = _hosted_freshness(chart.received, chart.last_progress_at, now)
        if chart.error:
            message += f" · {chart.error}"
        token = f"{chart.revision}-{sha256((chart.error or '').encode()).hexdigest()[:12]}"
        if tab == "files":
            token += f"-{chart.evidence_revision}"
        state = _hosted_state(chart.state, chart.received, chart.last_progress_at, now)
        token += (
            f"-{chart.attempt_number}-{chart.sequence}-{int(chart.block_error is not None)}-{state}"
        )
        notice = _observation(
            "run",
            token,
            message
            + (
                f" · {state}"
                if state in ("stalled", "no end recorded", "delivering", "delivery unconfirmed")
                else ""
            ),
        )
        if observe:
            return notice
        evaluation = chart.kind == "evaluation"
        title = ("Evaluation · " if evaluation else "") + escape(address)
        heading = (
            _breadcrumbs(chart.experiment, run=address)
            + f'<header class="head"><h1>{title}</h1></header>'
            + f"<p>{_hosted_run_summary(chart, state)}</p>"
        )
        if evaluation:
            heading += _evaluation_storage(chart)
            if chart.storage_root is not None:
                heading += f'<p>Evaluation scores are in the <a href="/experiments/{quote(chart.experiment)}#report">experiment report</a>.</p>'
            links = '<p><a href="?tab=console">Console</a> · <a href="?tab=files">Files</a></p>'
            section = _attempt_panel(chart, "files" if tab == "files" else "console")
            return _document(address, heading + links + notice + section)
        heading += _run_tabs(tab) + notice
        if tab in ("overview", "charts"):
            return _chart_page(
                address,
                chart.payload,
                heading,
                _attempt_panel(chart, tab) if tab == "overview" else "",
                _WAITING_FOR_METRICS,
            )
        return _document(address, heading + _attempt_panel(chart, tab))

    def experiments(self) -> str:
        rows = self.view.rows(None)
        now = self.view.now
        if not rows:
            return _live_status("<p>Waiting for runs in the hosted push feed.</p>")
        opened: list[str] = []
        completed: list[str] = []
        for name, members in groupby(rows, lambda r: r.experiment):
            runs = list(members)
            panel = _hosted_panel(runs)
            totals = Counter(r.display_state(now) for r in runs)
            dots = [
                _run_dot(
                    r.address,
                    r.display_state(now),
                    r.position,
                    r.machine,
                    freshness=_hosted_freshness(r.received, r.last_progress_at, now),
                )
                for r in runs
            ]
            panels = [r.headline for r in runs if r.headline and (r.definition, r.order) == panel]
            age = _age(max(r.received for r in runs), now)
            cards = opened if name in self.open_experiments else completed
            cards.append(_card(name, panels, dots, totals, "Last push " + age))
        return _live_status(
            _experiment_cards("Open", opened) + _experiment_cards("Completed", completed)
        )

    def reports(self, files: Mapping[str, Path]) -> str:
        return _reports(
            self.view.experiments(),
            self.open_experiments,
            files,
            self.view.report_index(),
            "Not started",
        )

    def machines(self) -> str:
        return _live_status(
            "<p>Machine inventory unavailable here. Run <code>etude machines</code> on the launcher.</p>"
        )

    def experiment_status(
        self,
        experiment: str,
        *,
        file: Path | None,
        run: str | None,
        tab: str,
        curves: str | None,
        observe: bool = False,
    ) -> str | None:
        rows = self.view.rows(experiment)
        if not rows and file is None:
            return None
        now = self.view.now
        addresses = {r.address for r in rows}
        selected = rows[0].address if rows else None
        if run:
            selected = next(
                (key for key in (run, experiment + "/" + run) if key in addresses), None
            )
        panel = _hosted_panel(rows)
        detail = ""
        body = []
        for row in rows:
            short = row.address.removeprefix(experiment + "/")
            pick = f"/experiments/{quote(experiment)}?run={quote(row.address, safe='@')}&amp;tab="
            state = row.display_state(now)
            current = ' aria-current="true"' if row.address == selected else ""
            metric = row.latest if (row.definition, row.order) == panel else None
            freshness = _hosted_freshness(row.received, row.last_progress_at, now)
            body.append(
                f'<tr><td><a title="{escape(row.address)}" href="{pick}{tab}#run-detail"{current}>{escape(short)}</a>'
                f'<small>{escape(row.job or "")}</small></td><td><span class="pill">{escape(state)}</span></td>'
                f"<td>{escape(row.position or '—')}<small>{freshness}</small></td>"
                f"<td>{escape(metric or '—')}</td><td>{escape(row.machine or '—')}</td><td>—</td></tr>"
            )
            if row.address == selected:
                found = self.view.detail(selected, tab=tab, observe=observe, mounted=curves)
                assert found is not None
                evaluation = found.kind == "evaluation"
                if tab == "curves" and evaluation and found.storage_root is None:
                    section = ""
                elif tab == "curves":
                    generation = str(found.revision)
                    section = (
                        _curves_section(found.kind, generation, found.payload)
                        if evaluation or found.payload or curves == generation
                        else _WAITING_FOR_METRICS
                    )
                else:
                    section = _attempt_panel(found, tab)
                if evaluation:
                    section += _evaluation_storage(found)
                if found.error:
                    section += f'<p role="status">{escape(found.error)}</p>'
                detail = _run_detail(
                    selected, pick, tab, section, _hosted_run_summary(found, state)
                )
        if run and selected is None:
            detail = "<p>The selected run is unavailable in this experiment.</p>"
        return _live_status(_experiment_table(body, detail, "Waiting for the first push."))


class EtudeServer(_ViewServer):
    def __init__(
        self,
        address: tuple[str, int],
        store: ServerStore,
        secret: bytes,
        audience: str | None,
    ) -> None:
        self.store = store
        self.secret, self.audience = secret, audience
        super().__init__(address, _ServerHandler)


class _ServerHandler(_ViewHandler):
    server: EtudeServer

    def _respond(self, *, refresh: bool) -> None:
        # The local view runs without the optional Postgres driver.
        from psycopg import OperationalError  # noqa: PLC0415

        url = urlsplit(self.path)
        if url.path == "/healthz":
            return self._reply(200, "ok")
        query = parse_qs(url.query)
        path = unquote(url.path)
        observe = query.get("observe") == ["1"]
        store = self.server.store
        html: str | None
        rail: str | None = None
        report = _REPORT_ROUTE.fullmatch(path)
        try:
            # A new declaration in the watched folder opens at its URL without visiting /reports.
            experiment_page = _EXPERIMENT_ROUTE.fullmatch(path)
            if not observe and (
                report
                or path == "/reports"
                or (experiment_page and experiment_page[1] not in store.files)
            ):
                store.refresh_files()
            if report:
                experiment = report[1]
                with store.snapshot() as view:
                    ready = view.report_ready(experiment, declared=experiment in store.files)
                    rail = (
                        "" if query.get("embed") == ["1"] else _ServerPages(view).rail("/reports")
                    )
                if ready is None:
                    return self._reply(404)
                if refresh and not ready:
                    return self._reply(404, "Waiting for run files.")
                # Release the read transaction before building a missing or explicitly refreshed report.
                html = _report_page(
                    experiment,
                    ready,
                    rail,
                    observe,
                    refresh,
                    lambda: store.report(experiment, refresh=refresh),
                )
                code = 200
            else:
                with store.snapshot() as view:
                    pages = _ServerPages(view)

                    html = _browse_page(
                        pages,
                        path,
                        query,
                        store.files,
                        partial(pages.reports, store.files),
                        observe=observe,
                    )
                    code = 200 if html else 404
                    if html is None and path.startswith("/runs/"):
                        html = _waiting_run_page(
                            path.removeprefix("/runs/"), _waiting_for_push(), pages.rail("/")
                        )
        except _DISCONNECTED:
            raise
        except (Exception, SystemExit) as error:
            reason = explain(error)
            print(reason, file=sys.stderr, flush=True)
            unavailable = isinstance(error, (OperationalError, StorageUnavailable, ContentMismatch))
            code = 503 if unavailable else 500
            if report and rail is not None and not refresh:
                return self._reply(code, _report_error_page(report[1], reason, rail), "text/html")
            return self._reply(code, reason)
        self._reply(code, html or "Not found.", "text/html")

    def do_POST(self) -> None:  # noqa: N802
        if _REPORT_ROUTE.fullmatch(unquote(urlsplit(self.path).path)):
            return self._respond(refresh=True)
        is_file = self.path == "/api/observations/file"
        is_block = self.path == "/api/observations/block"
        if not (is_file or is_block) and self.path != "/api/observations":
            return self._reply(404)
        try:
            scheme, _, token = self.headers.get("Authorization", "").partition(" ")
            if scheme.lower() != "bearer":
                raise EtudeError("missing_server_grant", 401)
            grant = ServerGrant.verify(token, self.server.secret, self.server.audience)
            sizes = self.headers.get_all("Content-Length")
            if (
                not sizes
                or len(sizes) != 1
                or not sizes[0].isascii()
                or not sizes[0].isdecimal()
                or "Transfer-Encoding" in self.headers
            ):
                raise EtudeError("content_length_required", 411)
            size = int(sizes[0])
            limit = (
                MAX_FILE_BYTES
                if is_file
                else MAX_BLOCK_REQUEST_BYTES
                if is_block
                else MAX_OBSERVATION_BYTES
            )
            if size > limit:
                raise EtudeError("server_file_too_large", 413)
            if not is_file:
                if self.headers.get_content_type() != "application/json":
                    raise EtudeError("expected_json", 415)
                data = self.rfile.read(size)
                if len(data) != size:
                    raise EtudeError("incomplete_observation", 422)
                if is_block:
                    self.server.store.accept_block(
                        grant, BlockObservation.model_validate_json(data)
                    )
                else:
                    self.server.store.accept_observation(
                        grant, AttemptObservation.model_validate_json(data)
                    )
                return self._reply(200)
            if self.headers.get_content_type() != "application/octet-stream":
                raise EtudeError("expected_binary_file", 415)
            key = self.headers.get("X-Etude-Key", "")
            digest = self.headers.get("X-Etude-Sha256", "")
            modified = datetime.fromisoformat(self.headers.get("X-Etude-Modified-At", ""))
            evidence_member(key)
            if modified.utcoffset() is None:
                raise EtudeError("invalid_server_file", 422)
            body = self.rfile.read(size)
            if len(body) != size or sha256(body).hexdigest() != digest:
                raise EtudeError("server_file_digest_mismatch", 422)
            self.server.store.accept_file(grant, key, digest, modified, body)
        except EtudeError as error:
            return self._reply(error.status, error.code)
        except (ValueError, LauncherError):
            return self._reply(422, "invalid_server_file" if is_file else "invalid_observation")
        except _DISCONNECTED:
            raise
        except Exception as error:
            print(explain(error), file=sys.stderr, flush=True)
            return self._reply(503, "Etude Server unavailable.")
        self._reply(200)
