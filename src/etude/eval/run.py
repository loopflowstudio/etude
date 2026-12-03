"""A live evaluation run: match validation, staging, rollups and outcome publication.

EvalRun owns result storage and its local DuckDB connection
until finish. Result is the playing code's returned data; EvalResult counts
what play completed. Tournament scheduling lives in eval.tournament.
"""

from __future__ import annotations

import os
import secrets
import signal
import socket
import subprocess
import sys
import threading
import time
from collections import deque
from collections.abc import Iterable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass, field
from hashlib import sha256
from pathlib import Path
from types import FrameType
from typing import TYPE_CHECKING, Literal, NoReturn

from etude.call import Function, _locate_function
from etude.errors import EtudeError, RetryRequested, explain, sanitize
from etude.eval.block import (
    Block,
    Staging,
    partial_totals,
    quote,
    run_blocks,
    seal_abandoned,
    stage,
)
from etude.eval.pool import Terminated, play_pool
from etude.eval.records import (
    ADDED,
    COLUMN_TYPES,
    NO_ROWS,
    ColumnType,
    Environment,
    Match,
    MatchRecord,
    Rollup,
    Scenarios,
    as_config,
    outcomes,
)
from etude.eval.result import EvalResult as EvalResult
from etude.eval.result import Result as Result
from etude.eval.result import Row
from etude.eval.result import Tables as Tables
from etude.eval.worker import Fault, Outcome, Play, PlayBatch, _match_type
from etude.records import TABLE_IDENTIFIER, RunCounters, RunWriter, Tally
from etude.run import Declared, Run, StorageDestination, report_progress
from etude.stopping import Stopped
from etude.storage import DirectoryStorage, Storage, run_prefix

if TYPE_CHECKING:
    import duckdb


# Etude's own tables, which `etude.eval.query.statsdb` keeps beside the author's.
ETUDE_TABLES = (
    "runs",
    "players",
    "matches",
    "seats",
    "groups",
    "tournaments",
    "schedule",
    "training_checkpoints",
    "blobs",
)
# The seat's name before etude-sdk 0.2.7. Refused in rows, so a stored table with
# a `player` column is an older one (`etude.eval.query` reads it as such).
OLD_SEAT = "player"
_DELIVERY_FAILED = "evaluation delivery failed; results remain in the local run"


class EvalRun(Run):
    """One process's matches of an eval run: staged, sealed into blocks and delivered."""

    def __init__(
        self,
        root: Path,
        name: str,
        targets: Sequence[StorageDestination],
        rollups: tuple[Rollup, ...],
        *,
        experiment: str,
        environment: Environment,
        matches: Sequence[Match],
        assigned: bool,
        progress: _Report | None = None,
    ) -> None:
        # Imported here: DuckDB is the optional `eval` extra.
        import duckdb  # noqa: PLC0415

        super().__init__(experiment=experiment, name=name, root=root, targets=targets)
        self._delivery = progress.run if progress else self
        self.environment = environment
        self.matches = tuple(matches)
        self.rollups = rollups
        self.id = secrets.token_hex(6)
        self.writer = _writer(self.address, self.id, assigned=assigned)
        self._failed: set[str] = set()
        self.db: duckdb.DuckDBPyConnection = duckdb.connect()
        try:
            seal_abandoned(root, self.db)
            stored = self._stored()
        except BaseException:
            self.db.close()
            raise
        self.staging = Staging(root, self.id, rollups)
        self.done = {key for key, record in stored.items() if record.state == "done"}
        self.columns: dict[str, dict[str, ColumnType]] = {}
        for record in stored.values():
            for table, columns in record.columns.items():
                self.columns.setdefault(table, {}).update(columns)

        self._report = progress or _Report(
            total=len(self.matches),
            done=sum(match.key in self.done for match in self.matches),
            writer=self.writer,
            run=self,
            outputs=os.environ.get("ETUDE_OUTPUT_DIR") if assigned else None,
        )
        self._report.write()

    def play(self, play: Play, *, workers: int | None = None) -> EvalResult:
        """Play selected matches, skipping durable results on resume."""
        return self._play(play, workers=workers, batch=False)

    def play_batch(self, play_batch: PlayBatch, *, workers: int | None = None) -> EvalResult:
        """Play homogeneous batches and store each outcome as it is emitted."""
        return self._play(play_batch, workers=workers, batch=True)

    def _play(self, play: Play | PlayBatch, *, workers: int | None, batch: bool) -> EvalResult:
        if workers is not None and workers < 1:
            raise EtudeError("eval_workers_must_be_positive", 422)
        _match_type(play, batch=batch)
        function = _locate_function(play, None, direct=True)
        tournament = Playing(run=self, play=function, tournament=self.name, batch=batch)
        (result,) = play_together((tournament,), workers=workers)
        if isinstance(result, (EtudeError, RetryRequested)):
            raise result
        return result

    def _stored(self) -> dict[str, MatchRecord]:
        """Each match's standing record (`outcomes`) of the blocks here and at every destination.

        One listing per place and one read of each block not already read here.
        """
        places: list[tuple[Storage, str]] = [(DirectoryStorage(self.files.root), "")]
        path = (
            self.address if self._delivery is self else f"{self._delivery.address}/{self.address}"
        )
        places += [(target.storage, run_prefix(path)) for target in self._delivery._destinations]
        found: list[MatchRecord] = []
        known: dict[str, Block] = {}
        for storage, prefix in places:
            names = (key[len(prefix) :] for key in storage.keys(prefix))
            for block in run_blocks(storage, prefix, self.name, names, known):
                if block.tables and block.rollups != self.rollups:
                    raise EtudeError("eval_run_rollups_conflict", 409) from ValueError(
                        f"block {block.name} keeps rollups"
                        f" {[rollup.name for rollup in block.rollups]}"
                    )
                found += block.matches
        return outcomes(found)

    def _pending_matches(self, matches: Iterable[Match] | None = None) -> Iterator[Match]:
        """Skip stored successes and failures already recorded during this attempt."""
        for match in self.matches if matches is None else matches:
            key = match.key
            if key not in self.done and key not in self._failed:
                yield match

    def fail_pending(self, error: RetryRequested, matches: Iterable[Match] | None = None) -> bool:
        """Record retryable failures for unrecorded matches in the given set or the whole run."""
        affected = False
        for match in self._pending_matches(matches):
            self._stage_failure(match, str(error), retry=True)
            affected = True
        return affected

    @property
    def failed(self) -> int:
        return len(self._failed)

    def _stage_failure(self, match: Match, detail: str, *, retry: bool = False) -> None:
        self.staging.stage(
            MatchRecord(
                match=match,
                state="failed",
                error=sanitize(detail)[:2000],
                retry=retry,
                wall_ms=_now_ms(),
            )
        )
        self._failed.add(match.key)

    def fail(self, scheduled: Match, error: BaseException) -> NoReturn:
        detail = (
            explain(error)
            if isinstance(error, subprocess.SubprocessError)
            else sanitize(f"{type(error).__name__}: {error}")
        )
        retry = isinstance(error, RetryRequested)
        self._stage_failure(scheduled, detail, retry=retry)
        if retry:
            raise RetryRequested(detail) from error
        raise EtudeError("match_failed", 500, detail=detail) from error

    def store(
        self, scheduled: Match, outcome: Tables | Result, *, seconds: float | None = None
    ) -> None:
        """Check every table, then stage them, the blobs and the match's record; nothing on refusal."""
        result = outcome if isinstance(outcome, Result) else Result(tables=outcome)
        try:
            execution = as_config(result.execution)
            scenarios = self.environment.scenarios
            checked = {
                table: _checked(
                    scheduled,
                    table,
                    _scenario_rows(scenarios, rows)
                    if scenarios is not None and scenarios.table == table
                    else rows,
                    self.rollups,
                )
                for table, rows in result.tables.items()
            }
            types = {
                table: _types(table, rows, self.columns.get(table, {}))
                for table, rows in checked.items()
                if rows
            }
            if not types:
                raise EtudeError(NO_ROWS, 422)
            if not all(isinstance(blob, bytes) for blob in result.blobs):
                raise EtudeError("blob_must_be_bytes", 422)
        except EtudeError as refused:
            self.fail(scheduled, refused)
        staged = {table: [self.staging.table(table, scheduled.key)] for table in types}
        for table, columns in types.items():
            self._write(staged[table][0], columns, checked[table], scheduled.key)
        # A match's partial totals are taken now, so a rollup that cannot sum it refuses it.
        try:
            for rollup in self.rollups:
                target = self.staging.partial(rollup.name, scheduled.key)
                partial_totals(self.db, rollup, staged, [scheduled], target)
        except EtudeError as refused:
            self.fail(scheduled, refused)
        for table, columns in types.items():
            self.columns.setdefault(table, {}).update(columns)
        digests = tuple(dict.fromkeys(sha256(blob).hexdigest() for blob in result.blobs))
        record = MatchRecord(
            match=scheduled,
            state="done",
            columns=types,
            wall_ms=_now_ms(),
            blobs=digests,
            execution=execution,
            seconds=seconds,
        )
        self.staging.stage(record, result.blobs)
        self.done.add(scheduled.key)

    def _write(
        self, target: Path, columns: dict[str, ColumnType], rows: Sequence[Row], match: str
    ) -> None:
        """Write one match's rows of a table to `target` as Parquet; readers never see half a file."""
        stage(
            self.db,
            "_match_rows",
            {**columns, "run": "VARCHAR", "match": "VARCHAR"},
            [[row.get(name) for name in columns] + [self.name, match] for row in rows],
        )
        partial = target.with_name(target.name + ".partial")
        self.db.execute(f"copy _match_rows to {quote(partial)} (format parquet)")
        self.db.execute("drop table _match_rows")
        partial.replace(target)

    def _seal(self) -> None:
        """Seal what is staged into a local block."""
        with self.files.lock:
            self.staging.seal(self.db)

    def finish(self, state: Literal["finished", "failed", "stopped"]) -> None:
        self._seal()
        self.staging.close()
        self.db.close()
        # A launched group delivers its members together when the group closes.
        _finish_run(self, state, self.id, deliver=self._delivery is self)


def _finish_run(
    run: Run, state: Literal["finished", "failed", "stopped"], writer: str, *, deliver: bool = True
) -> None:
    run._write_outcome(state, counters=RunCounters(), writer=writer)
    if not deliver or run.ship():
        return
    print(
        f"etude: not delivered: {run.problems}. Files are in {run.files.root}; "
        "deliver them with `etude sync`.",
        file=sys.stderr,
    )
    if state == "stopped":
        return
    if state == "finished":
        run._write_outcome("failed", counters=RunCounters(), writer=writer)
    raise RetryRequested(_DELIVERY_FAILED)


def _now_ms() -> int:
    return time.time_ns() // 1_000_000


def _checked(
    scheduled: Match, table: str, rows: Sequence[Row], rollups: Sequence[Rollup]
) -> list[Row]:
    """The rows, refused unless each names exactly one seat or group of this match."""
    if (
        not TABLE_IDENTIFIER.match(table)
        or table in ETUDE_TABLES
        or table in (rollup.name for rollup in rollups)
    ):
        raise EtudeError("table_name_refused", 422) from ValueError(table)
    for row in rows:
        seat, group = row.get("seat"), row.get("group")
        where = ValueError(f"table {table!r}: {dict(row)!r}")
        if (seat is None) == (group is None):
            raise EtudeError("row_needs_seat_or_group", 422) from where
        if seat is not None and (type(seat) is not int or not 0 <= seat < len(scheduled.players)):
            raise EtudeError("row_seat_not_seated", 422) from where
        if group is not None and group not in scheduled.groups:
            raise EtudeError("row_group_not_in_match", 422) from where
        for column in row:
            if column in ADDED or column == OLD_SEAT or not TABLE_IDENTIFIER.match(column):
                raise EtudeError("column_name_refused", 422) from where
    return list(rows)


def _scenario_rows(scenarios: Scenarios, rows: Sequence[Row]) -> list[Row]:
    """Give each reported item its seat and declared category."""
    categories = {item.name: item.category for item in scenarios.items}
    seen: set[str] = set()
    categorized: list[Row] = []
    for row in rows:
        item = row.get("item")
        seat = row.get("seat", 0)
        if type(seat) is not int or seat != 0:
            raise EtudeError("scenario_row_needs_first_seat", 422, detail=scenarios.table)
        if not isinstance(item, str):
            raise EtudeError("scenario_row_needs_item", 422, detail=scenarios.table)
        if item not in categories:
            raise EtudeError("unknown_scenario_item", 422, detail=f"{scenarios.table}: {item!r}")
        if item in seen:
            raise EtudeError("duplicate_scenario_row", 422, detail=f"{scenarios.table}: {item!r}")
        category = categories[item]
        if row.get("category", category) != category:
            raise EtudeError(
                "scenario_category_mismatch", 422, detail=f"{item!r}: expected {category!r}"
            )
        seen.add(item)
        categorized.append({**row, "seat": seat, "category": category})
    return categorized


def _types(
    table: str, rows: Sequence[Row], known: Mapping[str, ColumnType]
) -> dict[str, ColumnType]:
    """Each column's type in this write. Whole numbers may join a column of fractions."""
    found: dict[str, ColumnType] = {"seat": "BIGINT", "group": "VARCHAR"}
    for row in rows:
        for column, value in row.items():
            if value is None:
                continue
            kind = COLUMN_TYPES.get(type(value))
            if kind is None:
                raise EtudeError("column_value_refused", 422) from TypeError(
                    f"table {table!r}, column {column!r}: {type(value).__name__}"
                )
            found[column] = _widened(found.get(column, kind), kind, table, column)
    for column, kind in list(found.items()):
        if column in known:
            found[column] = _widened(known[column], kind, table, column, onto=True)
    # A column given only as nulls here keeps the type an earlier write gave it.
    nulls = {column for row in rows for column in row} - found.keys()
    found.update({column: known[column] for column in nulls if column in known})
    return found


def _widened(
    first: ColumnType, then: ColumnType, table: str, column: str, *, onto: bool = False
) -> ColumnType:
    if first == then:
        return first
    if {first, then} == {"BIGINT", "DOUBLE"} and not (onto and first == "BIGINT"):
        return "DOUBLE"
    raise EtudeError("column_type_conflict", 422) from TypeError(
        f"table {table!r}, column {column!r}: {first} then {then}"
    )


# A running eval run says how far it has got at most this often: each report
# rewrites the allocation's progress file.
_REPORT_SECONDS = 15.0
# Matches a recent pace is taken over.
_PACE_MATCHES = 50


def _writer(address: str, writer: str, *, assigned: bool) -> RunWriter:
    return RunWriter(
        writer=writer,
        run=address,
        started_ms=_now_ms(),
        host=socket.gethostname(),
        attempt=os.environ.get("ETUDE_ATTEMPT") if assigned else None,
        commit=os.environ.get("ETUDE_COMMIT") if assigned else None,
    )


@contextmanager
def _group_progress(
    declaration: Declared, targets: Sequence[StorageDestination], *, total: int
) -> Iterator[_Report]:
    run = Run(
        experiment=declaration.record.experiment,
        name=declaration.name,
        root=declaration.root,
        targets=targets,
    )
    writer = _writer(run.address, secrets.token_hex(6), assigned=True)
    DirectoryStorage(declaration.root).put(
        f"metrics/{writer.writer}.json", writer.model_dump_json().encode()
    )
    progress = _Report(
        total=total, done=0, writer=writer, run=run, outputs=os.environ.get("ETUDE_OUTPUT_DIR")
    )
    state: Literal["finished", "failed", "stopped"] = "failed"
    try:
        progress.write()
        yield progress
        state = "finished"
    except (Stopped, Terminated):
        state = "stopped"
        raise
    finally:
        _finish_run(run, state, writer.writer)


class _Report:
    """Under `etude launch`, how far the eval run has got, for the launcher's status.

    `etude-result.json` in `ETUDE_OUTPUT_DIR` holds a tally, the shape of
    `etude.records.Tally`; evaluation does not import the launcher.
    It is progress only: results are the run's blocks.
    """

    def __init__(
        self, *, total: int, done: int, writer: RunWriter, run: Run, outputs: str | None
    ) -> None:
        self.run = run
        self.writer = writer
        self.total, self.done = total, done
        self.failed = 0
        self.outputs = outputs
        self.recent: deque[float] = deque(maxlen=_PACE_MATCHES)
        self.written = time.monotonic()

    def played(self) -> None:
        """Count one stored match, and report when the last report is old enough."""
        self.done += 1
        now = time.monotonic()
        self.recent.append(now)
        if now - self.written >= _REPORT_SECONDS:
            self.write()

    def write(self) -> None:
        if self.outputs is None:
            return
        elapsed = self.recent[-1] - self.recent[0] if self.recent else 0.0
        tally = Tally(
            unit="matches",
            done=self.done,
            total=self.total,
            failed=self.failed,
            per_hour=(len(self.recent) - 1) / elapsed * 3600 if elapsed > 0 else None,
        )
        report_progress(outputs=self.outputs, writer=self.writer, clocks={}, tally=tally)
        self.written = time.monotonic()


@contextmanager
def _terminable() -> Iterator[None]:
    """Turn SIGTERM into `Terminated` while matches are played, on the main thread only."""
    if threading.current_thread() is not threading.main_thread():
        yield
        return

    def terminated(signum: int, frame: FrameType | None) -> NoReturn:
        raise Terminated("evaluation received SIGTERM")

    before = signal.signal(signal.SIGTERM, terminated)
    try:
        yield
    finally:
        signal.signal(signal.SIGTERM, before)


@dataclass
class Playing:
    """Accept and record one tournament's results and remember its first failure."""

    run: EvalRun
    play: Function
    tournament: str
    batch: bool
    skipped: int = field(init=False)
    played: int = 0
    failure: EtudeError | RetryRequested | None = None
    aborted: bool = False

    def __post_init__(self) -> None:
        self.skipped = sum(match.key in self.run.done for match in self.run.matches)

    def remember_failure(
        self, error: EtudeError | RetryRequested, *, terminal: bool = False
    ) -> None:
        if (
            self.failure is None
            or isinstance(error, Terminated)
            or (
                not isinstance(self.failure, RetryRequested)
                and (terminal or isinstance(error, RetryRequested))
            )
        ):
            self.failure = error

    def retry_matches(self, matches: Iterable[Match], error: RetryRequested) -> bool:
        if not self.aborted and self.run.fail_pending(error, matches):
            self.remember_failure(error)
            return True
        return False

    def fail_matches(self, matches: Sequence[Match], fault: Fault, *, code: str) -> bool:
        if self.aborted:
            return False
        if fault.retry:
            return self.retry_matches(matches, RetryRequested(fault.detail))
        affected = False
        for match in self.run._pending_matches(matches):
            self.run._stage_failure(match, fault.detail)
            affected = True
        if affected:
            self.aborted = fault.refused
            self.remember_failure(
                EtudeError(code, 500, detail=fault.detail, fix=fault.fix), terminal=fault.refused
            )
        return affected

    def deliver(self) -> None:
        if not self.run._delivery.ship():
            error = RetryRequested(_DELIVERY_FAILED)
            self.remember_failure(error)
            raise error

    def accept(self, match: Match, outcome: Outcome, started: float) -> None:
        if isinstance(outcome.result, Fault):
            self.fail_matches((match,), outcome.result, code="match_failed")
            return
        try:
            self.run.store(match, outcome.result, seconds=outcome.seconds)
        except EtudeError as error:
            if error.code != "match_failed":
                raise
            self.remember_failure(error, terminal=True)
            self.aborted = True
            return
        self.run._report.played()
        self.played += 1
        print(
            f"etude: {self.run.name}: {self.played}/{len(self.run.matches) - self.skipped} matches played, "
            f"{time.monotonic() - started:.0f}s elapsed",
            file=sys.stderr,
            flush=True,
        )


def play_together(
    plays: Sequence[Playing], *, workers: int | None = None, checkout: str | None = None
) -> tuple[EvalResult | EtudeError | RetryRequested, ...]:
    """Run compatible tournaments together and return results in declaration order."""
    try:
        with _terminable():
            play_pool(plays, workers=workers, checkout=checkout)
    except RetryRequested as error:
        for each in plays:
            if each.retry_matches(each.run.matches, error):
                each.run._seal()
        # A pool-wide retry can arrive without a tournament or unfinished matches.
        if (
            not isinstance(error, Terminated)
            and plays
            and not any(isinstance(each.failure, RetryRequested) for each in plays)
        ):
            plays[0].remember_failure(error)
    finally:
        for each in plays:
            each.run._report.failed += each.run.failed
        for report in dict.fromkeys(each.run._report for each in plays):
            report.write()
    return tuple(
        each.failure
        if each.failure is not None
        else EvalResult(
            experiment=each.run.experiment,
            name=each.run.name,
            environment=each.run.environment,
            played=each.played,
            skipped=each.skipped,
        )
        for each in plays
    )
