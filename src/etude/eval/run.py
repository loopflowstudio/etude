"""A live evaluation run: match validation, staging, rollups and outcome publication.

EvalRun owns match execution, game processes and its local DuckDB connection
until finish. Result is the playing code's returned data; EvalResult counts
what play completed. Tournament scheduling lives in eval.tournament.
"""

from __future__ import annotations

import inspect
import math
import multiprocessing
import os
import secrets
import signal
import socket
import subprocess
import sys
import threading
import time
from collections import Counter, deque
from collections.abc import Iterator, Mapping, Sequence
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass, field
from hashlib import sha256
from multiprocessing.connection import Connection, wait
from pathlib import Path
from types import FrameType
from typing import TYPE_CHECKING, Literal, NoReturn

from etude.call import Function
from etude.errors import EtudeError, RetryRequested, explain, sanitize
from etude.eval.agents import AgentProcess, ForwardError, running_agents
from etude.eval.block import (
    Block,
    Staging,
    partial_totals,
    quote,
    run_blocks,
    seal_abandoned,
    stage,
)
from etude.eval.game import (
    Done,
    GameProcessSpec,
    GameReport,
    Grant,
    InferenceFailure,
    Outcome,
    Play,
    PlayMany,
    Take,
    _match_type,
    run_game_process,
)
from etude.eval.loader import AgentLoader
from etude.eval.records import (
    ADDED,
    COLUMN_TYPES,
    IDENTIFIER,
    NO_ROWS,
    ColumnType,
    Environment,
    Match,
    MatchRecord,
    Rollup,
    as_config,
    outcomes,
    player_checkpoints,
)
from etude.eval.resources import ExecutionPlan, Resources, plan_execution, resources, seconds_left
from etude.eval.result import EvalResult as EvalResult
from etude.eval.result import Result as Result
from etude.eval.result import Row
from etude.eval.result import Tables as Tables
from etude.records import RunCounters, RunWriter, Tally
from etude.run import Declared, Run, StorageDestination, report_progress
from etude.stopping import Stopped
from etude.storage import DirectoryStorage, Storage, run_prefix

if TYPE_CHECKING:
    import duckdb

    from etude.jobs import Agents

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
        self.writer = _writer(self.address, self.id)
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
        )
        self._report.write()

    def play(
        self,
        play: Play,
        *,
        agents: Agents | None = None,
    ) -> EvalResult:
        """Play selected matches with constructed seats, skipping durable results on resume."""
        return self._play(play, agents, streaming=False)

    def play_many(self, play_many: PlayMany, *, agents: Agents | None = None) -> EvalResult:
        """Play selected matches with a streaming generator that owns its slots."""
        return self._play(play_many, agents, streaming=True)

    def _play(self, play: Play | PlayMany, agents: Agents | None, *, streaming: bool) -> EvalResult:
        _match_type(play, streaming=streaming)
        authored = inspect.unwrap(play)
        function = Function(module=authored.__module__, name=authored.__qualname__)
        definition = agents.plain(None) if agents is not None else AgentLoader()
        artifacts = self.files.root / "artifacts" / "agents"
        tournament = Playing(
            run=self,
            play=function,
            tournament=self.name,
            agent_loader=definition,
            streaming=streaming,
        )
        (result,) = play_together((tournament,), artifacts=artifacts)
        if isinstance(result, (EtudeError, RetryRequested)):
            raise result
        return result

    def _store_played(self, match: Match, result: Tables | Result, seconds: float) -> None:
        self.store(match, result, seconds=seconds)
        self.done.add(match.key)
        self._report.played()
        self._seal()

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

    def fail_pending(self, error: RetryRequested) -> None:
        """Mark unfinished matches failed with retry=True before the run fails."""
        for match in self.matches:
            if match.key not in self.done and match.key not in self._failed:
                self._stage_failure(match, str(error), retry=True)
        self._seal()

    @property
    def failed(self) -> int:
        return len(self._failed)

    def _stage_failure(self, match: Match, detail: str, *, retry: bool = False) -> None:
        self._failed.add(match.key)
        self.staging.stage(
            MatchRecord(
                match=match,
                state="failed",
                error=sanitize(detail)[:2000],
                retry=retry,
                wall_ms=_now_ms(),
            )
        )

    def fail(self, scheduled: Match, error: BaseException) -> NoReturn:
        raise self._record_failure((scheduled,), error)

    def _record_failure(
        self, scheduled: Sequence[Match], error: BaseException
    ) -> EtudeError | RetryRequested:
        if isinstance(error, ForwardError):
            detail = str(error)
        elif isinstance(error, subprocess.SubprocessError):
            detail = explain(error)
        else:
            detail = f"{type(error).__name__}: {error}"
        retry = isinstance(error, RetryRequested)
        for match in scheduled:
            self._stage_failure(match, detail, retry=retry)
        if scheduled:
            self._seal()
        failure: EtudeError | RetryRequested = (
            RetryRequested(sanitize(detail))
            if retry
            else EtudeError("match_failed", 500, detail=sanitize(detail))
        )
        # The scheduler may hold this failure until in-flight outcomes are retained.
        failure.__cause__ = error
        return failure

    def store(
        self, scheduled: Match, outcome: Tables | Result, *, seconds: float | None = None
    ) -> None:
        """Check every table, then stage them, the blobs and the match's record; nothing on refusal."""
        result = outcome if isinstance(outcome, Result) else Result(tables=outcome)
        try:
            execution = as_config(result.execution)
            checked = {
                table: _checked(scheduled, table, rows, self.rollups)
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
        if self.staging.due():
            self._seal()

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
        """Seal what is staged into a block and offer it to every destination."""
        with self.files.lock:
            self.staging.seal(self.db)
        if not self._delivery.ship():
            raise RetryRequested("evaluation delivery failed; results remain in the local run")

    def finish(self, state: Literal["finished", "failed", "stopped"]) -> None:
        with self.files.lock:
            self.staging.seal(self.db)
        self.staging.close()
        self._write_outcome(state, counters=RunCounters(), writer=self.id)
        self.db.close()
        if not self._delivery.ship():
            self._write_outcome("failed", counters=RunCounters(), writer=self.id)
            print(
                f"etude: not delivered: {self._delivery.problems}. Files are in {self._delivery.files.root}; "
                "deliver them with `etude sync`.",
                file=sys.stderr,
            )
            raise RetryRequested("evaluation delivery failed; results remain in the local run")


def _now_ms() -> int:
    return time.time_ns() // 1_000_000


def _checked(
    scheduled: Match, table: str, rows: Sequence[Row], rollups: Sequence[Rollup]
) -> list[Row]:
    """The rows, refused unless each names exactly one seat or group of this match."""
    if (
        not IDENTIFIER.match(table)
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
            if column in ADDED or column == OLD_SEAT or not IDENTIFIER.match(column):
                raise EtudeError("column_name_refused", 422) from where
    return list(rows)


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


def _writer(address: str, writer: str) -> RunWriter:
    return RunWriter(
        writer=writer,
        run=address,
        started_ms=_now_ms(),
        host=socket.gethostname(),
        attempt=os.environ.get("ETUDE_ATTEMPT"),
        commit=os.environ.get("ETUDE_COMMIT"),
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
    writer = _writer(run.address, secrets.token_hex(6))
    DirectoryStorage(declaration.root).put(
        f"metrics/{writer.writer}.json", writer.model_dump_json().encode()
    )
    progress = _Report(total=total, done=0, writer=writer, run=run)
    state: Literal["finished", "failed", "stopped"] = "failed"
    try:
        progress.write()
        yield progress
        state = "finished"
    except (Stopped, Terminated):
        state = "stopped"
        raise
    finally:
        run._write_outcome(state, counters=RunCounters(), writer=writer.writer)
        if not run.ship():
            run._write_outcome("failed", counters=RunCounters(), writer=writer.writer)
            raise RetryRequested("evaluation delivery failed; results remain in the local run")


class _Report:
    """Under `etude launch`, how far the eval run has got, for the launcher's status.

    `etude-result.json` in `ETUDE_OUTPUT_DIR` holds a tally, the shape of
    `etude.records.Tally`; evaluation does not import the launcher.
    It is progress only: results are the run's blocks.
    """

    def __init__(self, *, total: int, done: int, writer: RunWriter, run: Run) -> None:
        self.run = run
        self.writer = writer
        self.total, self.done = total, done
        self.failed = 0
        self.outputs = os.environ.get("ETUDE_OUTPUT_DIR")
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
        report_progress(writer=self.writer, clocks={}, tally=tally)
        self.written = time.monotonic()


class Terminated(RetryRequested):
    """SIGTERM reached an eval run: what is staged is sealed before it ends."""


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
    """A live tournament, its remaining grants and its retained outcomes."""

    run: EvalRun
    play: Function
    tournament: str
    agent_loader: AgentLoader
    streaming: bool = False
    pending: deque[Match] = field(init=False)
    skipped: int = field(init=False)
    uses_checkpoints: bool = field(init=False)
    played: int = 0
    failure: EtudeError | RetryRequested | None = None

    def __post_init__(self) -> None:
        self.pending = deque(m for m in self.run.matches if m.key not in self.run.done)
        self.skipped = len(self.run.matches) - len(self.pending)
        self.uses_checkpoints = self.agent_loader.load is not None and any(
            player_checkpoints(player) for match in self.pending for player in match.players
        )

    def available_share(
        self,
        *,
        processes: int,
        unfed: int,
        held: int,
        total_held: int,
    ) -> int:
        """Size a grant from unfinished work, leaving pending matches for empty peers."""
        pending = len(self.pending)
        share = math.ceil((pending + total_held) / processes)
        if not held:
            share = min(share, math.ceil(pending / unfed))
        if self.uses_checkpoints:
            share = min(share, self.agent_loader.max_batch)
        elif not self.streaming:
            share = min(share, 1)
        return min(pending, max(0, share - held))

    def grant(
        self,
        count: int,
        *,
        processes: int = 1,
        unfed: int = 1,
        held: int = 0,
        total_held: int = 0,
    ) -> tuple[Match, ...]:
        count = min(
            count,
            self.available_share(
                processes=processes,
                unfed=unfed,
                held=held,
                total_held=total_held,
            ),
        )
        granted: list[Match] = []
        while self.pending and len(granted) < count:
            match = self.pending.popleft()
            if match.key not in self.run._failed and match.key not in self.run.done:
                granted.append(match)
        return tuple(granted)

    def _remember_failure(
        self, error: EtudeError | RetryRequested, *, terminal: bool = False
    ) -> None:
        if self.failure is None or (
            not isinstance(self.failure, RetryRequested)
            and (terminal or isinstance(error, RetryRequested))
        ):
            self.failure = error

    def fail_checkpoint(self, error: ForwardError) -> None:
        affected = [
            match
            for match in self.run.matches
            if match.key not in self.run.done
            and match.key not in self.run._failed
            and any(
                c.key == error.checkpoint
                for player in match.players
                for c in player_checkpoints(player)
            )
        ]
        if affected:
            self._remember_failure(self.run._record_failure(affected, error))
            self.pending = deque(
                match for match in self.pending if match.key not in self.run._failed
            )

    def fail_matches(
        self, matches: Sequence[Match], error: BaseException, *, terminal: bool = False
    ) -> bool:
        """Fail unfinished matches and return whether any failure was recorded."""
        affected = [
            match
            for match in matches
            if match.key not in self.run._failed and match.key not in self.run.done
        ]
        if affected:
            self._remember_failure(self.run._record_failure(affected, error), terminal=terminal)
        if terminal:
            self.pending.clear()
        return bool(affected)

    def accept(self, match: Match, outcome: Outcome, started: float) -> None:
        if isinstance(outcome.result, BaseException):
            self.fail_matches((match,), outcome.result, terminal=outcome.refused)
            return
        if match.key in self.run._failed:
            return
        try:
            self.run._store_played(match, outcome.result, outcome.seconds)
        except EtudeError as error:
            if error.code != "match_failed":
                raise
            self._remember_failure(error, terminal=True)
            self.pending.clear()
            return
        self.played += 1
        print(
            f"etude: {self.run.name}: {self.played}/{len(self.run.matches) - self.skipped} matches played, "
            f"{time.monotonic() - started:.0f}s elapsed",
            file=sys.stderr,
            flush=True,
        )


def play_together(
    plays: Sequence[Playing],
    *,
    artifacts: Path,
    checkout: str | None = None,
) -> tuple[EvalResult | EtudeError | RetryRequested, ...]:
    """Play tournaments sharing one progress report and retain unfinished work on interruption."""
    if not plays:
        return ()
    report = plays[0].run._report
    try:
        with _terminable(), resources(artifacts) as owned:
            pending = [each for each in plays if each.pending]
            if pending:
                _play_pending(pending, owned, checkout)
    except RetryRequested as error:
        delivery_failure = None
        for each in plays:
            try:
                each.run.fail_pending(error)
            except RetryRequested as undelivered:
                # The block is already sealed locally. Keep recording the other runs.
                delivery_failure = undelivered
        if delivery_failure is not None:
            raise delivery_failure from error
        raise
    finally:
        report.failed = sum(each.run.failed for each in plays)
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


def _play_pending(plays: Sequence[Playing], resources: Resources, checkout: str | None) -> None:
    definition = plays[0].agent_loader
    if any(each.agent_loader != definition for each in plays):
        raise EtudeError("incompatible_eval_agents", 422)
    matches = sum(len(each.pending) for each in plays)
    plan = plan_execution(
        matches, definition, checkpoints=any(each.uses_checkpoints for each in plays)
    )
    with ExitStack() as stack:
        process = None
        if plan.shared:
            try:
                process = stack.enter_context(running_agents(definition, checkout, resources, plan))
            except EtudeError as error:
                for each in plays:
                    if each.uses_checkpoints:
                        each._remember_failure(error, terminal=True)
                plays = [each for each in plays if not each.uses_checkpoints]
                if not plays:
                    return
                plan = plan_execution(
                    sum(len(each.pending) for each in plays), definition, checkpoints=False
                )
        _play_matches(
            plays,
            resources=resources,
            plan=plan,
            checkout=checkout,
            agent_process=process,
        )
        if process is not None:
            process.check()


@dataclass(frozen=True)
class _GameSlot:
    playing: Playing
    target_matches: int


def _reserve_games(
    plays: Sequence[Playing],
    plan: ExecutionPlan,
    live: Sequence[_GameProcess],
    *,
    checkpoint_slots: int | None = None,
) -> list[_GameSlot]:
    """Assign free process slots in tournament order before any matches are granted."""
    capacity = plan.processes - len(live)
    counts: Counter[int] = Counter()
    unfed: Counter[int] = Counter()
    held: Counter[int] = Counter()
    for child in live:
        if child.sharing:
            key = id(child.playing)
            counts[key] += 1
            unfed[key] += not child.held
            held[key] += len(child.held)
    reserved: list[Playing] = []
    while len(reserved) < capacity:
        before = len(reserved)
        for each in plays:
            key = id(each)
            if counts[key] >= len(each.pending):
                continue
            if each.uses_checkpoints and checkpoint_slots is not None:
                if checkpoint_slots == 0:
                    continue
                checkpoint_slots -= 1
            reserved.append(each)
            counts[key] += 1
            unfed[key] += 1
            if len(reserved) == capacity:
                break
        if len(reserved) == before:
            break
    return [
        _GameSlot(
            each,
            each.available_share(
                processes=counts[id(each)],
                unfed=unfed[id(each)],
                held=0,
                total_held=held[id(each)],
            ),
        )
        for each in reserved
    ]


@dataclass
class _GameProcess:
    playing: Playing
    process: multiprocessing.context.SpawnProcess
    pipe: Connection
    held: dict[str, Match] = field(default_factory=dict)
    done: bool = False
    exhausted: bool = False
    received_matches: bool = False

    @property
    def sharing(self) -> bool:
        return not self.done and (not self.exhausted or bool(self.held))

    def finish(self, message: Done, *, stopping: bool, failed_checkpoints: set[str]) -> None:
        self.done = True
        self.pipe.close()
        each = self.playing
        error = message.error
        if error is None:
            if self.held:
                error = RuntimeError("play_many returned without yielding its held matches")
            elif each.streaming and not stopping and each.pending and not self.exhausted:
                error = RuntimeError("play_many returned before taking all pending matches")
            else:
                return
        checkpoint_failed = (
            isinstance(error, ForwardError) and error.checkpoint in failed_checkpoints
        )
        recorded = each.fail_matches(
            list(self.held.values()), error, terminal=not checkpoint_failed
        )
        if not recorded and not checkpoint_failed:
            code = "eval_stream_failed" if self.received_matches else "eval_startup_failed"
            failure = EtudeError(code, 500, detail=explain(error))
            failure.__cause__ = error
            each._remember_failure(failure, terminal=True)


def _play_matches(
    plays: Sequence[Playing],
    *,
    resources: Resources,
    plan: ExecutionPlan,
    checkout: str | None,
    agent_process: AgentProcess | None,
) -> None:
    """Play tournament streams in spawned processes and retain outcomes on the invoking thread."""
    if any(each.run.should_stop for each in plays):
        raise Terminated("evaluation stopped before its execution deadline")
    started = time.monotonic()
    warned_imports = False
    failed_checkpoints: set[str] = set()

    def apply_inference_failures(failures: Sequence[InferenceFailure]) -> None:
        # A retry interrupts the group before accepting any accompanying outcome.
        retry = next((failure for failure in failures if isinstance(failure, RetryRequested)), None)
        if retry is not None:
            raise retry
        for failure in failures:
            if not isinstance(failure, ForwardError) or failure.checkpoint in failed_checkpoints:
                continue
            failed_checkpoints.add(failure.checkpoint)
            for each in plays:
                each.fail_checkpoint(failure)

    def record_report(report: GameReport) -> None:
        nonlocal warned_imports
        name = f"game-{report.pid}.json"
        try:
            DirectoryStorage(resources.artifacts).put(name, report.model_dump_json().encode())
        except OSError as error:
            raise RetryRequested(f"game report {name} could not be retained") from error
        if agent_process is not None and report.imports.warning and not warned_imports:
            print(report.imports.warning, file=sys.stderr, flush=True)
            warned_imports = True

    stopping = False
    grant_error: OSError | None = None
    context = multiprocessing.get_context("spawn")
    live: list[_GameProcess] = []
    checkpoint_owners = 0

    def spawn_one(slot: _GameSlot, memory: int) -> _GameProcess:
        parent, child_pipe = context.Pipe()
        each = slot.playing
        game = GameProcessSpec(
            play=each.play,
            tournament=each.tournament,
            streaming=each.streaming,
            target_matches=slot.target_matches,
            agent_address=agent_process.address
            if each.uses_checkpoints and agent_process
            else None,
            checkout=checkout,
            build=each.agent_loader.build,
            load=each.agent_loader.load if each.uses_checkpoints and not plan.shared else None,
            memory=memory if each.uses_checkpoints else 0,
            max_batch=each.agent_loader.max_batch,
        )
        process = context.Process(target=run_game_process, args=(child_pipe, resources, game))
        try:
            process.start()
        except BaseException:
            parent.close()
            raise
        finally:
            child_pipe.close()
        return _GameProcess(playing=each, process=process, pipe=parent)

    def spawn_games() -> list[_GameSlot]:
        nonlocal checkpoint_owners, stopping
        active_owners = sum(child.playing.uses_checkpoints for child in live)
        # Direct caches keep their startup budget until they exit. Reuse their
        # slots while any are live and repartition memory once all have exited.
        limit = checkpoint_owners - active_owners if active_owners and not plan.shared else None
        slots = _reserve_games(plays, plan, live, checkpoint_slots=limit)
        if limit is None:
            checkpoint_owners = sum(slot.playing.uses_checkpoints for slot in slots)
        memory = plan.checkpoint_memory // max(1, checkpoint_owners) if not plan.shared else 0
        for slot in slots:
            if slot.playing.run.should_stop:
                stopping = True
                break
            live.append(spawn_one(slot, memory))
        return slots

    def handle_message(child: _GameProcess, message: object) -> None:
        nonlocal stopping, grant_error
        each = child.playing
        if isinstance(message, Take):
            stopping = stopping or each.run.should_stop
            granted: tuple[Match, ...]
            if stopping or grant_error is not None:
                granted = ()
            else:
                peers = [other for other in live if other.playing is each and other.sharing]
                granted = each.grant(
                    message.count,
                    processes=len(peers),
                    unfed=sum(not other.held for other in peers),
                    held=len(child.held),
                    total_held=sum(len(other.held) for other in peers),
                )
            child.received_matches |= bool(granted)
            child.exhausted = stopping or grant_error is not None or not each.pending
            child.held.update((match.key, match) for match in granted)
            try:
                child.pipe.send(Grant(granted, exhausted=child.exhausted))
            except OSError as error:
                if grant_error is None:
                    grant_error = error
                child.pipe.close()
        elif isinstance(message, Outcome):
            match = child.held.pop(message.match_key)
            if isinstance(message.result, RetryRequested):
                raise message.result
            apply_inference_failures(message.inference_failures)
            each.accept(match, message, started)
        elif isinstance(message, Done):
            record_report(message.report)
            if isinstance(message.error, RetryRequested):
                raise message.error
            apply_inference_failures(message.inference_failures)
            child.finish(message, stopping=stopping, failed_checkpoints=failed_checkpoints)
        else:
            raise TypeError(f"unexpected game message {type(message).__name__}")

    try:
        initial = spawn_games()
        _log_execution(plays, plan, initial)
        while live:
            left = seconds_left()
            allowance = (
                None if left is None else max(0.0, left - max(each.run._slowest for each in plays))
            )
            handles: list[Connection | int] = []
            for child in live:
                if not child.pipe.closed:
                    handles.append(child.pipe)
                handles.append(child.process.sentinel)
            if agent_process is not None:
                handles.append(agent_process.process.sentinel)
            ready = set(wait(handles, timeout=allowance))
            if agent_process is not None:
                agent_process.check()
                if agent_process.process.sentinel in ready:
                    raise RetryRequested("agent process exited before games finished")
            if not ready:
                raise RetryRequested("evaluation deadline reached before a match completed")
            for child in live:
                exited = child.process.sentinel in ready
                if child.pipe in ready or exited:
                    # Drain buffered outcomes before interpreting the child's exit status.
                    while not child.pipe.closed and child.pipe.poll():
                        try:
                            message = child.pipe.recv()
                        except (EOFError, OSError):
                            child.pipe.close()
                            break
                        handle_message(child, message)
                        if not exited and isinstance(message, Take):
                            break
            if grant_error is not None:
                raise RetryRequested(
                    "game process exited before receiving its match grant"
                ) from grant_error
            # Retain buffered outcomes from every child before raising on a crashed process.
            for child in live.copy():
                if child.process.sentinel not in ready:
                    continue
                child.process.join()
                exitcode = child.process.exitcode
                child.process.close()
                child.pipe.close()
                live.remove(child)
                if not child.done or exitcode != 0:
                    raise RetryRequested("game process exited before returning its match")
            if len(live) < plan.processes and not stopping:
                spawn_games()
    finally:
        for child in live:
            if child.process.is_alive():
                child.process.terminate()
        for child in live:
            child.process.join()
            child.process.close()
            child.pipe.close()
    if stopping:
        raise Terminated("evaluation stopped before its execution deadline")


def _log_execution(
    plays: Sequence[Playing], plan: ExecutionPlan, initial: Sequence[_GameSlot]
) -> None:
    processes = plan.processes
    process_count = f"{processes} game {'process' if processes == 1 else 'processes'}"
    capacities: list[str] = []
    for streaming, name in ((False, "play"), (True, "play_many")):
        targets = sorted(
            {grant.target_matches for grant in initial if grant.playing.streaming == streaming}
        )
        if targets:
            hint = str(targets[0]) if len(targets) == 1 else f"{targets[0]}–{targets[-1]}"
            label = "initial target_matches=" if streaming else "up to "
            unit = "" if streaming else " matches/process"
            capacities.append(f"{name} ({label}{hint}{unit})")
    capacity = "; ".join(capacities)
    if plan.inference in ("no loader", "no checkpoints"):
        print(f"etude: {process_count}, {capacity}", file=sys.stderr, flush=True)
        return

    tournaments = ", ".join(each.tournament for each in plays)
    mode = "shared" if plan.shared else "direct"
    threads = f"{plan.threads} inference threads" if plan.threads != 1 else "1 inference thread"
    if not plan.shared:
        threads += " each"
    print(
        f"etude: agents: {mode} inference for {tournaments} ({plan.inference}); "
        f"{process_count}, {capacity}; {threads}",
        file=sys.stderr,
        flush=True,
    )
