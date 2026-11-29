"""A live evaluation run: match validation, staging, rollups and outcome publication.

EvalRun owns match execution, game processes and its local DuckDB connection
until finish. Result is the playing code's returned data; EvalResult counts
what play completed. Tournament scheduling lives in eval.tournament.
"""

from __future__ import annotations

import inspect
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
from collections.abc import Iterable, Iterator, Mapping, Sequence
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass, field
from functools import cached_property
from hashlib import sha256
from itertools import chain
from multiprocessing.connection import Connection, wait
from pathlib import Path
from types import FrameType
from typing import TYPE_CHECKING, Literal, NoReturn

from etude.call import Function
from etude.errors import EtudeError, RetryRequested, explain, sanitize
from etude.eval.agent_process import AgentProcess, running_agents
from etude.eval.agents import ForwardError, LoaderImportError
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
    GAME_IMPORT_FIX,
    Assign,
    GameEnd,
    GameReport,
    Grant,
    InferenceFailure,
    Outcome,
    Play,
    PlayMany,
    Stop,
    StreamEnd,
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
from etude.eval.resources import Resources, TournamentQueue, place, resources, seconds_left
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
        tournament = Playing(
            run=self,
            play=function,
            tournament=self.name,
            agent_loader=definition,
            streaming=streaming,
        )
        (result,) = play_together((tournament,), artifacts=self.files.root / "artifacts" / "agents")
        if isinstance(result, (EtudeError, RetryRequested)):
            raise result
        return result

    def _store_played(self, scheduled: Match, result: Tables | Result, seconds: float) -> None:
        self.store(scheduled, result, seconds=seconds)
        self.done.add(scheduled.key)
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

    def fail_pending(self, error: RetryRequested, matches: Iterable[Match] | None = None) -> bool:
        """Record retryable failures for unrecorded matches in the given set or the whole run."""
        candidates = self.matches if matches is None else matches
        affected = False
        for match in candidates:
            if match.key not in self.done and match.key not in self._failed:
                self._stage_failure(match, str(error), retry=True)
                affected = True
        if affected:
            self._seal()
        return affected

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
        # In-flight outcomes may be retained before this failure is raised.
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
    """An eval run stopped on request, SIGTERM, or an approaching deadline."""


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


@dataclass(eq=False)
class Playing:
    """A live tournament, its remaining grants and its retained outcomes."""

    run: EvalRun
    play: Function
    tournament: str
    agent_loader: AgentLoader
    streaming: bool = False
    pending: deque[Match] = field(init=False)
    skipped: int = field(init=False)
    played: int = 0
    failure: EtudeError | RetryRequested | None = None
    crashes: int = field(default=0, init=False)
    first_crash_since_outcome: int | None = field(default=None, init=False)

    def __post_init__(self) -> None:
        self.pending = deque(m for m in self.run.matches if m.key not in self.run.done)
        self.skipped = len(self.run.matches) - len(self.pending)

    @cached_property
    def match_bytes(self) -> int | None:
        """Largest pending match's checkpoint footprint at placement, or None for code-only play."""
        if self.agent_loader.load is None:
            return None
        largest = None
        for match in self.pending:
            sizes: dict[str, int] = {}
            for player in match.players:
                for checkpoint in player_checkpoints(player):
                    key = checkpoint.key
                    sizes[key] = max(sizes.get(key, 0), checkpoint.artifact.size_bytes or 0)
            if sizes:
                largest = max(largest or 0, sum(sizes.values()))
        return largest

    @property
    def uses_checkpoints(self) -> bool:
        return self.match_bytes is not None

    def queue(self, held: tuple[int, ...] = ()) -> TournamentQueue:
        return TournamentQueue(
            len(self.pending),
            streaming=self.streaming,
            uses_checkpoints=self.uses_checkpoints,
            held=held,
        )

    def grant(self, count: int, *, peers: tuple[int, ...], held: int = 0) -> tuple[Match, ...]:
        """Take up to the stream's share of unfinished matches for a grant."""
        count = min(
            count, self.queue(peers).available_share(self.agent_loader.max_batch, held=held)
        )
        granted: list[Match] = []
        while self.pending and len(granted) < count:
            match = self.pending.popleft()
            if match.key not in self.run._failed and match.key not in self.run.done:
                granted.append(match)
        return tuple(granted)

    def _remember_failure(
        self,
        error: EtudeError | RetryRequested,
        *,
        terminal: bool = False,
        recorded_retry: bool = False,
    ) -> None:
        if self.failure is None or (
            recorded_retry
            if isinstance(error, RetryRequested)
            else terminal and not isinstance(self.failure, RetryRequested)
        ):
            self.failure = error

    def fail_checkpoint(self, failure: ForwardError) -> None:
        affected = [
            match
            for match in self.run.matches
            if match.key not in self.run.done
            and match.key not in self.run._failed
            and any(
                checkpoint.key == failure.checkpoint
                for player in match.players
                for checkpoint in player_checkpoints(player)
            )
        ]
        if not affected:
            return
        self._remember_failure(self.run._record_failure(affected, failure))
        self.pending = deque(match for match in self.pending if match.key not in self.run._failed)

    def fail_matches(
        self, matches: Sequence[Match], error: BaseException, *, terminal: bool = False
    ) -> bool:
        """Fail unfinished matches and return whether any failure was recorded."""
        if isinstance(error, RetryRequested):
            raise error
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
        if match.key in self.run._failed:
            return
        self.first_crash_since_outcome = None
        if outcome.error is not None:
            self.fail_matches((match,), outcome.error, terminal=outcome.refused)
            return
        try:
            if outcome.result is None:
                self.run.fail(
                    match, RuntimeError("game process returned neither a result nor an error")
                )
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


@dataclass
class _GameStream:
    playing: Playing
    crashes_at_assignment: int
    held: dict[str, Match] = field(default_factory=dict)
    received_matches: bool = False

    def restore(self) -> None:
        self.playing.pending.extendleft(reversed(self.held.values()))


@dataclass
class _GameProcess:
    process: multiprocessing.context.SpawnProcess
    pipe: Connection
    can_use_checkpoints: bool
    stream: _GameStream | None = None
    served: list[Playing] = field(default_factory=list)
    stopping: bool = False
    done: bool = False


def play_together(
    plays: Sequence[Playing],
    *,
    artifacts: Path,
    checkout: str | None = None,
) -> tuple[EvalResult | EtudeError | RetryRequested, ...]:
    """Run all pending tournament queues under one placement."""
    pending = tuple(each for each in plays if each.pending)
    failed_owner: tuple[Playing, ...] = ()
    agents = pending[0].agent_loader if pending else AgentLoader()
    if any(each.agent_loader != agents for each in pending):
        raise EtudeError("incompatible_eval_agents", 422)
    started = time.monotonic()
    failed_checkpoints: set[str] = set()

    def apply_inference_failures(failures: Sequence[InferenceFailure]) -> None:
        # An inference retry interrupts the group before accepting any accompanying outcome.
        retry = next((failure for failure in failures if isinstance(failure, RetryRequested)), None)
        if retry is not None:
            raise retry
        for failure in failures:
            if not isinstance(failure, ForwardError) or failure.checkpoint in failed_checkpoints:
                continue
            failed_checkpoints.add(failure.checkpoint)
            for each in plays:
                each.fail_checkpoint(failure)

    def run_pending(owned: Resources) -> None:
        nonlocal failed_owner
        if any(each.run.should_stop for each in pending):
            raise Terminated("evaluation stopped before its execution deadline")
        stopping = False
        warned_imports = False
        placement = place(
            [each.queue() for each in pending],
            loader=agents,
            match_bytes=max(each.match_bytes or 0 for each in pending),
        )
        queues = pending
        live: list[_GameProcess] = []

        def fail_loader(error: LoaderImportError) -> None:
            nonlocal placement, queues
            if placement.inference is None:
                return  # A peer already reported the loader failure.
            refusal = EtudeError("eval_startup_failed", 500, detail=str(error))
            refusal.__cause__ = error
            held: Counter[Playing] = Counter()
            for child in live:
                if child.stream is not None:
                    held[child.stream.playing] += len(child.stream.held)
            for each in queues:
                if each.uses_checkpoints and (each.pending or held[each]):
                    each._remember_failure(refusal)
                    each.pending.clear()
            queues = tuple(each for each in queues if not each.uses_checkpoints)
            placement = place(
                [
                    TournamentQueue(len(each.pending) + held[each], streaming=each.streaming)
                    for each in queues
                ],
                loader=agents,
            )

        with ExitStack() as agent_lifetime:
            agent_process: AgentProcess | None = None
            if placement.inference == "shared":
                try:
                    agent_process = agent_lifetime.enter_context(
                        running_agents(agents, checkout, owned, placement)
                    )
                except LoaderImportError as error:
                    fail_loader(error)
                    if not queues:
                        return
            agent_address = agent_process.address if agent_process is not None else None

            def record_report(child: _GameProcess, report: GameReport) -> None:
                nonlocal warned_imports
                name = f"game-{report.pid}.json"
                try:
                    DirectoryStorage(owned.artifacts).put(name, report.model_dump_json().encode())
                except OSError as error:
                    raise RetryRequested(f"game report {name} could not be retained") from error
                checkpoint_streams = [each for each in child.served if each.uses_checkpoints]
                if not warned_imports and checkpoint_streams:
                    warning = report.imports.warning(
                        count_limit=placement.inference == "shared"
                        and any(not each.streaming for each in checkpoint_streams)
                    )
                    if warning:
                        print(f"etude: {warning}; {GAME_IMPORT_FIX}", file=sys.stderr, flush=True)
                        warned_imports = True

            context = multiprocessing.get_context("spawn")

            def spawn_one(*, can_use_checkpoints: bool) -> _GameProcess:
                inference = placement.inference if can_use_checkpoints else None
                threads = placement.code_threads
                if inference is not None:
                    threads = placement.inference_threads if inference == "direct" else 1
                parent, child_pipe = context.Pipe()
                process = context.Process(
                    target=run_game_process,
                    args=(child_pipe, owned),
                    kwargs={
                        "threads": threads,
                        "agents": agent_address if inference == "shared" else None,
                        "checkout": checkout,
                        "build": agents.build,
                        "load": agents.load if inference == "direct" else None,
                        "checkpoint_bytes": placement.checkpoint_bytes
                        if inference == "direct"
                        else 0,
                        "max_batch": agents.max_batch,
                    },
                )
                try:
                    process.start()
                except BaseException:
                    parent.close()
                    raise
                finally:
                    child_pipe.close()
                return _GameProcess(
                    process=process, pipe=parent, can_use_checkpoints=can_use_checkpoints
                )

            def attribute_failure(child: _GameProcess) -> None:
                nonlocal failed_owner
                failed_owner = (
                    (child.stream.playing,) if child.stream is not None else tuple(child.served)
                )

            def send(child: _GameProcess, message: Assign | Grant | Stop) -> bool:
                try:
                    child.pipe.send(message)
                except (OSError, EOFError):
                    # The child can still have outcomes queued on its write half.
                    child.stopping = True
                    return False
                return True

            def stop_idle(children: Iterable[_GameProcess]) -> None:
                for child in children:
                    send(child, Stop())
                    child.stopping = True

            def assign_ready() -> list[Assign]:
                nonlocal stopping
                idle = [
                    child
                    for child in live
                    if child.stream is None and not child.stopping and not child.pipe.closed
                ]
                # Replanning can lower the cap while existing children finish.
                spawnable = max(0, placement.processes - len(live))
                available = spawnable + len(idle)
                if not available:
                    return []
                if stopping or not any(each.pending for each in queues):
                    stop_idle(idle)
                    return []
                idle_checkpoint = deque(child for child in idle if child.can_use_checkpoints)
                idle_code = deque(child for child in idle if not child.can_use_checkpoints)
                checkpoint_spawns = min(
                    spawnable,
                    max(
                        0,
                        placement.checkpoint_processes
                        - sum(child.can_use_checkpoints for child in live),
                    ),
                )
                held_by_queue: dict[Playing, list[int]] = {}
                for child in live:
                    if child.stream is not None:
                        held_by_queue.setdefault(child.stream.playing, []).append(
                            len(child.stream.held)
                        )
                demand = [each.queue(tuple(held_by_queue.get(each, ()))) for each in queues]
                assignments = placement.assignments(
                    demand,
                    agents.max_batch,
                    available=available,
                    checkpoint_slots=len(idle_checkpoint) + checkpoint_spawns,
                )
                specs: dict[int, Assign] = {}
                for index, count in Counter(assignments).items():
                    each = queues[index]
                    if each.run.should_stop:
                        stopping = True
                        stop_idle(idle)
                        return []
                    specs[index] = Assign(
                        tournament=each.tournament,
                        function=each.play,
                        streaming=each.streaming,
                        target_matches=demand[index].available_share(
                            agents.max_batch, starting=count
                        ),
                        uses_checkpoints=each.uses_checkpoints,
                    )
                # Reserve compatible idle children before code-only streams reuse them.
                for index in sorted(
                    assignments, key=lambda index: not specs[index].uses_checkpoints
                ):
                    needs_checkpoints = specs[index].uses_checkpoints
                    ready = idle_checkpoint if needs_checkpoints else idle_code or idle_checkpoint
                    if ready:
                        child = ready.popleft()
                    else:
                        # Keep enough children eligible for checkpoint work even when
                        # a code-only stream takes the first assignment on that slot.
                        can_use_checkpoints = needs_checkpoints or (
                            len(live) + checkpoint_spawns == placement.processes
                        )
                        child = spawn_one(can_use_checkpoints=can_use_checkpoints)
                        checkpoint_spawns -= can_use_checkpoints
                        live.append(child)
                    each = queues[index]
                    child.stream = _GameStream(playing=each, crashes_at_assignment=each.crashes)
                    if send(child, specs[index]):
                        child.served.append(each)
                return list(specs.values())

            def fail_stream(
                stream: _GameStream, error: BaseException, *, startup_failed: bool = False
            ) -> None:
                each = stream.playing
                checkpoint_failed = (
                    isinstance(error, ForwardError) and error.checkpoint in failed_checkpoints
                )
                recorded = each.fail_matches(
                    list(stream.held.values()), error, terminal=not checkpoint_failed
                )
                if not recorded and not checkpoint_failed:
                    if each.failure is not None and stream.held:
                        return  # These matches already carry their checkpoint failure.
                    code = "eval_startup_failed" if startup_failed else "eval_stream_failed"
                    failure = EtudeError(
                        code, 500, detail=str(error) if startup_failed else explain(error)
                    )
                    failure.__cause__ = error
                    each._remember_failure(failure, terminal=True)

            def handle_message(child: _GameProcess, message: object) -> None:
                nonlocal stopping
                stream = child.stream
                if isinstance(message, GameEnd):
                    record_report(child, message.report)
                    if isinstance(message.error, RetryRequested):
                        raise message.error
                    apply_inference_failures(message.inference_failures)
                    if message.error is not None:
                        if stream is not None:
                            fail_stream(stream, message.error)
                            child.stream = None
                        else:
                            for each in child.served:
                                each._remember_failure(
                                    EtudeError(
                                        "eval_stream_failed", 500, detail=explain(message.error)
                                    )
                                )
                    child.done = True
                    child.pipe.close()
                    return
                if stream is None:
                    raise TypeError(f"unexpected {type(message).__name__} without a stream")
                each = stream.playing
                if isinstance(message, Take):
                    if child.stopping:
                        return
                    if not stopping and each.pending and each.run.should_stop:
                        stopping = True
                    granted: tuple[Match, ...] = ()
                    if not stopping and message.count > 0 and each.pending:
                        peers = tuple(
                            len(active.held)
                            for peer in live
                            if peer is not child
                            and (active := peer.stream) is not None
                            and active.playing is each
                        )
                        granted = each.grant(message.count, peers=peers, held=len(stream.held))
                    committed = False
                    try:
                        if send(
                            child, Grant(matches=granted, drained=stopping or not each.pending)
                        ):
                            stream.held.update((match.key, match) for match in granted)
                            stream.received_matches |= bool(granted)
                            committed = True
                    finally:
                        if not committed:
                            each.pending.extendleft(reversed(granted))
                elif isinstance(message, Outcome):
                    held = stream.held
                    # A retry during acceptance still belongs to this grant.
                    if isinstance(message.error, RetryRequested):
                        raise message.error
                    apply_inference_failures(message.inference_failures)
                    each.accept(held[message.match_key], message, started)
                    del held[message.match_key]
                elif isinstance(message, StreamEnd):
                    apply_inference_failures(message.inference_failures)
                    if message.startup_failed and isinstance(message.error, LoaderImportError):
                        fail_loader(message.error)
                    elif message.error is not None:
                        fail_stream(
                            stream,
                            message.error,
                            startup_failed=message.startup_failed or not stream.received_matches,
                        )
                    elif stream.held:
                        fail_stream(
                            stream,
                            RuntimeError("play_many returned without yielding its held matches"),
                        )
                    elif each.streaming and not stopping and each.pending:
                        fail_stream(
                            stream,
                            RuntimeError("play_many returned before taking all pending matches"),
                        )
                    child.stream = None
                else:
                    raise TypeError(f"unexpected game message {type(message).__name__}")

            def receive(child: _GameProcess) -> object:
                try:
                    message = child.pipe.recv()
                except (EOFError, OSError):
                    child.pipe.close()
                else:
                    try:
                        handle_message(child, message)
                    except RetryRequested:
                        attribute_failure(child)
                        raise
                    return message
                return None

            def join_game(child: _GameProcess) -> None:
                # A native forward can ignore SIGTERM; escalate as for the shared agent.
                remaining = seconds_left()
                child.process.join(timeout=2.0 if remaining is None else min(remaining, 2.0))
                if child.process.is_alive():
                    child.process.kill()
                    child.process.join()

            def handle_game_exit(child: _GameProcess) -> None:
                pid, exitcode = child.process.pid, child.process.exitcode
                stream = child.stream
                each = child.served[-1] if child.served else None
                crashed = not child.done or exitcode != 0
                retried = 0
                action = "continue" if crashed else "finished"
                if crashed and stream is not None:
                    each = stream.playing
                    each.crashes += 1
                    previous = each.first_crash_since_outcome
                    # Only an assignment made after the previous crash counts as a replacement.
                    stalled = previous is not None and stream.crashes_at_assignment >= previous
                    each.first_crash_since_outcome = previous or each.crashes
                    error = RetryRequested(
                        f"game process exited (pid {pid}, exit {exitcode}, tournament {each.tournament})"
                    )
                    before = each.run.failed
                    stop_tournament = not stream.received_matches or stalled
                    held = stream.held.values()
                    if each.run.fail_pending(
                        error, chain(held, each.pending) if stop_tournament else held
                    ):
                        each._remember_failure(error, recorded_retry=True)
                    if stop_tournament:
                        if stalled and each.pending:
                            print(
                                f"etude: stopping {each.tournament} after a replacement exited without an outcome",
                                file=sys.stderr,
                                flush=True,
                            )
                        each.pending.clear()
                        action = "stop"
                    elif each.pending and not stopping:
                        action = "respawn"
                    retried = each.run.failed - before
                print(
                    f"etude: game process pid={pid} exit={exitcode} "
                    f"tournament={each.tournament if each else '-'} "
                    f"retry={retried} action={action} crashes={each.crashes if each else 0}",
                    file=sys.stderr,
                    flush=True,
                )

            try:
                initial = assign_ready()
                description = placement.describe(
                    [each.tournament for each in queues if each.uses_checkpoints],
                    play_targets={spec.target_matches for spec in initial if not spec.streaming},
                    stream_targets={spec.target_matches for spec in initial if spec.streaming},
                )
                if description is not None:
                    print(description, file=sys.stderr, flush=True)
                while live:
                    left = seconds_left()
                    allowance = (
                        None
                        if left is None
                        else max(0.0, left - max(each.run._slowest for each in pending))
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
                    children = tuple(live)
                    for child in children:
                        exited = child.process.sentinel in ready
                        if exited:
                            child.stopping = True
                        if not child.pipe.closed and (exited or child.pipe in ready):
                            # Drain every exiting child before deciding whether a tournament stalled.
                            while not child.pipe.closed and child.pipe.poll():
                                if isinstance(receive(child), Take) and not child.stopping:
                                    break
                    for child in children:
                        exited = child.process.sentinel in ready
                        if not exited and (child.done or not child.pipe.closed):
                            continue
                        if exited:
                            child.process.join()
                        else:
                            if child.process.is_alive():
                                child.process.terminate()
                            join_game(child)
                        handle_game_exit(child)
                        live.remove(child)
                        child.process.close()
                        child.pipe.close()
                    assign_ready()
            except RetryRequested:
                # Keep unreturned grants eligible for retry after the children are reaped.
                for child in live:
                    if child.stream is not None:
                        child.stream.restore()
                raise
            finally:
                for child in live:
                    if child.process.is_alive():
                        child.process.terminate()
                for child in live:
                    join_game(child)
                    child.process.close()
                    child.pipe.close()
            if agent_process is not None:
                agent_process.check()
            if stopping:
                raise Terminated("evaluation stopped before its execution deadline")

    try:
        if pending:
            with _terminable(), resources(artifacts) as owned:
                run_pending(owned)
    except RetryRequested as error:
        affected = False
        for each in plays:
            recorded = each.run.fail_pending(error, each.pending)
            if recorded:
                each._remember_failure(error, recorded_retry=True)
                affected = True
            each.pending.clear()
        if not isinstance(error, Terminated):
            for each in failed_owner or (() if affected else pending):
                each._remember_failure(error)
    finally:
        for each in plays:
            each.run._report.failed += each.run.failed
        for each in plays:
            each.run._report.write()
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
