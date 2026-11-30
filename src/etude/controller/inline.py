"""Local Python experiments and exact match scoring.

Experiment owns the local source observation. `experiment.track(...)` is the
Level 2 context manager for scripts that own their training loop;
`experiment.train(fn, config)` is the Level 1 stage runner built on the same
attempt scope that skips finished stages automatically. An Arena uses its
environment's standing results and extends the observation with each standalone
run it writes.
"""

from __future__ import annotations

import json
import os
from collections.abc import Callable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from functools import cached_property
from pathlib import Path
from secrets import token_hex
from tempfile import TemporaryDirectory
from typing import TYPE_CHECKING

from pydantic import BaseModel

from etude.call import Function, _locate_function
from etude.checkpoints import CheckpointRecord, CheckpointRef
from etude.controller.local import _place_inputs, _prepare, _Training, _training_attempt
from etude.errors import EtudeError, RetryRequested
from etude.eval.match import environment as game_environment
from etude.eval.pool import Terminated
from etude.eval.query import _open_statsdb, _score_columns, _score_matches
from etude.eval.records import (
    CheckpointPlayer,
    Code,
    Composition,
    Config,
    Environment,
    Match,
    Opponent,
    Player,
    Seat,
    as_opponents,
    as_seat,
    relocate_match,
    resolve_player,
)
from etude.eval.run import play_together
from etude.eval.tournament import StoredRuns, _EnvironmentResults, _open_play
from etude.eval.worker import Play, PlayBatch, _match_type, game_config
from etude.experiment import stored_state
from etude.identity import SAFE_NAME, run_address
from etude.jobs import (
    ExperimentState,
    TrainingRunSummary,
    _config_text,
    _game_function,
    fetch_checkpoints,
    parent_checkpoints,
)
from etude.records import Clock, Record
from etude.report import Score
from etude.run import DeclarationCache, RunListing
from etude.spec import Input, Until, declared_address
from etude.stopping import Stopped, _stop_on_signal
from etude.storage import DirectoryStorage, default_root
from etude.train.tracking import TrainingRun
from etude.train.tracking import track as _open_track

__all__ = ("Experiment", "Arena", "MatchScore")

if TYPE_CHECKING:
    import duckdb


class MatchScore(Record):
    """Seat zero's estimate and the disposition of the matches requested."""

    value: float
    interval: tuple[float, float] | None
    matches: int
    played: int
    reused: int


class Experiment:
    """A named set of local runs, bound to a directory."""

    def __init__(self, name: str, *, directory: Path | str | None = None) -> None:
        if not SAFE_NAME.fullmatch(name):
            raise EtudeError("unsafe_run_or_experiment_name", 422, detail=name)
        self.name = name
        self.directory = (default_root() if directory is None else Path(directory)).resolve()
        self._storage = DirectoryStorage(self.directory)
        self._declarations: DeclarationCache = {}

    @cached_property
    def _listing(self) -> RunListing:
        return RunListing.read(self._storage, known=self._declarations)

    @cached_property
    def _evals(self) -> StoredRuns:
        return StoredRuns.read(self.name, self._listing)

    def _include_arena_run(self, prefix: str) -> None:
        """Add a freshly allocated arena run without re-listing the experiment."""
        added = {
            f"{prefix}/{name}": version
            for name, version in DirectoryStorage(self.directory / prefix).versions("").items()
        }
        self._evals.add_standalone(RunListing(self._storage, added))
        self._listing = RunListing(
            self._storage, {**self._listing.objects, **added}, known=self._declarations
        )

    def _invalidate_listing(self) -> None:
        self.__dict__.pop("_listing", None)
        self.__dict__.pop("_evals", None)

    def state(self) -> ExperimentState:
        """Observe current local runs, refreshing the listing used by arenas and db()."""
        self._invalidate_listing()
        return stored_state(self._listing, self.name)

    def db(self) -> duckdb.DuckDBPyConnection:
        """Open the experiment's read-only match database."""
        return _open_statsdb(self.name, self._listing)

    @contextmanager
    def _attempt_scope(
        self, attempt: _Training, parent_inputs: tuple[Input, ...], folder: Path
    ) -> Iterator[None]:
        if parent_inputs:
            _place_inputs(parent_inputs, folder / "inputs", folder / "artifacts")
        try:
            with _training_attempt(attempt):
                yield
        except Stopped as stop:
            reason = f"{stop}; " if str(stop) else ""
            raise Stopped(
                f"{attempt.address} stopped after saving; {reason}run the script again to continue"
            ) from None
        finally:
            # A recipe can write sibling eval runs through another Experiment.
            self._invalidate_listing()

    @contextmanager
    def track(
        self,
        config: BaseModel | Mapping[str, object] | str | None = None,
        *,
        job: str,
        seed: int = 0,
        start: CheckpointRecord | CheckpointRef | None = None,
        parents: Mapping[str, CheckpointRecord | CheckpointRef] | None = None,
        resume: bool = False,
        until: Until | None = None,
        clocks: Sequence[str | Clock] | None = None,
        strict: bool = False,
    ) -> Iterator[TrainingRun]:
        """Track a local training loop inline without wrapping it in a callback function."""
        if not SAFE_NAME.fullmatch(job):
            raise EtudeError("unsafe_run_or_experiment_name", 422, detail=job)
        address = declared_address(self.name, job, seed)
        parent_inputs, parent_env = parent_checkpoints(start, parents)
        config_text = _config_json(config)
        with TemporaryDirectory(prefix="etude-inputs-") as folder:
            root = Path(folder)
            attempt = _prepare(
                None,
                None,
                label=self.name,
                identity=address,
                job=job,
                initial=None,
                config=config_text,
                seed=seed,
                resume=resume,
                until=until,
                seconds=None,
                directory=self.directory,
                script=True,
                environment=parent_env,
                inputs_directory=root / "inputs" if parent_inputs else None,
            )
            if not isinstance(attempt, _Training):
                raise EtudeError(
                    "run_already_finished",
                    409,
                    detail=f"{attempt.address} finished at {attempt.position}; "
                    "pass resume=True with a later until= or choose a new job=/seed=",
                )
            with self._attempt_scope(attempt, parent_inputs, root):
                with _open_track(clocks=clocks, config=config_text, strict=strict) as run:
                    yield run

    def train[C: BaseModel](
        self,
        fn: Callable[[C], object],
        config: C,
        *,
        seed: int = 0,
        job: str | None = None,
        start: CheckpointRecord | CheckpointRef | None = None,
        parents: Mapping[str, CheckpointRecord | CheckpointRef] | None = None,
        resume: bool = False,
        until: Until | None = None,
    ) -> TrainingRunSummary:
        """Run a training function here, or return its finished run at the same identity."""
        name = fn.__name__ if job is None else job
        address = declared_address(self.name, name, seed)
        parent_inputs, parent_env = parent_checkpoints(start, parents)
        with TemporaryDirectory(prefix="etude-inputs-") as folder:
            root = Path(folder)
            attempt = _prepare(
                None,
                fn,
                label=self.name,
                identity=address,
                job=name,
                initial=None,
                config=_config_text(fn, config),
                seed=seed,
                resume=resume,
                until=until,
                seconds=None,
                directory=self.directory,
                script=True,
                environment=parent_env,
                inputs_directory=root / "inputs" if parent_inputs else None,
            )
            if isinstance(attempt, _Training):
                assert attempt.recipe is not None and attempt.settings is not None
                with self._attempt_scope(attempt, parent_inputs, root):
                    attempt.recipe(attempt.settings)
        return stored_state(self._listing, self.name).run(attempt.address)

    def arena(
        self,
        *,
        play: Play | None = None,
        play_batch: PlayBatch | None = None,
        workers: int | None = None,
        measure: Score | None = None,
        config: BaseModel | Mapping[str, object] | None = None,
        games: int,
        base_seed: int = 0,
        environment: Environment | None = None,
    ) -> Arena:
        """Bind a game and default measurement to this experiment."""
        if workers is not None and workers < 1:
            raise EtudeError("eval_workers_must_be_positive", 422)
        game = _game_function(play, play_batch)
        batch = play_batch is not None
        kind = _match_type(game, batch=batch).kind
        function = _locate_function(game, None, direct=True)
        return Arena(
            self,
            play=function,
            batch=batch,
            workers=workers,
            measure=measure,
            config=game_config(kind, config),
            games=_game_count(games),
            base_seed=base_seed,
            environment=environment or game_environment(function.module),
        )


class Arena:
    """A game in one experiment and environment, with reusable match outcomes."""

    def __init__(
        self,
        experiment: Experiment,
        *,
        play: Function,
        batch: bool,
        workers: int | None,
        measure: Score | None,
        config: Config,
        games: int,
        base_seed: int,
        environment: Environment,
    ) -> None:
        self._experiment = experiment
        self._play = play
        self._batch = batch
        self._workers = workers
        self._measure = measure
        self._config = config
        self._games = games
        self._base_seed = base_seed
        self.environment = environment

    def score(
        self,
        player: Opponent,
        vs: Opponent | Sequence[Opponent],
        *,
        games: int | None = None,
        measure: Score | None = None,
        retry_failed: bool = False,
    ) -> MatchScore:
        """Measure seat zero over exactly these opponents and seed indices."""
        count = self._games if games is None else _game_count(games)
        measurement = self._measure if measure is None else measure
        if measurement is None:
            raise ValueError("give measure= on arena.score() or experiment.arena()")
        _score_columns(measurement.table, measurement.value, measurement.per)
        subject = self._player(as_seat(player))
        opponents = tuple(self._player(seat) for seat in as_opponents(vs))
        if not opponents:
            raise ValueError("vs= needs at least one opponent")
        matches = tuple(
            Match(
                players=(subject, opponent), config=self._config, index=i, base_seed=self._base_seed
            )
            for opponent in opponents
            for i in range(count)
        )
        results = self._experiment._evals.environment_results(self.environment.identity)
        plan = results.plan(matches)
        if not retry_failed and (failed := plan.permanent_failures):
            _raise_failed(results, failed)
        pending = plan.pending(retry_failed=retry_failed)
        played = 0
        if pending:
            try:
                played = self._play_matches(pending)
            except EtudeError as error:
                if error.code == "match_failed" and (failed := results.plan(pending).failed):
                    _raise_failed(results, failed)
                raise
        delivered = results.plan(pending).delivered if pending else ()
        selected = {each.match.key: each.run for each in (*plan.delivered, *delivered)}
        if len(delivered) != len(pending):
            raise EtudeError("arena_matches_not_delivered", 500)
        with self._experiment.db() as db:
            estimated = _score_matches(
                db,
                selected,
                table=measurement.table,
                value=measurement.value,
                per=measurement.per,
            )
        return MatchScore(
            value=estimated.value,
            interval=estimated.interval,
            matches=len(selected),
            played=played,
            reused=len(plan.delivered),
        )

    def _player(self, player: Seat) -> Player:
        if not isinstance(player, (CheckpointPlayer, Code, Composition)):
            raise EtudeError("match_player_has_unresolved_checkpoint", 422)
        return resolve_player(player, (), experiment=self._experiment.name)

    def _play_matches(self, matches: tuple[Match, ...]) -> int:
        experiment = self._experiment
        address = f"{experiment.name}/arena-{token_hex(8)}"
        # Inside a launched attempt, nest beneath its assigned folder so the worker courier ships it.
        launched = _launched_root(experiment.name, experiment.directory)
        base = launched or experiment.directory
        prefix = (
            (base / run_address(address, experiment.name))
            .relative_to(experiment.directory)
            .as_posix()
        )
        with _stop_on_signal() as stop, TemporaryDirectory(prefix="etude-eval-") as folder:
            here = fetch_checkpoints(matches, None, (), Path(folder))
            relocated = tuple(relocate_match(match, here) for match in matches)
            try:
                with _open_play(
                    self.environment,
                    experiment=experiment.name,
                    matches=relocated,
                    run=address,
                    play=self._play,
                    batch=self._batch,
                    directory=base,
                ) as playing:
                    (result,) = play_together((playing,), workers=self._workers)
                    if isinstance(result, (EtudeError, RetryRequested)):
                        raise result
                    if stop is not None and stop.exists():
                        raise Stopped(_ARENA_STOPPED)
                    return result.played
            except Terminated as error:
                raise Stopped(f"{error}; {_ARENA_STOPPED}") from error
            finally:
                experiment._include_arena_run(prefix)


_ARENA_STOPPED = "evaluation stopped on request; delivered matches are kept for the next score"


def _launched_root(experiment: str, directory: Path) -> Path | None:
    """The enclosing launched run folder when scoring inside its own experiment."""
    if not os.environ.get("ETUDE_ATTEMPT") or os.environ.get("ETUDE_EXPERIMENT") != experiment:
        return None
    out = os.environ.get("ETUDE_OUT")
    if not out:
        return None
    assigned = Path(out).parent.resolve()
    if assigned.is_dir() and assigned.is_relative_to(directory):
        return assigned
    return None


def _config_json(config: BaseModel | Mapping[str, object] | str | None) -> str | None:
    if isinstance(config, BaseModel):
        return config.model_dump_json(round_trip=True)
    if isinstance(config, Mapping):
        return json.dumps(config, sort_keys=True)
    return config


def _game_count(games: int) -> int:
    if games < 1:
        raise ValueError("games= must be positive")
    return games


def _raise_failed(results: _EnvironmentResults, failed: Sequence[Match]) -> None:
    first = results.matches[failed[0].key].record.error or "no error was retained"
    raise EtudeError(
        "arena_matches_failed",
        409,
        detail=f"{len(failed)} failed: {first}",
        fix="pass retry_failed=True to replay failed matches",
    )
