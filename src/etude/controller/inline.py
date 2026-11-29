"""Local Python experiments and exact match scoring.

Experiment owns the local source observation. An Arena uses its environment's
standing results and extends the observation with each standalone run it writes.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from functools import cached_property
from pathlib import Path
from secrets import token_hex
from tempfile import TemporaryDirectory
from typing import TYPE_CHECKING

from pydantic import BaseModel

from etude.call import Function
from etude.checkpoints import CheckpointRecord, CheckpointRef
from etude.controller.local import _place_inputs, _prepare, _Training, _training_attempt
from etude.errors import EtudeError, RetryRequested
from etude.eval.game import Play, PlayMany, _match_type, game_config
from etude.eval.loader import AgentLoader
from etude.eval.match import environment as game_environment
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
    resolve_player,
)
from etude.eval.run import Terminated, play_together
from etude.eval.tournament import StoredRuns, _EnvironmentResults, _open_play
from etude.experiment import stored_state
from etude.identity import SAFE_NAME
from etude.jobs import (
    Agents,
    ExperimentState,
    TrainingRunSummary,
    _config_text,
    _eval_code,
    _game_function,
    checkpoint_inputs_for,
    fetch_checkpoints,
)
from etude.records import Record
from etude.report import Score
from etude.run import DeclarationCache, RunListing
from etude.spec import Until, Variable, declared_address
from etude.stopping import Stopped, _stop_on_signal
from etude.storage import DirectoryStorage, default_root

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

    def _include_arena_run(self, address: str) -> None:
        """Add a freshly allocated arena run without re-listing the experiment."""
        added = {
            f"{address}/{name}": version
            for name, version in DirectoryStorage(self.directory / address).versions("").items()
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

    def train[C: BaseModel](
        self,
        fn: Callable[[C], object],
        config: C,
        *,
        seed: int = 0,
        job: str | None = None,
        start: CheckpointRecord | CheckpointRef | None = None,
        resume: bool = False,
        until: Until | None = None,
    ) -> TrainingRunSummary:
        """Run a training function here, or return its finished run at the same identity."""
        name = fn.__name__ if job is None else job
        address = declared_address(self.name, name, seed)
        environment = () if start is None else (Variable(name="ETUDE_START", value=start.key),)
        with TemporaryDirectory(prefix="etude-inputs-") as folder:
            inputs = Path(folder) / "inputs"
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
                environment=environment,
                inputs_directory=inputs if start is not None else None,
            )
            if isinstance(attempt, _Training):
                if start is not None:
                    _place_inputs(
                        checkpoint_inputs_for(start, "start"), inputs, Path(folder) / "artifacts"
                    )
                try:
                    with _training_attempt(attempt):
                        attempt.recipe(attempt.settings)
                except Stopped as stop:
                    reason = f"{stop}; " if str(stop) else ""
                    raise Stopped(
                        f"{attempt.address} stopped after saving; {reason}"
                        "run the script again to continue"
                    ) from None
                finally:
                    # A recipe can write sibling eval runs through another Experiment.
                    self._invalidate_listing()
        return stored_state(self._listing, self.name).run(attempt.address)

    def arena(
        self,
        *,
        play: Play | None = None,
        play_many: PlayMany | None = None,
        agents: Agents | None = None,
        measure: Score | None = None,
        config: BaseModel | Mapping[str, object] | None = None,
        games: int,
        base_seed: int = 0,
        environment: Environment | None = None,
    ) -> Arena:
        """Bind a game and default measurement to this experiment."""
        game = _game_function(play, play_many)
        function = Function.named(game)
        streaming = play_many is not None
        return Arena(
            self,
            play=function,
            streaming=streaming,
            agents=agents.plain(None) if agents is not None else AgentLoader(),
            measure=measure,
            config=game_config(_match_type(game, streaming=streaming), config),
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
        streaming: bool,
        agents: AgentLoader,
        measure: Score | None,
        config: Config,
        games: int,
        base_seed: int,
        environment: Environment,
    ) -> None:
        self._experiment = experiment
        self._play = play
        self._streaming = streaming
        self._agents = agents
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
        code = _eval_code((subject, *opponents), self._agents)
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
                played = self._play_matches(pending, code)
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

    def _play_matches(self, matches: tuple[Match, ...], code: dict[str, Function]) -> int:
        experiment = self._experiment
        address = f"{experiment.name}/arena-{token_hex(8)}"
        with _stop_on_signal() as stop, TemporaryDirectory(prefix="etude-eval-") as folder:
            here = fetch_checkpoints(matches, None, (), Path(folder))
            try:
                with _open_play(
                    self.environment,
                    experiment=experiment.name,
                    matches=matches,
                    run=address,
                    play=self._play,
                    streaming=self._streaming,
                    agents=self._agents,
                    code=code,
                    directory=experiment.directory,
                    checkpoint_paths=here,
                ) as playing:
                    (result,) = play_together(
                        (playing,),
                        artifacts=experiment.directory / experiment.name / "artifacts" / "agents",
                    )
                    if isinstance(result, (EtudeError, RetryRequested)):
                        raise result
                    if stop is not None and stop.exists():
                        raise Stopped(_ARENA_STOPPED)
                    return result.played
            except Terminated as error:
                raise Stopped(f"{error}; {_ARENA_STOPPED}") from error
            finally:
                experiment._include_arena_run(address)


_ARENA_STOPPED = "evaluation stopped on request; delivered matches are kept for the next score"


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
