"""Tournaments: structures that arrange eval runs to produce a set of matches.

A `Benchmark` (`etude.eval.records`) is named seatings a training run's
checkpoints are held for; a `RoundRobin` is hand-picked players, every two of
them once.
`evaluating` opens one EvalRun for the matches a tournament adds; its
`play` executes them. `scores` follows each seating over training, reading an
experiment's database (`etude.eval.query.statsdb`).

A tournament is stored nowhere but in its eval runs: each keeps, in its own
folder, `tournament.json` (`TournamentRun`), the definition it was held with
and the checkpoint or entrants it added. The tournament is every eval run
naming it (`etude.eval.records.assemble`), so a run delivered from a rented
machine like any other run brings its part of the tournament with it, and
many small eval runs may grow one tournament at once.

A tournament only decides which matches to play; its results belong to the
experiment it was held for. A match is the same wherever it is played, so
its results are reused by key within one experiment and environment: a
scheduled match that any of the experiment's eval runs in the tournament's
environment holds counts, once, from the run that recorded it last, whether
that run was held for this tournament, another, or none.

Holding a checkpoint, or entrants, reads nothing of the tournament: it plays
the matches those add. Any other hold lists each place once, reads each eval
run's `run.json` and, for the experiment's, its `tournament.json` (or its
`environment.json` when it was held for no tournament), and the index of
each block of those in the tournament's environment, and plays what the
tournament calls for and no eval run of the experiment in its environment
delivered.
"""

from __future__ import annotations

import json
import os
import re
from collections.abc import Iterable, Iterator, Sequence
from contextlib import AbstractContextManager, contextmanager, nullcontext
from dataclasses import dataclass, field
from functools import cached_property
from pathlib import Path
from typing import TYPE_CHECKING

from pydantic import BaseModel, JsonValue, TypeAdapter

from etude.call import Function
from etude.checkpoints import CheckpointRef, seen_from
from etude.errors import EtudeError
from etude.eval.block import Block, run_blocks
from etude.eval.match import KIND
from etude.eval.pool import Terminated
from etude.eval.query import estimate
from etude.eval.records import (
    IDENTIFIER,
    TOURNAMENT_FILE,
    Benchmark,
    Composition,
    Environment,
    Line,
    Match,
    MatchRecord,
    Player,
    Rollup,
    RoundRobin,
    Seated,
    TournamentRun,
    _map_fields,
    assemble,
    digest,
    folder_name,
    outcomes,
    player_checkpoints,
    resolve_player,
    validate_checkpoints,
)
from etude.eval.run import ETUDE_TABLES, EvalRun, Playing, _Report
from etude.eval.schedule import ordered
from etude.identity import run_address
from etude.observations import ServerSigner, print_server
from etude.publisher import publish_local
from etude.records import Digest, Record, RunRecord
from etude.run import RunListing, declare, destinations, run_key
from etude.stopping import Stopped
from etude.storage import DirectoryStorage, S3Storage, Storage, default_root, store_identity

__all__ = ("evaluating", "scores", "ScorePoint", "Scores")


if TYPE_CHECKING:
    import duckdb


# Every eval run's `etude.eval.records.Environment`.
_ENVIRONMENT_FILE = "environment.json"
_JSON = TypeAdapter(JsonValue)


@contextmanager
def evaluating(
    tournament: Benchmark | RoundRobin | Environment,
    *,
    experiment: str | None = None,
    checkpoint: CheckpointRef | None = None,
    checkpoints: Sequence[CheckpointRef] = (),
    enter: Sequence[Player] = (),
    matches: Sequence[Match] | None = None,
    directory: Path | str | None = None,
    storages: Sequence[Storage] = (),
    resume: bool = False,
    run: str | None = None,
    lines: Sequence[Line] = (),
) -> Iterator[EvalRun]:
    """Open one tournament's eval run, or an environment's explicit matches.

    A checkpoint fills benchmark held seats; entrants fill a round robin.
    With neither, plan every missing match of the stored tournament. Relative
    seats use the supplied experiment lines; planned jobs carry these in their
    specification. Explicit matches are checked against the tournament before
    opening.
    Outside a launched attempt, resume must be explicit. Environment, rollups
    and tournament definitions must agree with the run already stored.
    """
    experiment = experiment or os.environ.get("ETUDE_EXPERIMENT")
    if experiment is None:
        raise EtudeError("experiment_not_named", detail="give experiment= outside a launch")
    resume = resume or bool(os.environ.get("ETUDE_ATTEMPT"))
    lines = tuple(line.seen_from(experiment) for line in lines)
    if isinstance(tournament, Environment):
        if matches is None:
            raise EtudeError("evaluation_needs_matches", 422)
        matches = tuple(
            match.model_copy(
                update={
                    "players": tuple(
                        resolve_player(player, lines, experiment=experiment)
                        for player in match.players
                    )
                }
            )
            for match in matches
        )
        with _open_evaluation(
            tournament,
            experiment=experiment,
            matches=matches,
            run=run,
            directory=directory,
            storages=storages,
            resume=resume,
        ) as active:
            yield active
        return
    if checkpoint is not None and checkpoints:
        raise EtudeError("hold_one_checkpoint_on_the_go_or_add_checkpoints", 422)
    given = tuple(
        seen_from(each, experiment)
        for each in ((checkpoint,) if checkpoint is not None else checkpoints)
    )
    added = _added(tournament, given, enter).bind(lines, experiment=experiment)
    if matches is not None:
        resolved, _ = assemble([added]).resolve(lines, experiment=experiment)
        added = added.model_copy(update={"seated": resolved.seated})
        called = {each.match.key for each in resolved.schedule()}
        if not all(each.key in called for each in matches):
            raise EtudeError("match_not_scheduled", 422)
        pending = list(matches)
    else:
        on_the_go = checkpoint is not None or bool(enter)
        # On the go, nothing is read: a seating of fixed players is left to batch.
        runs = (
            None if on_the_go else stored_runs(experiment, directory=directory, storages=storages)
        )
        asked = _called(added, experiment=experiment, on_the_go=on_the_go, lines=lines, runs=runs)
        added, so_far = asked.recorded, asked.played
        delivered = {each.match.key: each.match for each in so_far.delivered}
        # Keep the tournament's checkpoint order when resuming part of its schedule.
        every = sorted(
            (*delivered.values(), *so_far.pending(retry_failed=True)), key=lambda match: match.key
        )
        pending = [match for match in ordered(every) if match.key not in delivered]
    run = (
        run
        or os.environ.get("ETUDE_RUN")
        or (f"{folder_name(tournament.name)}.{digest(added.model_dump(mode='json'))[:12]}")
    )
    with _open_evaluation(
        added,
        experiment=experiment,
        matches=pending,
        run=run,
        directory=directory,
        storages=storages,
        resume=resume,
    ) as active:
        yield active


@contextmanager
def _open_evaluation(
    definition: Environment | TournamentRun,
    *,
    experiment: str,
    matches: Sequence[Match],
    run: str | None = None,
    directory: Path | str | None = None,
    storages: Sequence[Storage] = (),
    rollups: Sequence[Rollup] = (),
    resume: bool = False,
    assigned: bool = True,
    progress: _Report | None = None,
    server: ServerSigner | None = None,
) -> Iterator[EvalRun]:
    """Open the run once. A tournament also records the definition it will resume."""
    if isinstance(definition, TournamentRun):
        environment = definition.tournament.environment
        rollups = definition.tournament.rollups
    else:
        environment = definition
    if len({scheduled.key for scheduled in matches}) != len(matches):
        raise EtudeError("duplicate_match", 422)
    names = [rollup.name for rollup in rollups]
    if len(set(names)) != len(names) or set(names) & set(ETUDE_TABLES):
        raise EtudeError("rollup_name_refused", 422) from ValueError(names)
    declared = declare(
        experiment=experiment,
        clocks=(),
        run=run,
        kind=KIND,
        directory=directory,
        resume=resume,
        assigned=assigned,
    )
    if declared.record.kind != KIND:
        raise EtudeError("run_is_not_an_eval_run", 409)
    publishing: AbstractContextManager[Path | None] = nullcontext()
    allocation = (
        RunRecord.allocate_attempt(declared.root, uid=declared.record.uid)
        if not assigned or server is not None
        else None
    )
    if server is not None:
        address = run_address(declared.record.id, experiment)
        assert allocation is not None and allocation.uid is not None
        uid = allocation.uid
        print_server(uid, origin=server.origin)
        bucket = next(
            (place.uri(address) for place in storages if isinstance(place, S3Storage)), None
        )
        publishing = publish_local(
            server,
            address,
            declared.base.resolve() / declared.root.relative_to(declared.base),
            run_uid=uid,
            attempt_number=allocation.attempt_number,
            storage_root=bucket,
            stops=(Stopped, Terminated),
        )
    with publishing as outputs:
        if isinstance(definition, TournamentRun):
            _record_tournament(declared.root, definition)
        path = declared.root / _ENVIRONMENT_FILE
        if not path.is_file():
            DirectoryStorage(declared.root).put(
                _ENVIRONMENT_FILE, environment.model_dump_json().encode()
            )
        elif Environment.model_validate_json(path.read_bytes()) != environment:
            raise EtudeError("eval_run_environment_conflict", 409)
        writer = EvalRun(
            declared.root,
            declared.name,
            destinations(declared.base, storages),
            tuple(rollups),
            experiment=experiment,
            environment=environment,
            matches=matches,
            assigned=assigned,
            attempt_number=allocation.attempt_number if server is not None and allocation else None,
            progress=progress,
            outputs=str(outputs)
            if outputs is not None
            else (os.environ.get("ETUDE_OUTPUT_DIR") if assigned else None),
        )
        try:
            yield writer
        except (Stopped, Terminated):
            writer.finish("stopped")
            raise
        except BaseException:
            writer.finish("failed")
            raise
        else:
            writer.finish("finished")


@contextmanager
def _open_play(
    definition: Environment | TournamentRun,
    *,
    experiment: str,
    run: str,
    matches: Sequence[Match],
    play: Function,
    batch: bool,
    directory: Path,
    storages: Sequence[Storage] = (),
    assigned: bool = False,
    progress: _Report | None = None,
    server: ServerSigner | None = None,
) -> Iterator[Playing]:
    """Open an explicitly addressed game queue, with or without a tournament."""
    with _open_evaluation(
        definition,
        experiment=experiment,
        run=run,
        matches=matches,
        directory=directory,
        storages=storages,
        progress=progress,
        server=server,
        resume=True,
        assigned=assigned,
    ) as active:
        yield Playing(
            run=active,
            play=play,
            batch=batch,
            tournament=(
                definition.tournament.name
                if isinstance(definition, TournamentRun)
                else definition.name
            ),
        )


class Delivered(Record):
    """A match, and the eval run that delivered it last: the one whose rows count."""

    match: Match
    run: str


class Played(Record):
    """Every match a definition calls for with what is given, by its state, in key order."""

    # Delivered by an eval run of the experiment in the tournament's environment.
    delivered: tuple[Delivered, ...]
    # Failed, with nothing delivered since; counted, not replayed.
    failed: tuple[Match, ...]
    # Ready for play, including automatically retryable failures.
    new: tuple[Match, ...]
    # Failed matches carrying retry=True, also included in new.
    retry: tuple[Match, ...] = ()

    @property
    def permanent_failures(self) -> tuple[Match, ...]:
        retryable = {match.key for match in self.retry}
        return tuple(match for match in self.failed if match.key not in retryable)

    def pending(self, *, retry_failed: bool) -> tuple[Match, ...]:
        """Retryable failures already have a place among the new matches."""
        return (*self.new, *self.permanent_failures) if retry_failed else self.new


def played(
    tournament: Benchmark | RoundRobin,
    *,
    experiment: str,
    checkpoints: Sequence[CheckpointRef] = (),
    enter: Sequence[Player] = (),
    directory: Path | str | None = None,
    storages: Sequence[Storage] = (),
    lines: Sequence[Line] = (),
    runs: StoredRuns | None = None,
) -> Played:
    """How far exactly this definition has been played, without playing anything.

    Only what is given is wanted: a seating an earlier eval run defined and
    this definition leaves out is not, nor a checkpoint not given. What any
    eval run of the experiment in its environment delivered counts, whichever
    tournament it was held for; of several, the one that recorded it last.
    So one place can decide what is new and another, such as a launched
    machine that reads no other eval run, open `evaluating(..., matches=...)`,
    and a reader counts each match from the run whose rows are latest.
    Raises as a batch hold does, so a seating name defined two ways is refused.
    Relative seats find their checkpoints among `lines`, as in `evaluating`.

    Asking about several tournaments, pass `runs` (`stored_runs`), read once,
    instead of `directory` and `storages`, which are read on every call.
    """
    lines = tuple(line.seen_from(experiment) for line in lines)
    held = tuple(seen_from(each, experiment) for each in checkpoints)
    added = _added(tournament, held, enter).bind(lines, experiment=experiment)
    if runs is None:
        runs = stored_runs(experiment, directory=directory, storages=storages)
    elif runs.experiment != experiment:
        raise EtudeError("stored_runs_of_another_experiment", 422)
    return _called(
        added, experiment=experiment, on_the_go=False, lines=lines, wanted_only=True, runs=runs
    ).played


@dataclass(frozen=True)
class _Folder:
    """One folder of one of the experiment's eval runs, with what it was held for."""

    place: Storage
    run: str
    name: str
    folder: str
    # Its file names, relative to the folder.
    names: tuple[str, ...]
    # Its `tournament.json`; else None, and `environment` is its `environment.json`'s.
    held: TournamentRun | None
    environment: str

    @classmethod
    def read(cls, listing: RunListing, experiment: str, folder: str) -> _Folder | None:
        tournament = folder + TOURNAMENT_FILE
        environment_file = folder + _ENVIRONMENT_FILE
        if tournament not in listing.objects and environment_file not in listing.objects:
            return None  # Reading tournaments needs no training declarations.
        record = listing.declaration(folder)
        if record is None or record.experiment != experiment or record.members is not None:
            return None
        place = listing.storage
        held = None
        if tournament in listing.objects:
            held = TournamentRun.model_validate_json(
                place.get(tournament), context={"experiment": experiment}
            )
            environment = held.tournament.environment
        else:
            environment = Environment.model_validate_json(place.get(environment_file))
        return cls(
            place,
            run_key(record),
            record.name,
            folder,
            tuple(listing.names_in(folder)),
            held,
            environment.identity,
        )


@dataclass(frozen=True)
class _RecordedMatch:
    run: str
    record: MatchRecord

    @property
    def order(self) -> tuple[bool, int, str]:
        return self.record.state == "done", self.record.wall_ms, self.run


@dataclass
class _EnvironmentResults:
    """Standing outcomes and seated checkpoints of every eval run in one environment."""

    matches: dict[Digest, _RecordedMatch] = field(default_factory=dict)
    # Keep distinct artifacts per key to detect conflicting versions without a scan per pairing.
    checkpoints_by_key: dict[str, dict[tuple[str | None, int | None], CheckpointRef]] = field(
        default_factory=dict
    )

    def include(self, run: str, records: Sequence[MatchRecord]) -> None:
        for key, record in outcomes(records).items():
            found = _RecordedMatch(run, record)
            prior = self.matches.get(key)
            if prior is None or found.order > prior.order:
                self.matches[key] = found
        for record in records:
            for player in record.match.players:
                for checkpoint in player_checkpoints(player):
                    self.checkpoints_by_key.setdefault(checkpoint.key, {}).setdefault(
                        (checkpoint.artifact.sha256, checkpoint.artifact.size_bytes), checkpoint
                    )

    def plan(self, matches: Iterable[Match]) -> Played:
        """Validate and partition exactly the requested matches by their stored outcomes."""
        selected: dict[Digest, Match] = {}
        seated: list[CheckpointRef] = []
        for match in matches:
            # Match keys omit fingerprints. Check every supplied copy before reusing one.
            seated.extend(ref for player in match.players for ref in player_checkpoints(player))
            selected[match.key] = match
        keys = {c.key for c in seated}
        validate_checkpoints(
            (*seated, *(c for key in keys for c in self.checkpoints_by_key.get(key, {}).values()))
        )
        delivered: list[Delivered] = []
        failed: list[Match] = []
        retry: list[Match] = []
        new: list[Match] = []
        for key in sorted(selected):
            match = selected[key]
            standing = self.matches.get(key)
            if standing is None:
                new.append(match)
            elif standing.record.state == "done":
                delivered.append(Delivered(match=match, run=standing.run))
            else:
                failed.append(match)
                if standing.record.retry:
                    retry.append(match)
                    new.append(match)
        return Played(
            delivered=tuple(delivered), failed=tuple(failed), retry=tuple(retry), new=tuple(new)
        )


class StoredRuns:
    """The experiment's eval runs as stored, read once for several tournaments.

    Each place is listed once and each eval run's `run.json`, and its
    `tournament.json` or else `environment.json`, read once; a run's blocks
    are read the first time a tournament in its environment asks for them.
    """

    def __init__(self, experiment: str, folders: Iterable[_Folder]) -> None:
        self.experiment = experiment
        self.folders = tuple(folders)
        self._records: dict[tuple[str, str], list[MatchRecord]] = {}
        self._blocks: dict[str, dict[str, Block]] = {}
        self._by_environment: dict[str, _EnvironmentResults] = {}

    @classmethod
    def read(cls, experiment: str, *listings: RunListing) -> StoredRuns:
        """Read the tournament folders in the same listings that supplied the experiment."""
        folders = (
            found
            for listing in listings
            for _, copies in sorted(listing.folders.items())
            for folder in copies
            if (found := _Folder.read(listing, experiment, folder)) is not None
        )
        return cls(experiment, folders)

    @cached_property
    def tournaments(self) -> dict[str, list[TournamentRun]]:
        """What each eval run held for a tournament added, by tournament, in run order."""
        found: dict[str, dict[str, TournamentRun]] = {}
        for each in self.folders:
            if each.held is not None:
                found.setdefault(each.held.tournament.name, {}).setdefault(each.run, each.held)
        return {name: [runs[run] for run in sorted(runs)] for name, runs in sorted(found.items())}

    @cached_property
    def _run_ends(self) -> dict[str, bool]:
        ended: dict[str, bool] = {}
        for each in self.folders:
            ended[each.name] = ended.get(each.name, False) or "outcome.json" in each.names
        return ended

    def records(self, each: _Folder) -> list[MatchRecord]:
        """The match records of a folder's blocks, read the first time they are asked for."""
        key = (store_identity(each.place), each.folder)
        if key not in self._records:
            self._records[key] = [
                record
                for block in run_blocks(
                    each.place,
                    each.folder,
                    each.name,
                    each.names,
                    self._blocks.setdefault(each.run, {}),
                    experiment=self.experiment,
                )
                for record in block.matches
            ]
        return self._records[key]

    def environment_results(self, environment: str) -> _EnvironmentResults:
        """Standing outcomes and checkpoints across every eval run in `environment`, cached once."""
        cached = self._by_environment.get(environment)
        if cached is not None:
            return cached
        records: dict[str, list[MatchRecord]] = {}
        for each in self.folders:
            if each.environment == environment:
                records.setdefault(each.run, []).extend(self.records(each))
        cached = _EnvironmentResults()
        for run, held_records in records.items():
            cached.include(run, held_records)
        self._by_environment[environment] = cached
        return cached

    def record_tournament(
        self,
        added: TournamentRun,
        *,
        directory: Path | str | None,
        source: Storage,
        server: ServerSigner | None = None,
    ) -> bool:
        """Write the tournament record without playing matches. Return whether it was written."""
        # Author config models become JSON values in stored holds. Name and compare
        # them in that form so the address also matches holds saved via launch config.
        added = TournamentRun.model_validate_json(added.model_dump_json())
        name = added.tournament.name
        held = self.tournaments.get(name, [])
        local = f"{folder_name(name)}-{digest(_resumed(added))[:12]}"
        ended = self._run_ends.get(local)
        if ended:
            return False
        changes = not held or _resumed(assemble(held)) != _resumed(assemble([*held, added]))
        # Storage may have received the definition before an interrupted delivery of the end.
        if ended is None and not changes:
            return False
        with _open_evaluation(
            added,
            experiment=self.experiment,
            run=f"{self.experiment}/{local}",
            matches=(),
            directory=directory,
            storages=[source],
            resume=True,
            assigned=False,
            server=server,
        ):
            pass
        self._run_ends[local] = True
        if changes:
            self.tournaments.setdefault(name, []).append(added)
        return True

    def add_standalone(self, listing: RunListing) -> None:
        """Include a newly written standalone run without revisiting any stored outcomes."""
        added = StoredRuns.read(self.experiment, listing).folders
        for folder in added:
            cached = self._by_environment.get(folder.environment)
            if cached is not None:
                cached.include(folder.run, self.records(folder))
        self.folders += added


def stored_runs(
    experiment: str,
    *,
    directory: Path | str | None = None,
    storages: Sequence[Storage] = (),
) -> StoredRuns:
    """The experiment's eval runs in this computer's eval folder and `storages`."""
    base = Path(directory) if directory is not None else default_root()
    places = {store_identity(each): each for each in (DirectoryStorage(base), *storages)}
    return StoredRuns.read(experiment, *(RunListing.read(place) for place in places.values()))


def _added(
    tournament: Benchmark | RoundRobin,
    checkpoints: tuple[CheckpointRef, ...],
    enter: Sequence[Player],
) -> TournamentRun:
    if isinstance(tournament, Benchmark) and enter:
        raise EtudeError("benchmark_holds_checkpoints_not_entrants", 422)
    if isinstance(tournament, RoundRobin) and checkpoints:
        raise EtudeError("round_robin_holds_entrants_not_checkpoints", 422)
    return TournamentRun(tournament=tournament, checkpoints=checkpoints, entrants=tuple(enter))


@dataclass(frozen=True)
class _Called:
    """What a definition calls for with what is given, and what its hold records."""

    played: Played
    # The definition held, with what its relative seats found among the lines that no
    # stored eval run recorded.
    recorded: TournamentRun


def _called(
    added: TournamentRun,
    *,
    experiment: str,
    on_the_go: bool,
    lines: Sequence[Line],
    runs: StoredRuns | None,
    wanted_only: bool = False,
) -> _Called:
    """Each match the tournament calls for with what `added` adds, by whether an eval run
    of the experiment in its environment delivered it or failed it; and `added` with what
    its relative seats found among `lines`, for the hold to record.

    On the go, nothing is read and a seating of fixed players is left to batch:
    it is not the checkpoint's. `wanted_only` calls for what `added` defines
    alone, still refusing a definition the stored eval runs conflict with.
    """
    held = runs.tournaments.get(added.tournament.name, []) if runs is not None else []
    stored = (
        runs.environment_results(added.tournament.environment.identity)
        if runs is not None
        else _EnvironmentResults()
    )
    tournament = assemble([*held, added])
    known = {_found(each) for each in tournament.seated}
    if wanted_only:
        tournament = assemble([added]).model_copy(update={"seated": tournament.seated})
    tournament, _ = tournament.resolve(lines, experiment=experiment)
    found = tuple(each for each in tournament.seated if _found(each) not in known)
    # Two seatings may share a match; it is played once.
    matches = (
        each.match
        for each in tournament.schedule()
        if not on_the_go or each.checkpoint is not None or not added.checkpoints
    )
    return _Called(
        played=stored.plan(matches),
        recorded=added.model_copy(update={"seated": (*added.seated, *found)}),
    )


def _found(seated: Seated) -> tuple[str, str, tuple[tuple[tuple[str | None, ...], int], ...]]:
    """What a `Seated` plays, by key: equal for one found again at another file."""
    pairings = tuple(
        (
            tuple(None if ref is None else str(ref.key) for ref in each.seats)
            + tuple(f"{key}:{ref.key}" for key, ref in sorted(each.resolved.items())),
            each.games,
        )
        for each in seated.pairings
    )
    return seated.seating, str(seated.checkpoint), pairings


def _record_tournament(root: Path, added: TournamentRun) -> None:
    """A resumed tournament must have been held with the same definition."""
    path = root / TOURNAMENT_FILE
    if not path.is_file():
        DirectoryStorage(root).put(TOURNAMENT_FILE, added.model_dump_json().encode())
    elif _resumed(TournamentRun.model_validate_json(path.read_bytes())) != _resumed(added):
        raise EtudeError("eval_run_tournament_conflict", 409)


def _resumed(value: object) -> JsonValue:
    """Compare a hold without checkpoint locations, including leaves in author trees.

    Keep artifact fingerprints and author data: relocation changes only where
    checkpoint bytes are found, never the contents or the requested game.
    """
    if isinstance(value, CheckpointRef):
        return _JSON.validate_python(value.model_dump(mode="json", exclude={"artifact": {"uri"}}))
    if isinstance(value, Composition):
        return {
            "kind": value.kind,
            "type": value.type,
            "fields": _map_fields(value.fields, _resumed),
        }
    if isinstance(value, BaseModel):
        return {name: _resumed(getattr(value, name)) for name in type(value).model_fields}
    if isinstance(value, dict):
        return {key: _resumed(each) for key, each in value.items()}
    if isinstance(value, (tuple, list)):
        return [_resumed(each) for each in value]
    return _JSON.validate_python(value)


@contextmanager
def _held(db: duckdb.DuckDBPyConnection, tournament: str) -> Iterator[None]:
    """Temp table `_held` (run, match) of each scheduled match held.

    Each scheduled match counts once, from whichever eval run of the
    tournament's environment recorded it last (`matches.newest`).
    Raises the conflict `statsdb` found among the tournament's eval runs, if any.
    """
    found = db.execute(
        "select conflict from tournaments where tournament = ?", [tournament]
    ).fetchone()
    if found is None:
        raise EtudeError("tournament_not_found", 404)
    if found[0] is not None:
        raise EtudeError(found[0], 409) from ValueError(tournament)
    db.execute(
        "create or replace temp table _held as"
        " select m.run, m.match from matches m join runs r using (run)"
        " where r.environment = (select environment from tournaments where tournament = $1)"
        " and m.newest = 1"
        " and m.match in (select match from schedule where tournament = $1)",
        [tournament],
    )
    try:
        yield
    finally:
        db.execute("drop table _held")


class ScorePoint(Record):
    """A seating's value for one held checkpoint, and where its training run stood when it was saved."""

    # Its key (`etude.eval.records.CheckpointId`), encoded.
    checkpoint: str
    # What the checkpoint's players are called: the latest name its seats give, the least of
    # several players'. A benchmark's held seat names it for its checkpoint file.
    name: str
    # None for a checkpoint no training run under the source recorded.
    ordinal: int | None
    # Where each of its training run's clocks stood when it was saved; empty for no run's.
    at: dict[str, float]
    value: float
    # A 95% interval resampling whole matches; None with fewer than two.
    interval: tuple[float, float] | None
    rows: int
    matches: int


class Scores(Record):
    """One seating of a benchmark over one training run's held checkpoints, in training order.

    Checkpoints no training run recorded follow, by name with numbers in order.
    """

    seating: str
    # The training run's UID or historical address; None without a known producer.
    run: str | None
    experiment: str | None
    points: tuple[ScorePoint, ...]


def scores(
    db: duckdb.DuckDBPyConnection,
    benchmark: str,
    *,
    table: str,
    value: str,
    per: str | None = None,
    where: str | None = None,
) -> list[Scores]:
    """Each seating's first player on `table`'s `value`, per held checkpoint, as `compare`
    measures it.

    Only the first player's (seat 0's) rows of the benchmark's scheduled
    matches count, so a seating of a checkpoint against itself reads alike,
    and a relative seat's checkpoint is no point of its own. A seating whose
    seat found several checkpoints for one held, such as each line of a
    job, counts all of their matches in that point.
    `per` and `where` are as in `etude.eval.query.compare`.
    """
    for name in (table, value, *([per] if per else [])):
        if not IDENTIFIER.match(name):
            raise EtudeError("column_name_refused", 422) from ValueError(name)
    if table in ETUDE_TABLES:
        raise EtudeError("scores_need_an_author_table", 422)
    with _held(db, benchmark):
        found = db.execute(
            f"""
            with r as (
                select run, match, cast("{value}" as DOUBLE) as _value,
                    cast({f'"{per}"' if per else 1} as DOUBLE) as _per
                from "{table}"
                where seat = 0 and "{value}" is not null and ({where or "true"})
            ),
            named as (
                select checkpoint, artifact, min(name) as name
                from players where checkpoint is not null group by checkpoint, artifact
            )
            select s.seating, t.run, t.experiment, s.checkpoint, coalesce(n.name, s.checkpoint), t.ordinal, t."at",
                r.match, sum(r._value), sum(r._per), count(*)
            from r join _held using (run, match)
            join schedule s on s.tournament = ? and s.match = r.match
            left join seats h on h.run = r.run and h.match = r.match and h.seat = 0
            left join players p on p.player = h.player and p.checkpoint = s.checkpoint
            left join named n on n.checkpoint = s.checkpoint and n.artifact = p.artifact
            left join kept.checkpoint_producers t on t.checkpoint = s.checkpoint and t.artifact = p.artifact
            where s.checkpoint is not null
            group by s.seating, t.run, t.experiment, s.checkpoint, n.name, t.ordinal, t."at",
                r.match
            """,
            [benchmark],
        ).fetchall()
    # Per point, where its checkpoint stood: each match's totals and rows, its resampling unit.
    units: dict[_Point, dict[str, tuple[float, float, int]]] = {}
    for seating, run, experiment, checkpoint, name, ordinal, at, match, *sums in found:
        point = _Point(seating, run, experiment, checkpoint, name, ordinal, at)
        total, per_total, rows = sums
        units.setdefault(point, {})[match] = (float(total), float(per_total), int(rows))
    curves: dict[tuple[str, str | None, str | None], list[ScorePoint]] = {}
    for point, totals in units.items():
        [estimated] = estimate(
            list(totals),
            [[total] for total, _, _ in totals.values()],
            [[opportunities] for _, opportunities, _ in totals.values()],
        )
        if estimated is None:
            continue
        curves.setdefault((point.seating, point.run, point.experiment), []).append(
            ScorePoint(
                checkpoint=point.checkpoint,
                name=point.name,
                ordinal=point.ordinal,
                at=json.loads(point.at) if point.at else {},
                value=estimated.value,
                interval=estimated.interval,
                rows=sum(rows for *_, rows in totals.values()),
                matches=len(totals),
            )
        )
    return [
        Scores(
            seating=seating,
            run=run,
            experiment=experiment,
            points=tuple(sorted(points, key=_training_order)),
        )
        for (seating, run, experiment), points in sorted(
            curves.items(), key=lambda item: tuple("" if v is None else v for v in item[0])
        )
    ]


@dataclass(frozen=True)
class _Point:
    """A score point's identity: its seating and checkpoint, and where that checkpoint stood."""

    seating: str
    run: str | None
    experiment: str | None
    checkpoint: str
    name: str
    ordinal: int | None
    # The training checkpoint's `at` as stored JSON, decoded once per point.
    at: str | None


def _training_order(point: ScorePoint) -> tuple[bool, int, list[str | int], str]:
    # Digit runs compare as numbers, so `updates-900` comes before `updates-1000`.
    named = [int(part) if part.isdigit() else part for part in re.split(r"(\d+)", point.name)]
    return point.ordinal is None, point.ordinal or 0, named, point.checkpoint
