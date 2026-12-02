"""Querying an experiment's eval runs: `statsdb` opens its database; `compare` asks one question.

`statsdb` gives one table per author table, holding the rows of every eval
run of the experiment (each match's rows from its winning sealed block),
beside Etude's own tables:

| table | columns |
|---|---|
| `runs` | run (UID or historical address), name, experiment, environment (identity), environment_name, environment_config, tournament, state (`finished`, `failed` or `stopped` from the current `outcome.json`; null while results are partial) |
| `players` | player (its key, encoded), name (the latest its seats give), names (every one, the latest first), kind (`model`, `composition` or `code`), checkpoint (its key), artifact (digest), uri, config, seated_at, lines, and `config.KEY` per scalar config key |
| `matches` | run, match, config, games, seed, state, retry, error, wall_ms, execution (result provenance), newest (of the match's done records in its environment, 1 for the latest recorded, the one that counts; null for a failure) |
| `seats` | run, match, seat, player, name (what the record calls it), the version that played: commit, source (digest), checkpoint (key), artifact (digest), at (where its checkpoint stood) and line (its learner) |
| `groups` | run, match, group, seat |
| `tournaments` | tournament, format (`benchmark` or `round_robin`), environment, conflict |
| `schedule` | tournament, match, seating, checkpoint (its key, the one held) and the seating's tags of a benchmark's match; no checkpoint for a seating of fixed players |
| `training_checkpoints` | run, experiment, ordinal, checkpoint (its key, `EXPERIMENT/RUN/checkpoints/NAME`), artifact (digest), wall_ms, at (where each of its run's clocks stood) |
| `blobs` | run, match (none for a converted run's other files), sha256, size_bytes |
| ROLLUP (one per `etude.eval.records.Rollup`) | run, the rollup's `by` columns, rows, and its `sums` |

A tournament is assembled from the experiment's eval runs naming it in their
`tournament.json`. `schedule` holds every match it calls for, held or not.
When its eval runs disagree, `conflict` names how (`tournament_conflict`,
`seating_conflict`) and it has no schedule.
`training_checkpoints` holds each producer's retained checkpoint versions,
including distinct checkpoints that share an ordinal. A model joins to where
its run's clocks stood by checkpoint key and artifact digest when those name
one producer. A seat may say where its checkpoint stood itself
(`etude.eval.records.CheckpointRef.at`): `players.seated_at` lists every distinct
`at` match records give it, the latest record's first, and `players.lines` every
learner they say it belongs to (`CheckpointRef.line`), and `players.names` every
name, the same way. A match counts once per environment whichever version
played it: the latest done record holding it, `matches.newest = 1`
(`seats.commit` tells which version that was).

The database is a DuckDB file under `ETUDE_HOME/statsdb`, one per experiment
and store, derived from the store and never the authority. Opening it lists
the store once. An eval run's sealed blocks (`etude.eval.block`) and tournament
files are read once.
Checkpoint descriptors and the current outcome follow the listing's file versions.
A block costs one read of its index and one of each table and rollup. Its blobs are read only by
`read_blobs`. Within one run, success wins over failure, then the greater
portable block name wins. The match record, seats, blobs, tables and rollups
all follow that choice. Rollups add and remove only the affected partials.
An eval run still kept a file per match raises `eval_run_not_converted`. The
summary tables (`runs`, `players`, `tournaments`, `schedule`) are rebuilt from what the
database holds whenever something arrives. Etude's bookkeeping lives in the
`kept` schema, out of `show tables`.

`compare` sets a subject against each opponent and against all of them. The
subject of a `seat` row is its seat's player; of a `group` row, the group's
players. Opponents are the other seats' players, or the match's other groups
except `all`.

`estimate` gives many ratios of totals over the same resampling units, such as
matches, each with an interval from one shared bootstrap; `compare` and the
tournament's `scores` use it.

Table files published etude-sdk wrote name the seat `player`; such a file has
no `seat` column, since every file written since has one, and its `player`
reads as `seat`. Results from different environments are never pooled.
"""

from __future__ import annotations

import hashlib
import itertools
import json
import os
import shutil
import tempfile
import threading
import time
import warnings
from collections import defaultdict
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager
from contextvars import copy_context
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, NamedTuple

import numpy as np
import numpy.typing as npt
from pydantic import JsonValue, TypeAdapter, ValidationError

from etude.cache import lock_file
from etude.carriage import CHECKPOINTS, EVAL_BLOCK_INDEX, EVAL_BLOCK_PACK, EVAL_BLOCKS
from etude.checkpoints import CheckpointRecord
from etude.errors import EtudeError
from etude.eval.block import (
    BLOCK_FILE,
    Block,
    file_key,
    partial_totals,
    per_file,
    quote,
    refuse_unconverted,
    stage,
)
from etude.eval.match import KIND
from etude.eval.records import (
    ADDED,
    COLUMN_TYPES,
    IDENTIFIER,
    ROLLUP_ROWS,
    TOURNAMENT_FILE,
    Benchmark,
    ColumnType,
    Environment,
    Player,
    Rollup,
    Scheduled,
    TournamentRun,
    as_config,
    assemble,
    outcomes,
    player_checkpoint,
)
from etude.eval.run import ETUDE_TABLES
from etude.home import home
from etude.identity import SAFE_NAME
from etude.records import Digest, Record, RunRecord
from etude.run import (
    _OUTCOME_FILES,
    RunListing,
    _eval_attempt_numbers,
    _EvalAllocation,
    _evaluation_outcome,
    as_storage,
    run_key,
)
from etude.storage import DirectoryStorage, Storage, default_root, store_identity

__all__ = ("statsdb", "read_blobs", "estimate", "compare", "Estimate", "Comparison")


if TYPE_CHECKING:
    import duckdb
    from _typeshed import SupportsRichComparison

REPLICATES = 2000
# Blobs this close together in a pack are read in one range: a member's header lies between.
ADJACENT_BYTES = 1024
SEED = 0
# Floats of bootstrap weights `_weights` keeps across calls: 256 MiB.
WEIGHTS_KEPT = 2**25
# Column types `compare` can take as a value.
NUMERIC = ("BOOLEAN", "BIGINT", "DOUBLE")
# Keys and coordinates of an author table's rows: never a value.
KEYS = ("seat", "group", "game", "run", "match")
# A kept database of another schema is deleted and read again from its store.
SCHEMA = 20
# New blocks ingested per transaction and checkpoint during catch-up.
_CATCH_UP_CHUNK = 64
# Bounded object fetch pool, inside botocore's default 10-connection pool.
_FETCH_WORKERS = 8

# How a match's records order, newest first: by when each was recorded, then by run identity.
# `matches.newest` ranks done records so; `etude.eval.tournament.played` orders runs alike.
_NEWEST_FIRST = "m.wall_ms desc, m.run desc"

_ENVIRONMENT_FILE = "environment.json"
# mypy reports this alias as an arg-type error or not depending on its cache; pydantic accepts it.
_PLAYER: TypeAdapter[Player] = TypeAdapter(Player)  # type: ignore[arg-type, unused-ignore]


def statsdb(
    experiment: str,
    store: Storage | Path | str | None = None,
    *,
    rebuild: bool = False,
    rollups: Sequence[Rollup] = (),
) -> duckdb.DuckDBPyConnection:
    """The experiment's database of its eval runs, caught up with `store` as it opens.

    `store` is a directory or bucket searched at any depth; by default, where
    runs are written on this computer. Readers share a read-only snapshot.
    Catch-up publishes a new snapshot when readers hold the current one.
    `rebuild` reads everything again before replacing the kept file.

    `rollups` are held from now on beside those blocks bring: a block that
    lacks one has its partial totals summed once from its tables and kept
    here, never written to the store. A name held with another definition
    raises `rollup_conflict`.
    """
    return _open_statsdb(experiment, store, rebuild=rebuild, rollups=rollups)


def _open_statsdb(
    experiment: str,
    store: Storage | Path | str | RunListing | None,
    *,
    rebuild: bool = False,
    rollups: Sequence[Rollup] = (),
    extra_experiments: Sequence[str] = (),
    cache_suffix: str = "",
) -> duckdb.DuckDBPyConnection:
    """Open a read-only snapshot, ingesting new files from this listing when needed."""
    if not SAFE_NAME.match(experiment):
        raise EtudeError("unsafe_run_or_experiment_name", 422)
    allowed = frozenset((experiment, *extra_experiments))
    listing = (
        store
        if isinstance(store, RunListing)
        else RunListing.read(as_storage(default_root() if store is None else store))
    )
    path = _kept_path(experiment, listing.storage, suffix=cache_suffix)
    # Load DuckDB only when opening an evaluation database.
    import duckdb  # noqa: PLC0415

    def current() -> duckdb.DuckDBPyConnection | None:
        if rebuild or not path.exists():
            return None
        db = duckdb.connect(path.resolve(), read_only=True)
        try:
            if not _needs_catch_up(db, allowed, listing, rollups):
                return db
        except BaseException:
            db.close()
            raise
        db.close()
        return None

    try:
        if (db := current()) is not None:
            return db
    except (duckdb.IOException, duckdb.ConnectionException):
        # A writer may be updating in place or retiring the resolved generation.
        pass
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    with lock_file(path.with_suffix(".lock")):
        try:
            if (db := current()) is not None:
                return db
        except (duckdb.IOException, duckdb.ConnectionException) as locked:
            raise EtudeError("statsdb_in_use", 409) from locked
        _write_catch_up(path, experiment, allowed, listing, rollups, rebuild=rebuild)
        return duckdb.connect(path.resolve(), read_only=True)


def _publish_generation(path: Path, populate: Callable[[Path], None]) -> Path:
    """Populate a fresh generation beside `path` and publish it atomically via symlink."""
    generation = path.with_name(f"{path.stem}.g{time.time_ns()}.{os.getpid()}.duckdb")
    link = path.with_suffix(".link")
    try:
        populate(generation)
        link.unlink(missing_ok=True)
        link.symlink_to(generation.name)
        link.replace(path)
    except BaseException:
        link.unlink(missing_ok=True)
        generation.unlink(missing_ok=True)
        Path(f"{generation}.wal").unlink(missing_ok=True)
        raise
    return generation


def _write_catch_up(
    path: Path,
    experiment: str,
    allowed: frozenset[str],
    listing: RunListing,
    rollups: Sequence[Rollup],
    *,
    rebuild: bool,
) -> None:
    """Catch `path` up in place when uncontested, or publish a new generation when readers hold it."""
    # Load DuckDB when opening the evaluation query database.
    import duckdb  # noqa: PLC0415

    def can_keep(db: duckdb.DuckDBPyConnection) -> bool:
        nonlocal rollups
        if _schema(db) != SCHEMA:
            return False
        if not _bindings_changed(db, allowed, listing):
            return True
        # The source supplies the rows. Rollups requested by a reader live here.
        rollups = (
            *(
                Rollup.model_validate_json(raw)
                for (raw,) in db.execute("select rollup from kept.rollups").fetchall()
            ),
            *rollups,
        )
        return False

    current = path.resolve() if path.exists() else None
    if not rebuild and current is None:
        # Cold start: publish an empty-schema generation under `.lock` so in-place
        # catch-up below preserves committed chunks across an interrupt.
        def seed_empty(target: Path) -> None:
            with closing(duckdb.connect(target)) as writer:
                _ensure_schema(writer, experiment, listing.storage, rollups, summarize=True)

        current = _publish_generation(path, seed_empty).resolve()
    if not rebuild and current is not None:
        try:
            db = duckdb.connect(current)
        except (duckdb.IOException, duckdb.ConnectionException):
            db = None
        if db is not None:
            try:
                rebuild = not can_keep(db)
                if not rebuild:
                    _catch_up(db, experiment, allowed, listing, rollups, per_chunk_summaries=True)
                    _sweep_stale_generations(path, current)
                    return
            finally:
                db.close()

    # DuckDB shares connections by realpath in one process. A distinct file
    # lets old readers keep their snapshot while new readers open the new one.
    old_generation = current if path.is_symlink() else None

    def build_generation(target: Path) -> None:
        if current is not None and not rebuild:
            try:
                with closing(duckdb.connect(current, read_only=True)) as reader:
                    if can_keep(reader):
                        shutil.copy2(current, target)
                        wal = Path(f"{current}.wal")
                        if wal.exists():
                            shutil.copy2(wal, Path(f"{target}.wal"))
            except (duckdb.IOException, duckdb.ConnectionException) as locked:
                raise EtudeError("statsdb_in_use", 409) from locked
        with closing(duckdb.connect(target)) as writer:
            _catch_up(writer, experiment, allowed, listing, rollups, per_chunk_summaries=False)
            writer.execute("checkpoint")

    generation = _publish_generation(path, build_generation)
    if old_generation is not None:
        old_generation.unlink(missing_ok=True)
        Path(f"{old_generation}.wal").unlink(missing_ok=True)
    Path(f"{path}.wal").unlink(missing_ok=True)
    _sweep_stale_generations(path, generation.resolve())


def _sweep_stale_generations(path: Path, keep: Path | None, *, min_age_s: float = 60.0) -> None:
    """Remove orphaned generation snapshots left behind by crashed writers."""
    cutoff = time.time() - min_age_s
    for candidate in path.parent.glob(f"{path.stem}.g*.duckdb"):
        if keep is not None and candidate.resolve() == keep:
            continue
        try:
            if candidate.stat().st_mtime > cutoff:
                continue
        except FileNotFoundError:
            continue
        candidate.unlink(missing_ok=True)
        Path(f"{candidate}.wal").unlink(missing_ok=True)


@dataclass(frozen=True)
class _RunFolder:
    run: str
    experiment: str


@dataclass(frozen=True)
class _FolderBinding:
    owner: _RunFolder
    version: str | None
    attempt_number: int
    members: tuple[str, ...] | None

    @property
    def allocation(self) -> _EvalAllocation:
        return _EvalAllocation(self.owner.run, self.attempt_number, self.members)

    @classmethod
    def read(cls, db: duckdb.DuckDBPyConnection) -> dict[str, _FolderBinding]:
        return {
            folder: cls(
                _RunFolder(run, experiment),
                version,
                number,
                tuple(members) if members is not None else None,
            )
            for folder, run, experiment, version, number, members in db.execute(
                "select folder, run, experiment, version, attempt_number, members"
                " from kept.declarations"
            ).fetchall()
        }

    @classmethod
    def from_record(cls, record: RunRecord, version: str | None) -> _FolderBinding:
        return cls(
            _RunFolder(run_key(record), record.experiment),
            version,
            record.attempt_number,
            record.members,
        )


@dataclass(frozen=True)
class _RunDeclaration:
    name: str
    kind: str | None


@dataclass(frozen=True)
class _ListedFile:
    key: str
    version: str | None


@dataclass(frozen=True)
class _OutcomeFiles:
    attempt_number: int
    candidates: tuple[_ListedFile, ...]

    @property
    def version(self) -> str:
        return json.dumps([self.attempt_number, [(f.key, f.version) for f in self.candidates]])


@dataclass
class _Ingested:
    """The run declarations and object names already represented in one database."""

    declarations: dict[str, _FolderBinding]
    runs: dict[str, _RunDeclaration]
    environments: set[str]
    seen: dict[str, set[str]]
    outcomes: dict[str, str]
    checkpoints: dict[str, str | None]
    packs: dict[tuple[str, str], str]

    @classmethod
    def read(cls, db: duckdb.DuckDBPyConnection) -> _Ingested:
        seen: dict[str, set[str]] = defaultdict(set)
        for run, name in db.execute("select run, name from kept.seen").fetchall():
            seen[run].add(name)
        runs = db.execute("select run, name, kind, outcome_version from kept.runs").fetchall()
        return cls(
            declarations=_FolderBinding.read(db),
            runs={run: _RunDeclaration(name, kind) for run, name, kind, _ in runs},
            environments={
                run for (run,) in db.execute("select run from kept.environments").fetchall()
            },
            seen=seen,
            outcomes={run: version for run, _, _, version in runs if version is not None},
            checkpoints=dict(db.execute("select key, version from kept.checkpoints").fetchall()),
            packs={
                (run, block): key
                for run, block, key in db.execute(
                    "select run, block, key from kept.packs"
                ).fetchall()
            },
        )


def _declaration_versions(listing: RunListing) -> dict[str, str | None]:
    return {
        folder: listing.objects[key]
        for folders in listing.folders.values()
        for folder in folders
        if (key := folder + "run.json") in listing.objects
    }


def _bindings_changed(
    db: duckdb.DuckDBPyConnection, allowed: frozenset[str], listing: RunListing
) -> bool:
    """Discard a projection when a folder is reused or the run's last copy leaves."""
    kept = _FolderBinding.read(db)
    versions = _declaration_versions(listing)
    removed = {
        binding.owner
        for folder, binding in kept.items()
        if folder not in versions
        and binding.members is None
        and binding.owner.experiment in allowed
    }
    for folder, version in versions.items():
        prior = kept.get(folder)
        binding: _FolderBinding | None
        if prior is not None and prior.version == version:
            binding = prior
        elif prior is not None or removed:
            record = listing.declaration(folder)
            binding = _FolderBinding.from_record(record, version) if record is not None else None
            if prior is not None and (
                binding is None
                or binding.owner != prior.owner
                or (binding.members is None) != (prior.members is None)
            ):
                return True
        else:
            continue
        if binding is not None and binding.members is None:
            removed.discard(binding.owner)
    return bool(removed)


def _new_files(kept: _Ingested, run: str, names: Iterable[str]) -> Iterator[str]:
    if kept.runs[run].kind == KIND:
        return (name for name in names if name not in _OUTCOME_FILES and name not in kept.seen[run])
    # Older eval declarations could lack a kind. Refuse per-match layouts there too.
    return (name for name in names if per_file(name))


@dataclass
class _SnapshotFiles:
    outcomes: dict[str, _OutcomeFiles] = field(default_factory=dict)
    checkpoints: dict[str, tuple[_RunFolder, str | None]] = field(default_factory=dict)
    located: dict[_RunFolder, dict[str, str]] = field(default_factory=dict)
    packs: dict[tuple[str, str], str] = field(default_factory=dict)

    def outcome_changes(self, kept: Mapping[str, str]) -> Iterator[str]:
        yield from kept.keys() - self.outcomes.keys()
        for run, files in self.outcomes.items():
            if files.version != kept.get(run):
                yield run

    def checkpoint_changes(self, kept: Mapping[str, str | None]) -> Iterator[str]:
        yield from kept.keys() - self.checkpoints.keys()
        for key, (_, version) in self.checkpoints.items():
            if key not in kept or kept[key] != version:
                yield key

    @classmethod
    def read(cls, listing: RunListing, allowed: frozenset[str], kept: _Ingested) -> _SnapshotFiles:
        """Read the mutable file inventory without fetching any bytes."""
        found = cls()
        allocations: dict[str, _EvalAllocation] = {}
        folders_by_run: dict[_RunFolder, list[str]] = defaultdict(list)
        for folder in sorted(_declaration_versions(listing)):
            binding = kept.declarations.get(folder)
            if binding is None or binding.owner.experiment not in allowed:
                continue
            owner = binding.owner
            if binding.members is not None:
                allocations[folder] = binding.allocation
            elif kept.runs[owner.run].kind == KIND:
                allocations[folder] = binding.allocation
                if owner.run in kept.environments:
                    folders_by_run[owner].append(folder)
            else:
                for name in listing.names_in(folder):
                    directory, _, leaf = name.partition("/")
                    if directory == CHECKPOINTS and "/" not in leaf and leaf.endswith(".json"):
                        key = folder + name
                        found.checkpoints[key] = owner, listing.objects[key]
        attempts = _eval_attempt_numbers(allocations)
        for owner, folders in folders_by_run.items():
            files = found.located[owner] = _located(listing, folders)
            for name in files:
                if (block := BLOCK_FILE.match(name)) and (
                    pack := file_key(block[1], EVAL_BLOCK_PACK)
                ) in files:
                    found.packs[owner.run, block[1]] = files[pack] + pack
            candidates = tuple(
                _ListedFile(key, listing.objects[key])
                for name in _OUTCOME_FILES
                for folder in folders
                if (key := folder + name) in listing.objects
            )
            if candidates:
                found.outcomes[owner.run] = _OutcomeFiles(attempts[owner.run], candidates)
        return found


def _needs_catch_up(
    db: duckdb.DuckDBPyConnection,
    allowed: frozenset[str],
    listing: RunListing,
    rollups: Sequence[Rollup],
) -> bool:
    """Whether the listing or requested rollups contain anything new for this database."""
    if _schema(db) != SCHEMA:
        return True
    if rollups:
        held_rollups = dict(db.execute("select name, digest from kept.rollups").fetchall())
        if any(held_rollups.get(rollup.name) != rollup.digest for rollup in rollups):
            return True
    kept = _Ingested.read(db)
    versions = _declaration_versions(listing)
    if versions.keys() != kept.declarations.keys() or any(
        kept.declarations[folder].version != version for folder, version in versions.items()
    ):
        return True
    for folder, binding in kept.declarations.items():
        if binding.members is not None or binding.owner.experiment not in allowed:
            continue
        run = binding.owner.run
        if kept.runs[run].kind == KIND and run not in kept.environments:
            if folder + _ENVIRONMENT_FILE in listing.objects:
                return True
            continue
        if next(_new_files(kept, run, listing.names_in(folder)), None) is not None:
            return True
    files = _SnapshotFiles.read(listing, allowed, kept)
    if (
        next(files.outcome_changes(kept.outcomes), None) is not None
        or next(files.checkpoint_changes(kept.checkpoints), None) is not None
        or files.packs != kept.packs
    ):
        return True
    return (
        db.execute(
            "select 1 from kept.rollups r cross join kept.blocks b"
            " anti join kept.summed s on s.name = r.name and s.run = b.run and s.block = b.block"
            " limit 1"
        ).fetchone()
        is not None
    )


def _kept_path(experiment: str, storage: Storage, *, suffix: str = "") -> Path:
    store = hashlib.sha256(store_identity(storage).encode()).hexdigest()[:16]
    tail = f".{suffix}" if suffix else ""
    return home() / "statsdb" / f"{experiment}.{store}{tail}.duckdb"


def _schema(db: duckdb.DuckDBPyConnection) -> int | None:
    if not _exists(db, "kept", "statsdb"):
        return None
    version = db.execute("select schema from kept.statsdb").fetchone()
    return None if version is None else int(version[0])


def _create(db: duckdb.DuckDBPyConnection, experiment: str, storage: Storage) -> None:
    db.execute("create schema kept")
    db.execute("create table kept.statsdb (schema BIGINT, experiment VARCHAR, store VARCHAR)")
    db.execute("insert into kept.statsdb values (?, ?, ?)", [SCHEMA, experiment, storage.name])
    # Each folder's experiment is retained separately: the same run name can
    # occur in several experiments, and copied folders may sit at any depth.
    db.execute(
        "create table kept.declarations (folder VARCHAR PRIMARY KEY, run VARCHAR, experiment VARCHAR,"
        " version VARCHAR, attempt_number BIGINT, members VARCHAR[])"
    )
    db.execute(
        "create table kept.runs (run VARCHAR PRIMARY KEY, name VARCHAR, experiment VARCHAR,"
        " kind VARCHAR, state VARCHAR, outcome_version VARCHAR)"
    )
    # Files of the experiment's runs already read, by run and name within its folder.
    db.execute("create table kept.seen (run VARCHAR, name VARCHAR)")
    db.execute("create table kept.environments (run VARCHAR, environment JSON)")
    db.execute("create table kept.tournament_runs (run VARCHAR, held JSON)")
    # The portable player records of the winning seats.
    db.execute(
        "create table kept.players (run VARCHAR, match VARCHAR, seat BIGINT,"
        " player VARCHAR, name VARCHAR, player_json JSON)"
    )
    db.execute(
        "create table kept.match_blocks (run VARCHAR, match VARCHAR, block VARCHAR, rank VARCHAR)"
    )
    db.execute("create index match_blocks_identity on kept.match_blocks(run, match)")
    # Each blob's span belongs to its seal. The listing supplies the current pack key.
    db.execute(
        "create table kept.blobs (run VARCHAR, sha256 VARCHAR, block VARCHAR, start BIGINT,"
        " size_bytes BIGINT)"
    )
    db.execute("create table kept.packs (run VARCHAR, block VARCHAR, key VARCHAR)")
    # Per-file names of eval runs a converted block holds.
    db.execute("create table kept.replaced (run VARCHAR, name VARCHAR)")
    # Each rollup held, by name and the digest of its definition; its per-match
    # partial totals are `kept.NAME`.
    db.execute("create table kept.rollups (name VARCHAR, digest VARCHAR, rollup JSON)")
    # Each block read, without its blobs and replaced names, to sum a rollup it lacks.
    db.execute("create table kept.blocks (run VARCHAR, block VARCHAR, held JSON)")
    # The blocks whose partial totals of each rollup are added, from the block or its tables.
    db.execute("create table kept.summed (name VARCHAR, run VARCHAR, block VARCHAR)")
    db.execute("create table blobs (run VARCHAR, match VARCHAR, sha256 VARCHAR, size_bytes BIGINT)")
    db.execute(
        "create table matches (run VARCHAR, match VARCHAR, config JSON, games BIGINT,"
        " seed BIGINT, state VARCHAR, retry BOOLEAN, error VARCHAR, wall_ms BIGINT, execution JSON,"
        " newest BIGINT)"
    )
    # DuckDB keeps deleted unique keys until commit; reconciliation deletes and
    # inserts in one transaction.
    db.execute("create index matches_identity on matches(run, match)")
    db.execute(
        "create table seats (run VARCHAR, match VARCHAR, seat BIGINT, player VARCHAR,"
        ' name VARCHAR, commit VARCHAR, source VARCHAR, "at" JSON, line VARCHAR,'
        " checkpoint VARCHAR, artifact VARCHAR)"
    )
    db.execute('create table "groups" (run VARCHAR, match VARCHAR, "group" VARCHAR, seat BIGINT)')
    db.execute(
        "create table kept.checkpoints (key VARCHAR, version VARCHAR, run VARCHAR, experiment VARCHAR,"
        ' ordinal BIGINT, checkpoint VARCHAR, artifact VARCHAR, wall_ms BIGINT, "at" JSON)'
    )
    db.execute(
        'create view training_checkpoints as select run, experiment, ordinal, checkpoint, artifact, wall_ms, "at"'
        " from kept.checkpoints qualify row_number() over (partition by run, checkpoint, artifact"
        ' order by ordinal desc, wall_ms desc nulls last, "at" desc, key) = 1'
    )
    db.execute(
        'create view kept.checkpoint_producers as select checkpoint, artifact, run, experiment, ordinal, "at"'
        " from training_checkpoints where artifact is not null"
        " qualify count(*) over (partition by checkpoint, artifact) = 1"
    )


@dataclass
class _EvalSlice:
    """One chunk's portion of an eval run's newly arrived files."""

    run: str
    name: str
    experiment: str
    located: Mapping[str, str]
    blocks: list[tuple[str, str]]
    seen: list[str]
    tournament_key: str | None = None
    old: list[str] = field(default_factory=list)


@dataclass
class _Chunk:
    """Work committed and checkpointed in one catch-up transaction."""

    declarations: list[tuple[str, _FolderBinding]] = field(default_factory=list)
    runs: list[tuple[_RunFolder, _RunDeclaration]] = field(default_factory=list)
    environments: list[tuple[str, str]] = field(default_factory=list)
    evals: list[_EvalSlice] = field(default_factory=list)
    weight: int = 0

    def has_work(self) -> bool:
        return bool(self.declarations or self.runs or self.environments or self.evals)


def _map_pool[T, R](
    pool: ThreadPoolExecutor | None,
    fn: Callable[[T], R],
    items: Sequence[T],
) -> list[R]:
    """Apply `fn` to `items`, concurrently on `pool` with contextvars when more than one item."""
    if not items:
        return []
    if pool is None or len(items) == 1:
        return [fn(item) for item in items]
    futures = [pool.submit(copy_context().run, fn, item) for item in items]
    try:
        return [future.result() for future in futures]
    except BaseException:
        for future in futures:
            future.cancel()
        raise


def _fetch_all(
    pool: ThreadPoolExecutor | None,
    storage: Storage,
    keys: Sequence[str],
) -> dict[str, bytes]:
    """Fetch distinct `keys` from `storage`, concurrently when `pool` is given."""
    unique = list(dict.fromkeys(keys))
    return dict(zip(unique, _map_pool(pool, storage.get, unique), strict=True))


def _fetch_files(
    pool: ThreadPoolExecutor | None,
    storage: Storage,
    targets: Sequence[tuple[str, Path]],
) -> None:
    """Copy each `(key, destination)` from `storage` to local disk, skipping existing files."""
    if isinstance(storage, DirectoryStorage):
        return
    pending: list[tuple[str, Path]] = []
    seen: set[Path] = set()
    for key, path in targets:
        if path in seen or path.exists():
            continue
        seen.add(path)
        pending.append((key, path))

    def write(target: tuple[str, Path]) -> None:
        key, path = target
        path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        path.write_bytes(storage.get(key))

    _map_pool(pool, write, pending)


@contextmanager
def _transaction(db: duckdb.DuckDBPyConnection, *, checkpoint: bool = False) -> Iterator[None]:
    """Run one DuckDB transaction with rollback on error and optional post-commit checkpoint."""
    db.execute("begin")
    try:
        yield
        db.execute("commit")
    except BaseException:
        db.execute("rollback")
        raise
    if checkpoint:
        db.execute("checkpoint")


def _located(listing: RunListing, folders: Sequence[str]) -> dict[str, str]:
    """Map each file name in a run's folders to its first containing folder."""
    located: dict[str, str] = {}
    for place in folders:
        for name in listing.names_in(place):
            located.setdefault(name, place)
    return located


def _pack_chunks[T](
    items: Sequence[T],
    chunk: _Chunk,
    flush: Callable[[_Chunk], None],
    append: Callable[[_Chunk, list[T], bool, bool], None],
) -> _Chunk:
    """Slice `items` across `_CATCH_UP_CHUNK`-bounded chunks, emitting once when empty."""
    if not items:
        append(chunk, [], True, True)
        chunk.weight += 1
        if chunk.weight >= _CATCH_UP_CHUNK:
            flush(chunk)
            return _Chunk()
        return chunk
    cursor = 0
    total = len(items)
    while cursor < total:
        room = max(1, _CATCH_UP_CHUNK - chunk.weight)
        end = min(total, cursor + room)
        piece = list(items[cursor:end])
        append(chunk, piece, cursor == 0, end == total)
        chunk.weight += len(piece)
        cursor = end
        if chunk.weight >= _CATCH_UP_CHUNK:
            flush(chunk)
            chunk = _Chunk()
    return chunk


def _ensure_schema(
    db: duckdb.DuckDBPyConnection,
    experiment: str,
    storage: Storage,
    rollups: Sequence[Rollup],
    *,
    summarize: bool,
) -> bool:
    """Create the database schema when absent and register requested rollups; return whether created."""
    if _schema(db) is None:
        with _transaction(db, checkpoint=True):
            _create(db, experiment, storage)
            for rollup in rollups:
                _hold(db, rollup)
            if summarize:
                _summaries(db)
        return True
    if rollups:
        held_rollups = dict(db.execute("select name, digest from kept.rollups").fetchall())
        if any(held_rollups.get(rollup.name) != rollup.digest for rollup in rollups):
            with _transaction(db):
                for rollup in rollups:
                    _hold(db, rollup)
    return False


def _catch_up(
    db: duckdb.DuckDBPyConnection,
    experiment: str,
    allowed: frozenset[str],
    listing: RunListing,
    rollups: Sequence[Rollup],
    *,
    per_chunk_summaries: bool = True,
) -> None:
    """Read what arrived in `storage` since the last open, in committed, checkpointed chunks.

    Each chunk fetches its objects concurrently before opening its DuckDB
    transaction, commits its rows and `kept.seen` names, and checkpoints the
    database so an interrupted catch-up resumes from the last committed chunk.
    In-place catch-up updates summary tables on every eval chunk so the database
    stays complete after each commit; private generations run `_summaries` once
    at the end before publishing. Taking in a block is a fixed number of
    statements however many matches and blobs it holds (`etude.eval.block.stage`).
    """
    storage = listing.storage
    created = _ensure_schema(db, experiment, storage, rollups, summarize=per_chunk_summaries)
    kept = _Ingested.read(db)
    eval_changed = False
    with _fetch_pool(storage) as pool:

        def flush(pending: _Chunk) -> None:
            nonlocal eval_changed
            if _flush_chunk(db, storage, pool, pending, summarize=per_chunk_summaries):
                eval_changed = True

        chunk = _Chunk()
        for batch in itertools.batched(sorted(listing.folders.items()), _CATCH_UP_CHUNK):
            _prefetch_declarations(pool, listing, batch, kept)
            matched_runs: dict[_RunFolder, list[str]] = defaultdict(list)
            for _, folders in batch:
                for folder in folders:
                    owner = _resolve_folder(listing, folder, allowed, kept, chunk)
                    if owner is not None and owner.experiment in allowed:
                        matched_runs[owner].append(folder)
            env_needing = [
                (owner.run, folders)
                for owner, folders in matched_runs.items()
                if kept.runs[owner.run].kind == KIND and owner.run not in kept.environments
            ]
            env_bodies = _fetch_environments(pool, storage, listing, env_needing)
            for run, folders in env_needing:
                if (encoded := _pick_environment(folders, env_bodies)) is not None:
                    kept.environments.add(run)
                    chunk.environments.append((run, encoded))
            for owner, folders in matched_runs.items():
                run = owner.run
                eval_run = kept.runs[run].kind == KIND
                if eval_run and run not in kept.environments:
                    continue  # an eval run counts once its environment arrives
                # One run may be copied to several places; a file's name is the same in each.
                located = _located(listing, folders)
                new = sorted(_new_files(kept, run, located))
                if not new:
                    continue
                if eval_run:
                    chunk = _queue_eval(db, flush, chunk, owner, kept.runs[run].name, located, new)
                    kept.seen[run].update(new)
                else:
                    _refuse_unconverted(db, run, kept.runs[run].name, new)
        if chunk.has_work():
            flush(chunk)
        files = _SnapshotFiles.read(listing, allowed, kept)
        _backfill_rollups(db, storage, pool, files.located)
        if not per_chunk_summaries and (created or eval_changed):
            with _transaction(db):
                _summaries(db)
        _reconcile_outcomes(db, storage, pool, kept.outcomes, files)
        _reconcile_checkpoints(db, storage, pool, kept, files)
        _reconcile_packs(db, kept.packs, files.packs)
        removed = sorted(kept.declarations.keys() - _declaration_versions(listing).keys())
        if removed:
            with _transaction(db, checkpoint=True):
                db.execute(
                    "delete from kept.declarations where folder in (select unnest(?))", [removed]
                )


@contextmanager
def _fetch_pool(storage: Storage) -> Iterator[ThreadPoolExecutor | None]:
    if isinstance(storage, DirectoryStorage):
        yield None
        return
    with ThreadPoolExecutor(max_workers=_FETCH_WORKERS) as pool:
        yield pool


def _prefetch_declarations(
    pool: ThreadPoolExecutor | None,
    listing: RunListing,
    batch: Sequence[tuple[str, Sequence[str]]],
    kept: _Ingested,
) -> None:
    unknown = [
        folder
        for _, folders in batch
        for folder in folders
        if (key := folder + "run.json") in listing.objects
        and (
            (prior := kept.declarations.get(folder)) is None
            or prior.version != listing.objects[key]
        )
    ]
    if pool is None or len(unknown) <= 1:
        return
    _map_pool(pool, listing.declaration, unknown)


def _resolve_folder(
    listing: RunListing,
    folder: str,
    allowed: frozenset[str],
    kept: _Ingested,
    chunk: _Chunk,
) -> _RunFolder | None:
    """Identify the run at this folder. Groups own allocation state, not scientific rows."""
    key = folder + "run.json"
    if key not in listing.objects:
        return None
    version = listing.objects[key]
    binding = kept.declarations.get(folder)
    if binding is None or binding.version != version:
        declaration = listing.declaration(folder)
        if declaration is None:
            return None
        binding = _FolderBinding.from_record(declaration, version)
        kept.declarations[folder] = binding
        chunk.declarations.append((folder, binding))
        owner = binding.owner
        if binding.members is None and owner.experiment in allowed and owner.run not in kept.runs:
            run = _RunDeclaration(declaration.name, declaration.kind)
            kept.runs[owner.run] = run
            chunk.runs.append((owner, run))
    return binding.owner if binding.members is None else None


def _fetch_environments(
    pool: ThreadPoolExecutor | None,
    storage: Storage,
    listing: RunListing,
    needing: Sequence[tuple[str, Sequence[str]]],
) -> dict[str, bytes]:
    keys = [
        place + _ENVIRONMENT_FILE
        for _, folders in needing
        for place in folders
        if place + _ENVIRONMENT_FILE in listing.objects
    ]
    unique = list(dict.fromkeys(keys))

    def read_one(key: str) -> bytes | None:
        try:
            return storage.get(key)
        except FileNotFoundError:
            return None

    return {
        key: body
        for key, body in zip(unique, _map_pool(pool, read_one, unique), strict=True)
        if body is not None
    }


def _pick_environment(folders: Sequence[str], bodies: Mapping[str, bytes]) -> str | None:
    for place in folders:
        body = bodies.get(place + _ENVIRONMENT_FILE)
        if body is None:
            continue
        try:
            environment = Environment.model_validate_json(body)
        except ValidationError:
            continue
        return environment.model_dump_json()
    return None


def _queue_eval(
    db: duckdb.DuckDBPyConnection,
    flush: Callable[[_Chunk], None],
    chunk: _Chunk,
    owner: _RunFolder,
    display: str,
    located: Mapping[str, str],
    new: Sequence[str],
) -> _Chunk:
    """Slice one eval run's new files across chunks, flushing each full chunk."""
    old = [name for name in new if per_file(name)]
    blocks: list[tuple[str, str]] = []
    block_ids: set[str] = set()
    for name in new:
        if found := BLOCK_FILE.match(name):
            blocks.append((located[name], found[1]))
            block_ids.add(found[1])
    # Refuse purely unconverted runs before reading any of their objects.
    if old and not blocks:
        _refuse_unconverted(db, owner.run, display, old)

    by_block: dict[str, list[str]] = defaultdict(list)
    other: list[str] = []
    has_tournament = False
    for name in new:
        if name == TOURNAMENT_FILE:
            has_tournament = True
        elif per_file(name):
            continue
        elif name.startswith(f"{EVAL_BLOCKS}/"):
            parts = name.split("/", 2)
            if len(parts) == 3 and parts[1] in block_ids:
                by_block[parts[1]].append(name)
            else:
                other.append(name)
        else:
            other.append(name)

    tournament_key = located[TOURNAMENT_FILE] + TOURNAMENT_FILE if has_tournament else None

    def append_eval(target: _Chunk, piece: list[tuple[str, str]], first: bool, last: bool) -> None:
        seen = [TOURNAMENT_FILE] if first and has_tournament else []
        for _, block_name in piece:
            seen.extend(by_block[block_name])
        if last:
            seen.extend(other)
            seen.extend(old)
        target.evals.append(
            _EvalSlice(
                run=owner.run,
                name=display,
                experiment=owner.experiment,
                located=located,
                blocks=piece,
                seen=seen,
                tournament_key=tournament_key if first else None,
                old=old if last else [],
            )
        )

    return _pack_chunks(blocks, chunk, flush, append_eval)


def _flush_chunk(
    db: duckdb.DuckDBPyConnection,
    storage: Storage,
    pool: ThreadPoolExecutor | None,
    chunk: _Chunk,
    *,
    summarize: bool,
) -> bool:
    """Prefetch a chunk's objects, ingest them in one transaction, checkpoint, and drop copies."""
    with tempfile.TemporaryDirectory(prefix="etude-statsdb-") as copies_root:
        copies = Path(copies_root)
        json_keys: list[str] = []
        for part in chunk.evals:
            if part.tournament_key is not None:
                json_keys.append(part.tournament_key)
            for place, block_name in part.blocks:
                json_keys.append(place + file_key(block_name, EVAL_BLOCK_INDEX))
        fetched = _fetch_all(pool, storage, json_keys)

        parsed: dict[tuple[str, str], Block] = {}
        parquet_targets: list[tuple[str, Path]] = []
        for part in chunk.evals:
            for place, block_name in part.blocks:
                index_key = place + file_key(block_name, EVAL_BLOCK_INDEX)
                original = Block.model_validate_json(fetched[index_key])
                parsed[(part.run, block_name)] = original
                for table in original.tables:
                    file = file_key(block_name, f"{table}.parquet")
                    parquet_targets.append((place + file, copies / part.run / file))
                for rollup in original.summed:
                    file = file_key(block_name, f"{rollup.name}.parquet")
                    parquet_targets.append((place + file, copies / part.run / file))
        _fetch_files(pool, storage, parquet_targets)

        with _transaction(db, checkpoint=True):
            for folder, binding in chunk.declarations:
                db.execute(
                    "insert or replace into kept.declarations"
                    " (folder,run,experiment,version,attempt_number,members) values (?, ?, ?, ?, ?, ?)",
                    [
                        folder,
                        binding.owner.run,
                        binding.owner.experiment,
                        binding.version,
                        binding.attempt_number,
                        binding.members,
                    ],
                )
            for owner, declaration in chunk.runs:
                db.execute(
                    "insert into kept.runs (run, name, experiment, kind) values (?, ?, ?, ?)"
                    " on conflict do nothing",
                    [owner.run, declaration.name, owner.experiment, declaration.kind],
                )
            eval_changed = False
            for run, encoded in chunk.environments:
                db.execute("insert into kept.environments values (?, ?)", [run, encoded])
                eval_changed = True
            for part in chunk.evals:
                if part.tournament_key is not None:
                    held = TournamentRun.model_validate_json(
                        fetched[part.tournament_key], context={"experiment": part.experiment}
                    )
                    db.execute(
                        "insert into kept.tournament_runs values (?, ?)",
                        [part.run, held.model_dump_json()],
                    )
                    eval_changed = True
                block_names: list[str] = []
                for place, block_name in part.blocks:
                    _block(
                        db,
                        storage,
                        part.run,
                        place,
                        block_name,
                        copies,
                        experiment=part.experiment,
                        original=parsed[(part.run, block_name)],
                    )
                    block_names.append(block_name)
                    eval_changed = True
                if block_names:
                    _sum_missing(
                        db,
                        storage,
                        part.run,
                        part.located,
                        copies,
                        block_names,
                        experiment=part.experiment,
                    )
                if part.old:
                    _refuse_unconverted(db, part.run, part.name, part.old)
                if part.seen:
                    _put(
                        db,
                        "kept.seen",
                        {"run": "VARCHAR", "name": "VARCHAR"},
                        [[part.run, name] for name in part.seen],
                    )
            if summarize and eval_changed:
                _summaries(db)
        return eval_changed


def _reconcile_outcomes(
    db: duckdb.DuckDBPyConnection,
    storage: Storage,
    pool: ThreadPoolExecutor | None,
    kept: Mapping[str, str],
    files: _SnapshotFiles,
) -> None:
    """Reconcile the outcome independently of the run's sealed results."""
    for batch in itertools.batched(sorted(files.outcome_changes(kept)), _CATCH_UP_CHUNK):
        current = {run: files.outcomes[run] for run in batch if run in files.outcomes}
        fetched = _fetch_all(
            pool, storage, [file.key for outcome in current.values() for file in outcome.candidates]
        )
        rows: list[list[object]] = []
        for run in batch:
            outcome = current.get(run)
            if outcome is None:
                rows.append([run, None, None])
                continue
            closing = _evaluation_outcome(
                (fetched[file.key] for file in outcome.candidates), outcome.attempt_number
            )
            rows.append([run, outcome.version, closing.state if closing else None])
        with _transaction(db, checkpoint=True):
            stage(
                db, "_outcomes", {"run": "VARCHAR", "version": "VARCHAR", "state": "VARCHAR"}, rows
            )
            db.execute(
                "update kept.runs r set state = o.state, outcome_version = o.version"
                " from _outcomes o where r.run = o.run"
            )
            db.execute("update runs r set state = o.state from _outcomes o where r.run = o.run")
            db.execute("drop table _outcomes")


def _reconcile_packs(
    db: duckdb.DuckDBPyConnection,
    kept: Mapping[tuple[str, str], str],
    current: Mapping[tuple[str, str], str],
) -> None:
    rows = [
        [run, block, current.get((run, block))]
        for run, block in kept.keys() | current.keys()
        if kept.get((run, block)) != current.get((run, block))
    ]
    if rows:
        with _transaction(db, checkpoint=True):
            stage(db, "_packs", {"run": "VARCHAR", "block": "VARCHAR", "key": "VARCHAR"}, rows)
            db.execute(
                "delete from kept.packs p using _packs c where p.run = c.run and p.block = c.block"
            )
            db.execute(
                "insert into kept.packs (run,block,key)"
                " select run,block,key from _packs where key is not null"
            )
            db.execute("drop table _packs")


def _refuse_unconverted(
    db: duckdb.DuckDBPyConnection, run: str, display: str, names: Sequence[str]
) -> None:
    old = [name for name in names if per_file(name)]
    replaced = db.execute(
        "select name from kept.replaced where run = ? and name in (select unnest(?::VARCHAR[]))",
        [run, old],
    ).fetchall()
    refuse_unconverted(display, old, (name for (name,) in replaced))


def _reconcile_checkpoints(
    db: duckdb.DuckDBPyConnection,
    storage: Storage,
    pool: ThreadPoolExecutor | None,
    kept: _Ingested,
    files: _SnapshotFiles,
) -> None:
    """Track every visible descriptor by version, including copies at the same ordinal."""
    current = files.checkpoints
    changed = sorted(files.checkpoint_changes(kept.checkpoints))
    for batch in itertools.batched(changed, _CATCH_UP_CHUNK):
        fetched = _fetch_all(pool, storage, [key for key in batch if key in current])
        rows: list[list[object]] = []
        for key, body in fetched.items():
            owner, version = current[key]
            stored = CheckpointRecord.model_validate_json(body).model_copy(
                update={"experiment": owner.experiment, "run": kept.runs[owner.run].name}
            )
            rows.append(
                [key, version, owner.run, owner.experiment, stored.ordinal, stored.key,
                 stored.artifact.sha256, stored.wall_ms, _canonical(stored.at)]
            )  # fmt: skip
        with _transaction(db, checkpoint=True):
            db.execute(
                "delete from kept.checkpoints where key in (select unnest(?))", [list(batch)]
            )
            _put(
                db, "kept.checkpoints",
                {"key": "VARCHAR", "version": "VARCHAR", "run": "VARCHAR", "experiment": "VARCHAR",
                 "ordinal": "BIGINT", "checkpoint": "VARCHAR", "artifact": "VARCHAR",
                 "wall_ms": "BIGINT", "at": "VARCHAR"},
                rows,
            )  # fmt: skip


def _block(
    db: duckdb.DuckDBPyConnection,
    storage: Storage,
    run: str,
    place: str,
    name: str,
    copies: Path,
    *,
    experiment: str,
    original: Block,
) -> None:
    """Take in block `name`: its match records, where its blobs lie, then its tables and rollups."""
    # Kept as stored: `_sum_missing` reads its tables' own match keys again.
    held = original.model_dump_json(
        exclude={"blobs": True, "replaces": True, "matches": {"__all__": {"blobs"}}}
    )
    db.execute(f"insert into kept.blocks values ({quote(run)}, {quote(name)}, {quote(held)})")
    with _qualified(db, experiment, original) as block:
        _put(
            db,
            "kept.blobs",
            {"run": "VARCHAR", "sha256": "VARCHAR", "block": "VARCHAR", "start": "BIGINT",
             "size_bytes": "BIGINT"},
            [[run, digest, name, span.offset, span.size_bytes] for digest, span in block.blobs.items()],
        )  # fmt: skip
        _matches(db, run, block)
        # A converted run's files that no match named.
        named = {digest for record in block.matches for digest in record.blobs}
        stage(
            db,
            "_unnamed_blobs",
            {"sha256": "VARCHAR", "size_bytes": "BIGINT"},
            [
                [digest, span.size_bytes]
                for digest, span in block.blobs.items()
                if digest not in named
            ],
        )
        db.execute(
            f"insert into blobs select {quote(run)}, null, a.sha256, a.size_bytes from _unnamed_blobs a"
            f" anti join blobs b on b.run = {quote(run)} and b.match is null and b.sha256 = a.sha256",
        )
        db.execute("drop table _unnamed_blobs")
        _put(db, "kept.replaced", {"run": "VARCHAR", "name": "VARCHAR"},
             [[run, each] for each in block.replaces])  # fmt: skip
        for table in block.tables:
            file = file_key(name, f"{table}.parquet")
            _table(db, run, table, name, _local(storage, place + file, copies / run / file))
        for rollup in block.summed:
            file = file_key(name, f"{rollup.name}.parquet")
            _rollup(db, run, rollup, name, _local(storage, place + file, copies / run / file))
        _put(db, "kept.summed", {"name": "VARCHAR", "run": "VARCHAR", "block": "VARCHAR"},
             [[rollup.name, run, name] for rollup in block.summed])  # fmt: skip


@contextmanager
def _qualified(db: duckdb.DuckDBPyConnection, experiment: str, original: Block) -> Iterator[Block]:
    """The block with released identities qualified by `experiment`.

    Within, `_table` and `_rollup` translate the block's rows alike, from the
    staged `_qualified_matches` and `_qualified_players`.
    """
    block = Block.model_validate(original.model_dump(), context={"experiment": experiment})
    matches = {
        a.match.key: b.match.key for a, b in zip(original.matches, block.matches, strict=True)
    }
    players = {
        a.key: b.key
        for old, new in zip(original.matches, block.matches, strict=True)
        for a, b in zip(old.match.players, new.match.players, strict=True)
    }
    stage(
        db,
        "_qualified_matches",
        {"stored": "VARCHAR", "qualified": "VARCHAR"},
        [[a, b] for a, b in matches.items() if a != b],
    )
    stage(
        db,
        "_qualified_players",
        {"stored": "VARCHAR", "qualified": "VARCHAR"},
        [[a, b] for a, b in players.items() if a != b],
    )
    try:
        yield block
    finally:
        db.execute("drop table _qualified_matches")
        db.execute("drop table _qualified_players")


def _matches(db: duckdb.DuckDBPyConnection, run: str, block: Block) -> None:
    """Select winners once. Successful plays win, then the portable seal order breaks ties."""
    records = list(outcomes(block.matches).values())
    stage(
        db,
        "_arrived_matches",
        {"record": "BIGINT", "match": "VARCHAR", "config": "VARCHAR", "games": "BIGINT",
         "seed": "BIGINT", "state": "VARCHAR", "retry": "BOOLEAN", "error": "VARCHAR", "wall_ms": "BIGINT",
         "execution": "VARCHAR", "rank": "VARCHAR"},
        [[index, record.match.key, json.dumps(as_config(record.match.config)), record.match.games,
          record.match.seed, record.state, record.retry, record.error, record.wall_ms,
          json.dumps(record.execution), block.match_rank(record)]
         for index, record in enumerate(records)],
    )  # fmt: skip
    db.execute(
        "create temp table _taken as select a.*, b.block as prior_block from _arrived_matches a"
        f" left join kept.match_blocks b on b.run = {quote(run)} and b.match = a.match"
        " where b.match is null or a.rank > b.rank"
    )
    if db.execute("select 1 from _taken where prior_block is not null limit 1").fetchone():
        _discard_results(db, run)
        for table in ("matches", "seats", '"groups"', "blobs", "kept.players", "kept.match_blocks"):
            db.execute(
                f"delete from {table} t using _taken a where t.run = {quote(run)} and t.match = a.match"
            )
    db.execute(
        f"insert into kept.match_blocks select {quote(run)}, match, {quote(block.name)}, rank from _taken"
    )
    # `newest` is ranked once everything has arrived (`_summaries`).
    db.execute(
        f"insert into matches select {quote(run)}, match, config, games, seed, state, retry, error, wall_ms,"
        " execution, null from _taken order by record"
    )
    stage(
        db,
        "_arrived_players",
        {"record": "BIGINT", "seat": "BIGINT", "player": "VARCHAR", "name": "VARCHAR",
         "player_json": "VARCHAR", "commit": "VARCHAR", "source": "VARCHAR", "at": "VARCHAR",
         "line": "VARCHAR", "checkpoint": "VARCHAR", "artifact": "VARCHAR"},
        [
            [index, seat, player.key, player.name, player.model_dump_json(),
             player.version.commit, player.version.source,
             _canonical(checkpoint.at) if checkpoint is not None and checkpoint.at else None,
             checkpoint.line if checkpoint is not None else None,
             str(checkpoint.key) if checkpoint is not None else None,
             checkpoint.artifact.sha256 if checkpoint is not None else None]
            for index, record in enumerate(records)
            for seat, player in enumerate(record.match.players)
            for checkpoint in (player_checkpoint(player),)
        ],
    )  # fmt: skip
    db.execute(
        "create or replace temp table _arrived_seats as select s.*, a.match"
        " from _arrived_players s join _taken a using (record)"
    )
    db.execute(
        f'insert into seats select {quote(run)}, match, seat, player, name, "commit", source, "at",'
        " line, checkpoint, artifact"
        " from _arrived_seats order by record, seat"
    )
    db.execute(
        f"insert into kept.players select {quote(run)}, match, seat, player, name, player_json"
        " from _arrived_seats"
    )
    stage(
        db,
        "_arrived_groups",
        {"record": "BIGINT", "group": "VARCHAR", "seat": "BIGINT"},
        [[index, name, seat] for index, record in enumerate(records)
         for name, seats in record.match.groups.items() for seat in seats],
    )  # fmt: skip
    db.execute(
        f'insert into "groups" select {quote(run)}, a.match, g."group", g.seat from _arrived_groups g'
        " join _taken a using (record) order by g.record"
    )
    stage(
        db,
        "_arrived_blobs",
        {"record": "BIGINT", "sha256": "VARCHAR", "size_bytes": "BIGINT"},
        [[index, digest, block.blobs[digest].size_bytes]
         for index, record in enumerate(records) for digest in record.blobs],
    )  # fmt: skip
    db.execute(
        f"insert into blobs select {quote(run)}, a.match, b.sha256, b.size_bytes from _arrived_blobs b"
        " join _taken a using (record) order by b.record"
    )
    for table in ("_taken", "_arrived_seats", "_arrived_matches", "_arrived_players",
                  "_arrived_groups", "_arrived_blobs"):  # fmt: skip
        db.execute(f"drop table {table}")


def _put(
    db: duckdb.DuckDBPyConnection,
    table: str,
    columns: Mapping[str, str],
    rows: Sequence[Sequence[object]],
) -> None:
    """Insert `rows` into `table` by column name."""
    stage(db, "_put", columns, rows)
    db.execute(f"insert into {table} by name select * from _put")
    db.execute("drop table _put")


def _canonical(value: object) -> str:
    """JSON with sorted keys, so equal `at`s compare equal as text."""
    return json.dumps(value, sort_keys=True, separators=(",", ":"))


def _stage_rows(
    db: duckdb.DuckDBPyConnection, run: str, block: str, path: Path, *, players: bool = False
) -> None:
    """Read a block's winning rows under the listing's run and qualified match identities."""
    # Portable rows carry the run address. Join them to their discovered run identity.
    db.execute(
        "create temp table _arrived as"
        f" select a.* replace (b.run as run, b.match as match) from read_parquet({quote(path)}) a"
        " left join _qualified_matches q on a.match = q.stored"
        " join kept.match_blocks b on coalesce(q.qualified, a.match) = b.match"
        f" where b.run = {quote(run)} and b.block = {quote(block)}"
    )
    if not players or not db.execute("select 1 from _qualified_players limit 1").fetchone():
        return
    columns = {column: kind for column, kind, *_ in db.execute("describe _arrived").fetchall()}
    if columns.get("player") == "VARCHAR":
        db.execute(
            "update _arrived set player = q.qualified from _qualified_players q where player = q.stored"
        )
    if columns.get("opponents") == "VARCHAR[]":
        db.execute(
            "create or replace temp table _arrived as select a.* replace "
            "(list_transform(opponents, p -> coalesce(map_extract_value(q.codes, p), p)) as opponents) "
            "from _arrived a cross join "
            "(select map(list(stored), list(qualified)) as codes from _qualified_players) q"
        )
    elif columns.get("opponents") == "VARCHAR":
        db.execute(
            "update _arrived set opponents = q.qualified from _qualified_players q where opponents = q.stored"
        )


def _table(db: duckdb.DuckDBPyConnection, run: str, table: str, block: str, path: Path) -> None:
    """Add this block's winning score rows."""
    _stage_rows(db, run, block, path)
    arrived = {column: kind for column, kind, *_ in db.execute("describe _arrived").fetchall()}
    if db.execute(f"select 1 from kept.rollups where name = {quote(table)}").fetchone():
        raise EtudeError("rollup_name_conflict", 409) from ValueError(table)
    if not _exists(db, "main", table):
        db.execute(f'create table "{table}" as select * from _arrived')
    else:
        _widen(db, f'"{table}"', arrived)
        db.execute(f'insert into "{table}" by name select * from _arrived')
    db.execute("drop table _arrived")


def _rollup(
    db: duckdb.DuckDBPyConnection, run: str, rollup: Rollup, block: str, path: Path
) -> None:
    """Add winning partial totals and retain them per match for possible replacement."""
    name = rollup.name
    _stage_rows(db, run, block, path, players=True)
    arrived = {column: kind for column, kind, *_ in db.execute("describe _arrived").fetchall()}
    if arrived.get("opponents") == "VARCHAR":
        # Sealed comma-joined by etude 0.3.0 or earlier (`Rollup`): one element, unsplit.
        db.execute(
            "create or replace temp table _arrived as select * replace"
            " (case when opponents is null then null else [opponents] end as opponents)"
            " from _arrived"
        )
        arrived["opponents"] = "VARCHAR[]"
    _hold(db, rollup)
    if not _exists(db, "kept", name):
        db.execute(f'create table kept."{name}" as select * from _arrived where false')
        db.execute(f'create table "{name}" as select * exclude (match) from _arrived where false')
    _widen(db, f'kept."{name}"', arrived)
    _widen(db, f'"{name}"', {c: kind for c, kind in arrived.items() if c != "match"})
    _apply_rollup(db, rollup, sign=1)
    db.execute(f'insert into kept."{name}" by name select * from _arrived')
    db.execute("drop table _arrived")


def _discard_results(db: duckdb.DuckDBPyConnection, run: str) -> None:
    """Remove displaced rows, including tables the winning block never produced."""
    for (table,) in db.execute(
        "select distinct unnest(cast(b.held->'tables' as VARCHAR[])) from kept.blocks b"
        f" semi join _taken a on b.run = {quote(run)} and b.block = a.prior_block"
    ).fetchall():
        db.execute(
            f'delete from "{table}" t using _taken a where t.run = {quote(run)} and t.match = a.match'
        )
    for name, encoded in db.execute(
        "select r.name, r.rollup from kept.rollups r join duckdb_tables() t"
        " on t.schema_name = 'kept' and t.table_name = r.name"
    ).fetchall():
        db.execute(
            f'create temp table _arrived as select p.* from kept."{name}" p'
            f" semi join _taken a on p.run = {quote(run)} and p.match = a.match"
        )
        _apply_rollup(db, Rollup.model_validate_json(encoded), sign=-1)
        db.execute(
            f'delete from kept."{name}" p using _arrived a where p.run = a.run and p.match = a.match'
        )
        db.execute("drop table _arrived")


def _apply_rollup(db: duckdb.DuckDBPyConnection, rollup: Rollup, *, sign: int) -> None:
    """Apply `_arrived` partials to the touched groups of one summary."""
    name = rollup.name
    keys = ["run", *rollup.by]
    totals = [ROLLUP_ROWS, *rollup.sums]
    matched = " and ".join(f't."{c}" is not distinct from d."{c}"' for c in keys)
    listed = ", ".join(f'"{c}"' for c in keys)
    db.execute(
        f"create or replace temp table _delta as select {listed},"
        + ", ".join(f'{sign} * sum("{c}") as "{c}"' for c in totals)
        + f" from _arrived group by {listed}"
    )
    db.execute(
        f'update "{name}" t set '
        + ", ".join(f'"{c}" = t."{c}" + d."{c}"' for c in totals)
        + f" from _delta d where {matched}"
    )
    db.execute(
        f'insert into "{name}" by name select * from _delta d'
        f' where not exists (select 1 from "{name}" t where {matched})'
    )
    db.execute(f'delete from "{name}" t using _delta d where {matched} and t.{ROLLUP_ROWS} = 0')
    db.execute("drop table _delta")


def _hold(db: duckdb.DuckDBPyConnection, rollup: Rollup) -> None:
    """Hold `rollup` from now on, so every block's partial totals of it are added.

    A rollup is its name and the digest of its definition: another definition
    under a held name raises `rollup_conflict`, and a name an author or Etude
    table has, `rollup_name_conflict`.
    """
    identity = rollup.digest
    held = db.execute(
        f"select digest from kept.rollups where name = {quote(rollup.name)}"
    ).fetchone()
    if held is None:
        if _exists(db, "main", rollup.name):
            raise EtudeError("rollup_name_conflict", 409) from ValueError(rollup.name)
        db.execute(
            f"insert into kept.rollups values ({quote(rollup.name)}, {quote(identity)},"
            f" {quote(rollup.model_dump_json())})"
        )
    elif held[0] != identity:
        raise EtudeError("rollup_conflict", 409) from ValueError(rollup.name)


def _sum_missing(
    db: duckdb.DuckDBPyConnection,
    storage: Storage,
    run: str,
    located: Mapping[str, str],
    copies: Path,
    blocks: Sequence[str],
    *,
    experiment: str,
) -> None:
    """Add each held rollup's partial totals of the run's newly ingested blocks that lack them.

    A block lacks a rollup it was sealed without. Its partials are summed
    from its tables here, once: they are kept in this database and never
    written to the store, and the block is not summed for that rollup again.
    """
    wanted = ", ".join(quote(block_name) for block_name in blocks)
    missing = db.execute(
        "select r.rollup, b.block, b.held from kept.rollups r cross join kept.blocks b"
        " anti join kept.summed s on s.name = r.name and s.run = b.run and s.block = b.block"
        f" where b.run = {quote(run)} and b.block in ({wanted})"
        " order by b.block, r.name"
    ).fetchall()
    if not missing:
        return
    entries = [
        (name, Rollup.model_validate_json(text), Block.model_validate_json(held))
        for text, name, held in missing
    ]
    _sum_entries(db, storage, run, located, copies, entries, experiment=experiment)


def _sum_entries(
    db: duckdb.DuckDBPyConnection,
    storage: Storage,
    run: str,
    located: Mapping[str, str],
    copies: Path,
    entries: Sequence[tuple[str, Rollup, Block]],
    *,
    experiment: str,
) -> None:
    summed: list[list[object]] = []
    for name, rollup, block in entries:
        summed.append([rollup.name, run, name])
        needed = (rollup.table, *rollup.join)
        if not set(needed) <= set(block.tables):
            continue
        place = located[file_key(name, EVAL_BLOCK_INDEX)]
        tables: dict[str, list[Path]] = {}
        for table in needed:
            file = file_key(name, f"{table}.parquet")
            tables[table] = [_local(storage, place + file, copies / run / file)]
        target = copies / run / "summed" / name / f"{rollup.name}.parquet"
        target.parent.mkdir(parents=True, exist_ok=True)
        if partial_totals(db, rollup, tables, [record.match for record in block.matches], target):
            with _qualified(db, experiment, block):
                _rollup(db, run, rollup, name, target)
    _put(db, "kept.summed", {"name": "VARCHAR", "run": "VARCHAR", "block": "VARCHAR"}, summed)


def _backfill_rollups(
    db: duckdb.DuckDBPyConnection,
    storage: Storage,
    pool: ThreadPoolExecutor | None,
    located_by_run: Mapping[_RunFolder, Mapping[str, str]],
) -> None:
    """Sum newly requested rollups for blocks ingested in earlier opens, in chunks."""
    missing = db.execute(
        "select b.run, b.block, r.rollup, b.held from kept.rollups r cross join kept.blocks b"
        " anti join kept.summed s on s.name = r.name and s.run = b.run and s.block = b.block"
        " order by b.run, b.block, r.name"
    ).fetchall()
    if not missing:
        return
    run_info = {owner.run: (owner.experiment, located) for owner, located in located_by_run.items()}
    grouped: list[tuple[str, str, list[tuple[str, Rollup, Block]]]] = []
    for (run, block_name), items in itertools.groupby(missing, key=lambda row: (row[0], row[1])):
        if run not in run_info:
            continue
        entries = [
            (block_name, Rollup.model_validate_json(rollup_json), Block.model_validate_json(held))
            for _, _, rollup_json, held in items
        ]
        grouped.append((run, block_name, entries))
    for batch in itertools.batched(grouped, _CATCH_UP_CHUNK):
        with tempfile.TemporaryDirectory(prefix="etude-statsdb-") as copies_root:
            copies = Path(copies_root)
            parquet_targets: list[tuple[str, Path]] = []
            for run, block_name, entries in batch:
                _, located = run_info[run]
                index_name = file_key(block_name, EVAL_BLOCK_INDEX)
                if index_name not in located:
                    continue
                place = located[index_name]
                for _, rollup, block in entries:
                    needed = (rollup.table, *rollup.join)
                    if not set(needed) <= set(block.tables):
                        continue
                    for table in needed:
                        file = file_key(block_name, f"{table}.parquet")
                        parquet_targets.append((place + file, copies / run / file))
            _fetch_files(pool, storage, parquet_targets)
            with _transaction(db, checkpoint=True):
                for run, _, entries in batch:
                    run_experiment, located = run_info[run]
                    _sum_entries(
                        db, storage, run, located, copies, entries, experiment=run_experiment
                    )


def _exists(db: duckdb.DuckDBPyConnection, schema: str, table: str) -> bool:
    return bool(
        db.execute(
            f"select 1 from duckdb_tables() where schema_name = {quote(schema)}"
            f" and table_name = {quote(table)}"
        ).fetchone()
    )


def _widen(db: duckdb.DuckDBPyConnection, table: str, arrived: dict[str, str]) -> None:
    """Make a held table take arrived rows: add their new columns, and widen whole
    numbers to fractions. A column holding only nulls takes the arrived type."""
    held = {column: kind for column, kind, *_ in db.execute(f"describe {table}").fetchall()}
    for column, kind in arrived.items():
        if column not in held:
            db.execute(f'alter table {table} add column "{column}" {kind}')
        elif (held[column], kind) == ("BIGINT", "DOUBLE"):
            db.execute(f'alter table {table} alter "{column}" type DOUBLE')
        elif (
            held[column] != kind
            and not db.execute(
                f'select 1 from {table} where "{column}" is not null limit 1'
            ).fetchone()
        ):
            db.execute(f'alter table {table} alter "{column}" type {kind}')


def _local(storage: Storage, key: str, copy: Path) -> Path:
    """A file of `storage` on this computer, read at most once per catch-up."""
    if isinstance(storage, DirectoryStorage):
        return storage.root / key
    if not copy.exists():
        copy.parent.mkdir(parents=True, exist_ok=True)
        copy.write_bytes(storage.get(key))
    return copy


def read_blobs(
    db: duckdb.DuckDBPyConnection, store: Storage | Path | str, digests: Iterable[str]
) -> Iterator[tuple[str, bytes]]:
    """Each blob's SHA256 and verified bytes, for the blobs `db` holds, read from `store`.

    `store` is the one `statsdb` opened `db` from. Blobs of one pack are read
    in pack order, one range per run of adjacent members; a bucket keeps each
    range on this computer (`etude.cache`), so reading them again reads
    nothing from storage. Raises `EtudeError("blob_unknown")` before reading
    when `db` holds no such blob, `blob_unavailable` when its pack has not
    arrived, and `blob_mismatch` when bytes are not what the block recorded.
    """
    storage = as_storage(store)
    wanted = list(dict.fromkeys(digests))
    located: dict[str, tuple[str, int, int]] = {}
    unavailable = set()
    for digest, pack, start, size in db.execute(
        "select b.sha256, min(p.key), min_by(b.start, p.key), min_by(b.size_bytes, p.key)"
        " from kept.blobs b left join kept.packs p on b.run = p.run and b.block = p.block"
        " where b.sha256 in (select unnest(?::VARCHAR[])) group by b.sha256",
        [wanted],
    ).fetchall():
        if pack is None:
            unavailable.add(digest)
        else:
            located[digest] = (pack, int(start), int(size))
    unknown = [digest for digest in wanted if digest not in located and digest not in unavailable]
    if unknown:
        raise EtudeError("blob_unknown", 404) from ValueError(", ".join(unknown[:5]))
    if unavailable:
        raise EtudeError("blob_unavailable", 404) from ValueError(
            ", ".join(sorted(unavailable)[:5])
        )
    by_pack = sorted(wanted, key=lambda digest: (located[digest][0], located[digest][1]))
    for pack, members in itertools.groupby(by_pack, key=lambda digest: located[digest][0]):
        for adjacent in _adjacent([(digest, *located[digest][1:]) for digest in members]):
            start = adjacent[0][1]
            length = adjacent[-1][1] + adjacent[-1][2] - start
            try:
                body = storage.get_range(pack, start, length)
            except FileNotFoundError as missing:
                raise EtudeError("blob_unavailable", 404) from missing
            for digest, offset, size in adjacent:
                blob = body[offset - start : offset - start + size]
                if len(blob) != size or hashlib.sha256(blob).hexdigest() != digest:
                    raise EtudeError("blob_mismatch", 502) from ValueError(f"{pack}: {digest}")
                yield digest, blob


def _adjacent(members: Sequence[tuple[str, int, int]]) -> Iterator[list[tuple[str, int, int]]]:
    """Members (digest, offset, size) in offset order, grouped where each starts near the last's end."""
    group: list[tuple[str, int, int]] = []
    for member in members:
        if group and member[1] - (group[-1][1] + group[-1][2]) > ADJACENT_BYTES:
            yield group
            group = []
        group.append(member)
    if group:
        yield group


def _summaries(db: duckdb.DuckDBPyConnection) -> None:
    """Rebuild `runs`, `tournaments`, `schedule` and `players`, and rank `matches.newest`,
    from what the database holds."""
    held = {
        run: TournamentRun.model_validate_json(text)
        for run, text in db.execute("select run, held from kept.tournament_runs").fetchall()
    }
    db.execute(
        "create or replace table runs (run VARCHAR, name VARCHAR, experiment VARCHAR, environment VARCHAR,"
        " environment_name VARCHAR, environment_config JSON, tournament VARCHAR, state VARCHAR)"
    )
    described: list[list[object]] = []
    for run, name, experiment, state, text in db.execute(
        "select r.run, r.name, r.experiment, r.state, e.environment from kept.runs r"
        " join kept.environments e using (run) order by r.run"
    ).fetchall():
        environment = Environment.model_validate_json(text)
        described.append(
            [run, name, experiment, environment.identity, environment.name,
             json.dumps(environment.config),
             held[run].tournament.name if run in held else None, state]
        )  # fmt: skip
    _put(
        db,
        "runs",
        {"run": "VARCHAR", "name": "VARCHAR", "experiment": "VARCHAR", "environment": "VARCHAR",
         "environment_name": "VARCHAR", "environment_config": "VARCHAR", "tournament": "VARCHAR",
         "state": "VARCHAR"},
        described,
    )  # fmt: skip
    db.execute(
        "update matches t set newest = n.newest from (select m.run, m.match, row_number() over"
        f" (partition by r.environment, m.match order by {_NEWEST_FIRST}) as newest"
        " from matches m join runs r using (run) where m.state = 'done') n"
        " where t.run = n.run and t.match = n.match"
    )
    db.execute(
        "create or replace table tournaments (tournament VARCHAR, format VARCHAR,"
        " environment VARCHAR, conflict VARCHAR)"
    )
    db.execute(
        "create or replace table schedule (tournament VARCHAR, match VARCHAR, seating VARCHAR,"
        " checkpoint VARCHAR, tags VARCHAR[])"
    )
    by_name: dict[str, list[TournamentRun]] = {}
    for run in sorted(held):
        by_name.setdefault(held[run].tournament.name, []).append(held[run])
    scheduled: list[Scheduled] = []
    for name, runs in by_name.items():
        # Every eval run agrees with the first on format and environment, or conflicts.
        first = runs[0].tournament
        conflict: str | None = None
        try:
            schedule = assemble(runs).schedule()
        except EtudeError as refused:
            conflict, schedule = refused.code, []
        db.execute(
            "insert into tournaments values (?, ?, ?, ?)",
            [name, "benchmark" if isinstance(first, Benchmark) else "round_robin",
             first.environment.identity, conflict],
        )  # fmt: skip
        _put(
            db,
            "schedule",
            {
                "tournament": "VARCHAR",
                "match": "VARCHAR",
                "seating": "VARCHAR",
                "checkpoint": "VARCHAR",
                "tags": "VARCHAR[]",
            },
            [
                [
                    name,
                    each.match.key,
                    each.seating,
                    None if each.checkpoint is None else str(each.checkpoint),
                    list(each.tags),
                ]  # fmt: skip
                for each in schedule
            ],
        )
        scheduled += schedule
    # Players of matches not yet held, so every scheduled player has a name.
    players: dict[str, list[Player]] = {}
    player_order = f"{_NEWEST_FIRST}, p.match, p.seat"
    for (text,) in db.execute(
        "select p.player_json from kept.players p join matches m using (run, match)"
        f" qualify row_number() over (partition by p.player, p.name order by {player_order}) = 1"
        f" order by {player_order}"
    ).fetchall():
        player = _PLAYER.validate_json(text)
        players.setdefault(player.key, []).append(player)
    for each in scheduled:
        for player in each.match.players:
            players.setdefault(player.key, []).append(player)
    _players_table(db, players)


def _players_table(db: duckdb.DuckDBPyConnection, players: dict[str, list[Player]]) -> None:
    """One row per key; each scalar config key, dotted when nested, as a column."""
    flat = {identity: _flattened(given[0].config) for identity, given in players.items()}
    kinds: dict[str, set[ColumnType]] = {}
    for values in flat.values():
        for key, value in values.items():
            if value is not None:
                kinds.setdefault(key, set()).add(COLUMN_TYPES[type(value)])
    columns: dict[str, ColumnType] = {}
    for key, seen in sorted(kinds.items()):
        if seen == {"BIGINT", "DOUBLE"}:
            seen = {"DOUBLE"}
        if len(seen) == 1:
            columns[key] = seen.pop()
        else:
            warnings.warn(f"player config {key!r} has types {sorted(seen)}; only in `config`")
    seated_at = _seat_values(db, '"at"')
    lines = _seat_values(db, "line")
    names = _seat_values(db, "name")
    db.execute(
        "create or replace table players (player VARCHAR, name VARCHAR, names JSON, kind VARCHAR,"
        " checkpoint VARCHAR, artifact VARCHAR, uri VARCHAR, config JSON, seated_at JSON,"
        " lines JSON" + "".join(f', "config.{key}" {kind}' for key, kind in columns.items()) + ")"
    )
    rows: list[list[object]] = []
    for identity, given in players.items():
        # A player only scheduled has its names from the schedule.
        named = list(dict.fromkeys([*names[identity], *(each.name for each in given)]))
        rows.append(
            [
                identity,
                named[0],
                json.dumps(named),
                given[0].kind,
                *_checkpoint(given[0]),
                json.dumps(given[0].config),
                json.dumps([json.loads(each) for each in seated_at[identity]]),
                json.dumps(lines[identity]),
                *(flat[identity].get(key) for key in columns),
            ]
        )
    _put(
        db,
        "players",
        {
            "player": "VARCHAR",
            "name": "VARCHAR",
            "names": "VARCHAR",
            "kind": "VARCHAR",
            "checkpoint": "VARCHAR",
            "artifact": "VARCHAR",
            "uri": "VARCHAR",
            "config": "VARCHAR",
            "seated_at": "VARCHAR",
            "lines": "VARCHAR",
            **{f"config.{key}": kind for key, kind in columns.items()},
        },
        rows,
    )


def _checkpoint(player: Player) -> tuple[str | None, str | None, str | None]:
    """A model's checkpoint key, digest and file; nothing for code."""
    checkpoint = player_checkpoint(player)
    if checkpoint is None:
        return None, None, None
    return str(checkpoint.key), checkpoint.artifact.sha256, checkpoint.artifact.uri


def _seat_values(db: duckdb.DuckDBPyConnection, column: str) -> defaultdict[str, list[str]]:
    """Each player's distinct values of a seats column, the newest match record's first."""
    found: defaultdict[str, list[str]] = defaultdict(list)
    for identity, value in db.execute(
        f"select s.player, s.{column} from seats s join matches m using (run, match)"
        f" where s.{column} is not null order by {_NEWEST_FIRST}, s.match, s.seat"
    ).fetchall():
        if value not in found[identity]:
            found[identity].append(value)
    return found


def _flattened(config: dict[str, JsonValue], prefix: str = "") -> dict[str, JsonValue]:
    found: dict[str, JsonValue] = {}
    for key, value in config.items():
        if isinstance(value, dict):
            found.update(_flattened(value, f"{prefix}{key}."))
        elif not isinstance(value, list):
            found[prefix + key] = value
    return found


class Comparison(Record):
    """A subject's value against an opponent, within one environment and split."""

    environment: Digest
    # Player keys, encoded: one for a seat, a group's in sorted order.
    subject: tuple[str, ...]
    # The same for the opponent; None means against every opponent.
    opponent: tuple[str, ...] | None
    split: dict[str, JsonValue]
    value: float
    # None with fewer than two matches.
    interval: tuple[float, float] | None
    rows: int
    matches: int


class _Compared(NamedTuple):
    environment: str
    subject: tuple[str, ...]
    opponent: tuple[str, ...] | None
    split: tuple[JsonValue, ...]

    def order(self) -> tuple[str, ...]:
        return tuple(
            "" if v is None else repr(v)
            for v in (self.environment, self.subject, self.opponent, *self.split)
        )


class _MatchTotal(NamedTuple):
    comparison: _Compared
    numerator: float
    denominator: float
    rows: int


class _SeatedMatch(NamedTuple):
    """A scheduled match and the direction in which its first two seats are scored."""

    environment: str
    match: str
    subject: str
    opponent: str


class _SeatedGroup(NamedTuple):
    checkpoint: str
    environment: str
    split: tuple[JsonValue, ...]


@dataclass(frozen=True)
class _MatchEstimate:
    value: float
    interval: tuple[float, float] | None
    rows: int
    matches: int


@dataclass(frozen=True)
class _SeatedComparison:
    checkpoint: str
    environment: str
    split: dict[str, JsonValue]
    opponents: set[str]
    estimate: _MatchEstimate


@dataclass
class _MatchScores:
    """Per-match totals from one query, reusable across overlapping report selections."""

    by: Sequence[str]
    totals: dict[tuple[str, str], list[_MatchTotal]]

    def _selected(
        self, matches: Iterable[tuple[str, str]]
    ) -> Iterator[tuple[tuple[str, str], _MatchTotal]]:
        for pair in matches:
            for total in self.totals.get(pair, ()):
                yield pair, total

    def comparisons(
        self, matches: Iterable[tuple[str, str]], *, against_all: bool = False
    ) -> Iterator[Comparison]:
        groups: dict[_Compared, dict[tuple[str, str], _MatchTotal]] = defaultdict(dict)
        for pair, total in self._selected(matches):
            if not against_all or total.comparison.opponent is None:
                groups[total.comparison][pair] = total
        estimated = _estimate_groups(groups)
        for key in sorted(estimated, key=_Compared.order):
            result = estimated[key]
            yield Comparison(
                environment=key.environment,
                subject=key.subject,
                opponent=key.opponent,
                split=dict(zip(self.by, key.split, strict=True)),
                value=result.value,
                interval=result.interval,
                rows=result.rows,
                matches=result.matches,
            )

    def seated(
        self,
        matches: Iterable[tuple[str, str]],
        scheduled: Mapping[_SeatedMatch, set[str]],
    ) -> Iterator[_SeatedComparison]:
        """Pool the scheduled pairs by their held checkpoint, within each environment and split."""
        groups: dict[_SeatedGroup, dict[tuple[str, str], _MatchTotal]] = defaultdict(dict)
        opponents: dict[_SeatedGroup, set[str]] = defaultdict(set)
        for pair, total in self._selected(matches):
            key = total.comparison
            if len(key.subject) != 1 or key.opponent is None or len(key.opponent) != 1:
                continue
            match = _SeatedMatch(key.environment, pair[1], key.subject[0], key.opponent[0])
            for checkpoint in scheduled.get(match, ()):
                group = _SeatedGroup(checkpoint, key.environment, key.split)
                groups[group][pair] = total
                opponents[group].add(match.opponent)
        estimated = _estimate_groups(groups)
        for group in sorted(estimated, key=lambda g: (g.checkpoint, g.environment, repr(g.split))):
            yield _SeatedComparison(
                checkpoint=group.checkpoint,
                environment=group.environment,
                split=dict(zip(self.by, group.split, strict=True)),
                opponents=opponents[group],
                estimate=estimated[group],
            )


def _score_columns(table: str, value: str, per: str | None, by: Sequence[str] = ()) -> None:
    for name in (table, value, *([per] if per else []), *by):
        if not IDENTIFIER.match(name):
            raise EtudeError("column_name_refused", 422) from ValueError(name)
    if table in ETUDE_TABLES:
        raise EtudeError("compare_needs_an_author_table", 422)


def _score_matches(
    db: duckdb.DuckDBPyConnection,
    matches: Mapping[Digest, str],
    *,
    table: str,
    value: str,
    per: str | None,
) -> Estimate:
    """Seat zero's estimate for the exact rows chosen by environment discovery."""
    # Load DuckDB only on the query path.
    from duckdb import CatalogException  # noqa: PLC0415

    _score_columns(table, value, per)
    per_expr = f'r."{per}"' if per else "1"
    try:
        columns = {name for name, *_ in db.execute(f'describe "{table}"').fetchall()}
    except CatalogException:
        available = sorted(
            name for (name,) in db.execute("show tables").fetchall() if name not in ETUDE_TABLES
        )
        raise EtudeError(
            "match_score_table_not_found",
            422,
            detail=f"missing {table!r}. Available tables are {', '.join(available) or '(none)'}",
        ) from None
    names = {column.lower() for column in columns}
    missing = [column for column in (value, per) if column and column.lower() not in names]
    if missing:
        available_columns = ", ".join(sorted(columns.difference(ADDED)))
        raise EtudeError(
            "match_score_column_not_found",
            422,
            detail=f"missing {', '.join(map(repr, missing))} in {table!r}. "
            f"Available columns are {available_columns or '(none)'}",
        )
    seat = "r.seat = 0" if "seat" in columns else "false"
    group = (
        'exists (select 1 from "groups" g where g.run = r.run and g.match = r.match'
        ' and g."group" = r."group" and g.seat = 0)'
        if "group" in columns
        else "false"
    )
    totals = db.execute(
        f"""
        with selected as (
            select unnest(?::VARCHAR[]) as match, unnest(?::VARCHAR[]) as run
        )
        select r.match, sum(cast(r."{value}" as DOUBLE)),
            coalesce(sum(cast({per_expr} as DOUBLE)), 0)
        from "{table}" r join selected using (run, match)
        where ({seat} or {group}) and r."{value}" is not null
        group by r.match
        """,
        [list(matches), list(matches.values())],
    ).fetchall()
    (result,) = estimate(
        [key for key, _, _ in totals],
        np.asarray([num for _, num, _ in totals]).reshape(-1, 1),
        np.asarray([den for _, _, den in totals]).reshape(-1, 1),
    )
    if result is None:
        raise EtudeError("match_score_has_no_value", 422, detail=f"{table}.{value} for seat 0")
    return result


def _match_scores(
    db: duckdb.DuckDBPyConnection,
    *,
    table: str,
    value: str,
    per: str | None = None,
    where: str | None = None,
    by: Sequence[str] = (),
    has_groups: bool | None = None,
) -> _MatchScores:
    """Aggregate the author's rows by match and seat before expanding subjects and opponents."""
    _score_columns(table, value, per, by)
    if has_groups is None:
        has_groups = db.execute('select 1 from "groups" limit 1').fetchone() is not None
    by_cols = "".join(f', "{name}"' for name in by)
    split = "".join(f', r."{name}"' for name in by)
    per_expr = f'"{per}"' if per else "1"
    if has_groups:
        joins = """
        r_id as (
            select row_number() over () as _row, * from r
        ),
        teams as (
            select g.run, g.match, g."group", list(s.player order by s.player) as team
            from "groups" g join seats s using (run, match, seat)
            where (g.run, g.match) in (select distinct run, match from r)
            group by all
        ),
        subjects as (
            select r.*, [s.player] as subject from r_id r join seats s using (run, match, seat)
            union all by name
            select r.*, t.team as subject from r_id r join teams t using (run, match, "group")
        ),
        opponents as (
            select distinct x._row, [s.player] as opponent
            from subjects x join seats s
                on s.run = x.run and s.match = x.match and s.seat <> x.seat
            union
            select distinct x._row, t.team
            from subjects x join teams t
                on t.run = x.run and t.match = x.match
                and t."group" <> x."group" and t."group" <> 'all'
        ),
        pairs as (
            select x.*, null::VARCHAR[] as opponent from subjects x
            union all
            select x.*, o.opponent from subjects x join opponents o using (_row)
        )
        """
    else:
        joins = """
        subjects as (
            select r.*, [s.player] as subject from r join seats s using (run, match, seat)
        ),
        match_opponents as (
            select distinct x.run, x.match, x.seat, [s.player] as opponent
            from (select distinct run, match, seat from subjects) x
            join seats s on s.run = x.run and s.match = x.match and s.seat <> x.seat
        ),
        pairs as (
            select x.*, null::VARCHAR[] as opponent from subjects x
            union all
            select x.*, o.opponent from subjects x join match_opponents o using (run, match, seat)
        )
        """
    group_col = ', "group"' if has_groups else ""
    query = f"""
        with r as (
            select run, match, seat {group_col} {by_cols},
                sum(cast("{value}" as DOUBLE)) as _value,
                sum(cast({per_expr} as DOUBLE)) as _per,
                count(*) as _rows
            from "{table}"
            where "{value}" is not null and ({where or "true"})
            group by all
        ), {joins}
        select r.run, r.match, n.environment, r.subject, r.opponent,
            sum(r._value), sum(r._per), sum(r._rows) {split}
        from pairs r join runs n using (run)
        group by all
    """
    totals: dict[tuple[str, str], list[_MatchTotal]] = defaultdict(list)
    for run, match, environment, subject, opponent, num, den, rows, *values in db.execute(
        query
    ).fetchall():
        key = _Compared(
            environment,
            tuple(subject),
            None if opponent is None else tuple(opponent),
            tuple(values),
        )
        totals[(run, match)].append(_MatchTotal(key, num, den, rows))
    return _MatchScores(by, totals)


def _estimate_groups[K](
    units: Mapping[K, Mapping[tuple[str, str], _MatchTotal]],
) -> dict[K, _MatchEstimate]:
    """Estimate every group's ratio and bootstrap interval, batching groups of equal unit count."""
    by_size: dict[int, list[K]] = defaultdict(list)
    for key, matches in units.items():
        by_size[len(matches)].append(key)
    results: dict[K, _MatchEstimate] = {}
    for size, keys in by_size.items():
        # Bound temporary (REPLICATES x chunk) matrix size while vectorizing BLAS multiplies.
        for batch in itertools.batched(keys, 2048):
            numerators = np.empty((size, len(batch)), dtype=np.float64)
            denominators = np.empty((size, len(batch)), dtype=np.float64)
            for col, key in enumerate(batch):
                matches = units[key]
                for row, match_key in enumerate(sorted(matches)):
                    total = matches[match_key]
                    numerators[row, col] = total.numerator
                    denominators[row, col] = total.denominator
            for key, result in zip(
                batch,
                _estimate_ordered(numerators, denominators, denominators.sum(axis=0)),
                strict=True,
            ):
                if result is not None:
                    results[key] = _MatchEstimate(
                        value=result.value,
                        interval=result.interval,
                        rows=sum(total.rows for total in units[key].values()),
                        matches=size,
                    )
    return results


def compare(
    db: duckdb.DuckDBPyConnection,
    *,
    table: str,
    value: str,
    per: str | None = None,
    where: str | None = None,
    by: Sequence[str] = (),
) -> list[Comparison]:
    """Every subject against every opponent, and against all, on `table`'s `value` column.

    The value is sum(`value`) / sum(`per`), or the mean of `value` without
    `per`, over rows matching the SQL condition `where`, split by the columns
    `by`. The 95% interval is a percentile bootstrap resampling whole matches,
    so a match's correlated games move together; its seed is fixed.
    """
    scores = _match_scores(db, table=table, value=value, per=per, where=where, by=by)
    return list(scores.comparisons(scores.totals))


# Draws by count of resampling units, least recently used first.
_drawn: dict[int, npt.NDArray[np.float64]] = {}
_drawn_lock = threading.Lock()


def _weights(n: int) -> npt.NDArray[np.float64]:
    """How often each of `n` resampling units is drawn in each replicate, kept for the next
    call with `n`.

    A page of estimates over many selections asks for a few unit counts again
    and again. Each kept draw holds REPLICATES × n floats (16 kB per unit);
    the least recently used go once the kept draws pass `WEIGHTS_KEPT` floats,
    though the latest is always kept.
    """
    with _drawn_lock:
        weights = _drawn.pop(n, None)
        if weights is None:
            weights = _draw(n)
        _drawn[n] = weights
        while len(_drawn) > 1 and sum(kept.size for kept in _drawn.values()) > WEIGHTS_KEPT:
            del _drawn[next(iter(_drawn))]
    return weights


def _draw(n: int) -> npt.NDArray[np.float64]:
    """Draw how often each of `n` units is drawn in each replicate: fixed by the seed and `n` alone.

    Each replicate draws `n` units uniformly with replacement, counted with
    one `bincount` (a multinomial draw, linear in `n`). Counts are held as
    floats, exact at any `n`, so a matrix product needs no conversion.
    """
    drawn = np.random.default_rng(SEED).integers(0, n, size=(REPLICATES, n))
    drawn += np.arange(REPLICATES)[:, None] * n
    counts = np.bincount(drawn.ravel(), minlength=REPLICATES * n).reshape(REPLICATES, n)
    weights = counts.astype(np.float64)
    weights.setflags(write=False)
    return weights


def _percentiles(
    samples: npt.NDArray[np.float64], percents: Sequence[float]
) -> npt.NDArray[np.float64]:
    """Percents × columns of `samples`' columns ignoring NaN, equal to `np.nanpercentile(axis=0)`.

    Once any value is NaN, numpy takes a 1-D quantile per column; this sorts
    every column at once (NaN sorts last) and interpolates each
    at numpy's default "linear" position, (count - 1) × percent / 100,
    with the same arithmetic. A column of only NaN gives NaN.
    """
    ordered = np.sort(samples, axis=0)
    counts = np.count_nonzero(~np.isnan(samples), axis=0)
    positions = (counts - 1) * (np.asarray(percents, dtype=np.float64) / 100)[:, None]
    below = np.floor(positions)
    gamma = positions - below
    # A position never passes the last value; an empty column's floors to -1, also its last.
    previous = below.astype(np.intp)
    following = np.minimum(previous + 1, counts - 1)
    low = np.take_along_axis(ordered, previous, axis=0)
    high = np.take_along_axis(ordered, following, axis=0)
    step = high - low
    # numpy's `_lerp`: from the nearer end, so an exact neighbour stays exact.
    found: npt.NDArray[np.float64] = np.where(
        gamma >= 0.5, high - step * (1 - gamma), low + step * gamma
    )
    found[:, counts == 0] = np.nan
    return found


@dataclass(frozen=True)
class Estimate:
    """A ratio of totals and its 95% interval, None with fewer than two resampling units."""

    value: float
    interval: tuple[float, float] | None


def estimate(
    keys: Sequence[SupportsRichComparison],
    numerators: npt.ArrayLike,
    denominators: npt.ArrayLike,
) -> list[Estimate | None]:
    """Each column's ratio of totals over units × columns `numerators` and `denominators`.

    A unit is what the bootstrap resamples whole, such as a match,
    so its correlated rows move together. Every column shares one bootstrap:
    one draw of unit weights gives each column's 95% percentile interval.
    Units are ordered by their `keys` before resampling, so the result does
    not depend on the order they were read in; keys must be distinct. A column without opportunities is None: a rate without them
    has no value.
    """
    numerators = np.asarray(numerators, dtype=np.float64)
    denominators = np.asarray(denominators, dtype=np.float64)
    if numerators.ndim != 2 or numerators.shape != denominators.shape:
        raise ValueError(f"units × columns {numerators.shape} and {denominators.shape}")
    if len(numerators) != len(keys):
        raise ValueError(f"{len(keys)} keys for {len(numerators)} units")
    order = sorted(range(len(keys)), key=keys.__getitem__)
    if any(keys[a] == keys[b] for a, b in itertools.pairwise(order)):
        raise ValueError("unit keys repeat")
    return _estimate_ordered(numerators[order], denominators[order], denominators.sum(axis=0))


def _estimate_ordered(
    numerators: npt.NDArray[np.float64],
    denominators: npt.NDArray[np.float64],
    opportunities: npt.NDArray[np.float64],
) -> list[Estimate | None]:
    """Estimate columns whose resampling units are already in deterministic order."""
    held = np.flatnonzero(opportunities)
    numerators, denominators = numerators[:, held], denominators[:, held]
    values = numerators.sum(axis=0) / opportunities[held]
    intervals: list[tuple[float, float] | None] = [None] * len(held)
    if len(numerators) >= 2 and len(held):
        weights = _weights(len(numerators))
        resampled = weights @ denominators
        # A replicate drawing no opportunities for a column has no ratio in it.
        with np.errstate(divide="ignore", invalid="ignore"):
            ratios = np.where(resampled > 0, (weights @ numerators) / resampled, np.nan)
        lows, highs = _percentiles(ratios, (2.5, 97.5))
        intervals = [(float(low), float(high)) for low, high in zip(lows, highs, strict=True)]
    estimates: list[Estimate | None] = [None] * len(opportunities)
    for column, value, interval in zip(held, values, intervals, strict=True):
        estimates[column] = Estimate(float(value), interval)
    return estimates
