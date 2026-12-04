"""Converting an eval run of the per-file layout into blocks, and deleting its files after.

Older eval runs kept a file per fact: `matches/KEY.json`, `tables/TABLE_FILE`
per match or merge, `.removed` notes, and every author file under
`artifacts/`. `convert` reads them once and writes blocks
(`etude.eval.block`) beside them that hold the same match records, each
table's rows of a match from the latest file holding them, and every
artifact as a blob (named by no match). Each block lists the old keys it
replaces, so conversion is incremental: a second pass converts only what an
old writer added since. `delete_files` deletes exactly the replaced keys, and
only once nothing of the old layout is left unconverted in that store.
Readers other than `convert` never read the per-file layout.
"""

from __future__ import annotations

import secrets
import tempfile
from collections.abc import Sequence
from concurrent.futures import ThreadPoolExecutor
from hashlib import sha256
from pathlib import Path
from typing import TYPE_CHECKING

from etude.carriage import EVAL_BLOCK_INDEX
from etude.errors import EtudeError
from etude.eval.block import (
    SEAL_BYTES,
    Block,
    file_key,
    partial_totals,
    per_file,
    quote,
    read,
    sealed,
    write,
)
from etude.eval.records import TABLE_FILE, MatchRecord, Rollup, outcomes
from etude.eval.run import OLD_SEAT
from etude.records import Digest, Record
from etude.run import RunListing, as_storage
from etude.storage import Storage

if TYPE_CHECKING:
    import duckdb

# Reads of a bucket's small files run this many at once.
_READERS = 32


class Conversion(Record):
    """What `convert` wrote for an eval run, over every folder of it in one store."""

    run: str
    blocks: int
    matches: int
    blobs: int
    # Old keys the new blocks replace.
    replaced: int


def convert(
    run: str,
    source: Storage | Path | str,
    *,
    rollups: Sequence[Rollup] = (),
    experiment: str | None = None,
) -> Conversion:
    """Write blocks holding every per-file record of eval run `run` in `source` not yet held.

    Every folder of the run in `source` (a runs directory or bucket) is
    converted in place; the old files stay until `delete_files`. The blocks
    keep `rollups`' partial totals, as `evaluate` resuming the run with them would.
    """
    # Load DuckDB only when converting evaluations.
    import duckdb  # noqa: PLC0415

    storage = as_storage(source)
    blocks: list[Block] = []
    db = duckdb.connect()
    try:
        for folder, names in _run_files(storage, run, experiment).items():
            with tempfile.TemporaryDirectory(prefix="etude-convert-") as scratch:
                blocks += _convert(storage, folder, names, db, Path(scratch), rollups)
    finally:
        db.close()
    return Conversion(
        run=run,
        blocks=len(blocks),
        matches=sum(len(block.matches) for block in blocks),
        blobs=sum(len(block.blobs) for block in blocks),
        replaced=sum(len(block.replaces) for block in blocks),
    )


def delete_files(run: str, source: Storage | Path | str, *, experiment: str | None = None) -> int:
    """Delete the per-file records of eval run `run` in `source` that its blocks there replace.

    Refuses with `EtudeError("eval_files_not_converted")`, deleting nothing,
    while any folder of the run in `source` keeps an old file no block there
    replaces: convert, and deliver the blocks, first. Returns how many were deleted.
    """
    storage = as_storage(source)
    doomed: list[str] = []
    for folder, names in _run_files(storage, run, experiment).items():
        replaced = _replaced(storage, folder, names)
        left = [name for name in names if _old(name) and name not in replaced]
        if left:
            raise EtudeError("eval_files_not_converted", 409) from ValueError(
                f"{folder}: {len(left)} files no block replaces, such as {left[0]}"
            )
        doomed += [folder + name for name in names if name in replaced]
    for each in doomed:
        storage.delete(each)
    return len(doomed)


def _run_files(storage: Storage, run: str, experiment: str | None) -> dict[str, list[str]]:
    """Select one declared identity, refusing ambiguous names before any writes."""
    if "/" in run:
        label, run = run.rsplit("/", 1)
        if experiment not in (None, label):
            raise EtudeError("run_experiment_conflict", 409)
        experiment = label
    listing = RunListing.read(storage, run=run)
    identities = listing.declarations
    selected = [
        item
        for item in identities
        if experiment in (None, item.file.experiment) and item.file.members is None
    ]
    if len({item.file.experiment for item in selected}) > 1:
        raise EtudeError("run_experiment_ambiguous", 409, detail="supply --experiment")
    if len({item.key for item in selected}) > 1:
        raise EtudeError("ambiguous_run", 409, detail=f"{run}; choose a directory or bucket")
    folders = tuple(folder for item in selected for folder in item.folders)
    if not identities and experiment is None:
        # Pre-declaration historical folders have no experiment to select.
        folders = tuple(listing.folders.get(run, []))
    return {folder: list(listing.names_in(folder)) for folder in folders}


def _replaced(storage: Storage, folder: str, names: Sequence[str]) -> set[str]:
    """The old files the folder's blocks replace."""
    return {name for each in sealed(names) for name in read(storage, folder, each).replaces}


def _old(name: str) -> bool:
    """A file of the per-file layout: a record, a table file, a `.removed` note or an artifact."""
    return (
        per_file(name)
        or (name.startswith("tables/") and name.endswith(".removed"))
        or name.startswith("artifacts/")
    )


def _convert(
    storage: Storage,
    folder: str,
    names: Sequence[str],
    db: duckdb.DuckDBPyConnection,
    scratch: Path,
    rollups: Sequence[Rollup],
) -> list[Block]:
    """Blocks for the folder's old files no block replaces yet, delivered to it."""
    replaced = _replaced(storage, folder, names)
    old = sorted(name for name in names if _old(name) and name not in replaced)
    if not old:
        return []
    copies = scratch / "old"

    def fetch(name: str) -> None:
        target = copies / name
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(storage.get(folder + name))

    with ThreadPoolExecutor(_READERS) as readers:
        list(readers.map(fetch, old))
    retired = {
        line
        for name in old
        if name.endswith(".removed")
        for line in (copies / name).read_text().split("\n")
        if line
    }
    records = outcomes(
        MatchRecord.model_validate_json((copies / name).read_bytes())
        for name in old
        if name.startswith("matches/") and name.endswith(".json")
    )
    tables: dict[str, list[Path]] = {}
    for name in old:
        if (parsed := TABLE_FILE.match(name)) and name not in retired:
            tables.setdefault(parsed[1], []).append(copies / name)
    latest: dict[str, Sequence[Path]] = {
        table: [_latest_rows(db, table, paths, scratch)] for table, paths in tables.items()
    }
    held = sorted(records.values(), key=lambda r: (r.wall_ms, r.match.key))
    partials: dict[str, Sequence[Path]] = {}
    for rollup in rollups:
        target = scratch / "rollups" / f"{rollup.name}.parquet"
        target.parent.mkdir(parents=True, exist_ok=True)
        if partial_totals(db, rollup, latest, [r.match for r in held], target):
            partials[rollup.name] = [target]
    artifacts = [name for name in old if name.startswith("artifacts/")]
    packs = _packs(copies, artifacts)
    root = scratch / "run"
    blocks: list[Block] = []
    for index, (blobs, packed) in enumerate(packs or [({}, [])]):
        first = index == 0
        replaces = [name for name in old if not name.startswith("artifacts/")] if first else []
        block = write(
            root,
            secrets.token_hex(6),
            held if first else [],
            latest if first else {},
            blobs,
            db,
            replaces=[*replaces, *packed],
            rollups=rollups,
            partials=partials if first else {},
        )
        _deliver(storage, folder, root, block)
        blocks.append(block)
    return blocks


def _latest_rows(
    db: duckdb.DuckDBPyConnection, table: str, paths: Sequence[Path], scratch: Path
) -> Path:
    """One file of a table's rows, each match's from the latest file holding it, in today's columns.

    Every file of a table lies in one folder, so their paths order as their
    names do: by write time. Rows written before the seat was called `seat`
    name it `player`, and a `seat` beside it is the game's own, now `game_seat`.
    """
    target = scratch / "latest" / f"{table}.parquet"
    target.parent.mkdir(parents=True, exist_ok=True)
    files = ", ".join(quote(path) for path in paths)
    rows = f"read_parquet([{files}], union_by_name = true, filename = true)"
    columns = {column for column, *_ in db.execute(f"describe select * from {rows}").fetchall()}
    renamed = ""
    if OLD_SEAT in columns:
        if {"seat", "game_seat"} <= columns:
            raise EtudeError("old_table_has_seat_and_game_seat", 422) from ValueError(table)
        moves = {OLD_SEAT: "seat", "seat": "game_seat"}
        renamed = " rename (" + ", ".join(
            f'"{old}" as {new}' for old, new in moves.items() if old in columns) + ")"  # fmt: skip
    db.execute(
        f"copy (select * exclude (filename){renamed} from {rows}"
        " qualify filename = max(filename) over (partition by match))"
        f" to {quote(target)} (format parquet)"
    )
    return target


def _packs(copies: Path, artifacts: Sequence[str]) -> list[tuple[dict[Digest, Path], list[str]]]:
    """The artifacts as blobs, in packs of at most `SEAL_BYTES` each, with the names each holds."""
    packs: list[tuple[dict[Digest, Path], list[str]]] = []
    size = 0
    for name in artifacts:
        path = copies / name
        length = path.stat().st_size
        if not packs or (size + length > SEAL_BYTES and packs[-1][0]):
            packs.append(({}, []))
            size = 0
        blobs, held = packs[-1]
        blobs.setdefault(sha256(path.read_bytes()).hexdigest(), path)
        held.append(name)
        size += length
    return packs


def _deliver(storage: Storage, folder: str, root: Path, block: Block) -> None:
    """Send a written block to the run's folder: its data, then its index."""
    for file in [*block.files, EVAL_BLOCK_INDEX]:
        storage.put_file(folder + file_key(block.name, file), root / file_key(block.name, file))
