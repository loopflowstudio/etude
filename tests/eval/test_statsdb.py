"""An experiment's kept database: scoped to the experiment, caught up by reading only what arrived."""

from __future__ import annotations

import json
import os
import shutil
import sys
import threading
import time
from pathlib import Path

import duckdb
import pytest

from etude.cache import Artifact, Cache, Fetched
from etude.call import Function
from etude.checkpoints import CheckpointRecord, CheckpointRef
from etude.deadline import limit_time, remaining
from etude.errors import EtudeError
from etude.eval import block, query
from etude.eval.convert import convert
from etude.eval.match import environment
from etude.eval.query import compare, statsdb
from etude.eval.records import Benchmark, CheckpointPlayer, Code, Match, Rollup, Seating
from etude.eval.result import Tables
from etude.eval.tournament import evaluating, played, scores
from etude.eval.worker import Play
from etude.jobs import EvalGroup, Evaluation, hold_group
from etude.records import ArtifactRef, RunRecord
from etude.storage import DirectoryStorage
from tests.eval.games import play, play_game_seats
from tests.eval.per_file import write_per_file
from tests.eval.playing import play_matches
from tests.eval.stored import stored_inference
from tests.run.storage import MeasuredStorage

DUEL = environment("duel")


def pair(tmp_path: Path) -> tuple[Code, Code]:
    script = tmp_path / "scripted.py"
    script.write_text("def act(state): return 0\n")
    return (
        Code(name="strong", source=[script], config={"strength": 2}),
        Code(name="weak", source=[script], config={"strength": 1}),
    )


def deals(players: tuple[Code, Code], *numbers: int) -> list[Match]:
    return [Match(players=players, config={"deal": deal}, games=2) for deal in numbers]


def held(experiment: str, bucket: DirectoryStorage) -> tuple[int, int, int]:
    """Runs, matches and plays rows in the experiment's database."""
    db = statsdb(experiment, bucket)
    try:
        found = db.sql(
            "select (select count(*) from runs), (select count(*) from matches),"
            " (select count(*) from plays)"
        ).fetchone()
        assert found is not None
        return found
    finally:
        db.close()


def test_an_experiment_holds_its_own_eval_runs_only(tmp_path: Path) -> None:
    bucket = DirectoryStorage(tmp_path / "bucket")
    players = pair(tmp_path)
    for experiment, run, numbers in (
        ("cards", "a", (0, 1)),
        ("cards", "b", (2,)),
        ("other", "c", (3,)),
    ):
        play_matches(experiment=experiment, environment=DUEL, play=play, matches=deals(players, *numbers),
                 run=run, directory=tmp_path / run, storages=[bucket])  # fmt: skip
    # Every run of the experiment, joined; another experiment's run is not.
    assert held("cards", bucket) == (2, 3, 3 * 2 * 2)
    assert held("other", bucket) == (1, 1, 2 * 2)
    with pytest.raises(EtudeError) as refused:
        statsdb("../cards", bucket)
    assert refused.value.code == "unsafe_run_or_experiment_name"


def test_opening_again_reads_only_what_arrived(tmp_path: Path) -> None:
    bucket = DirectoryStorage(tmp_path / "bucket")
    players = pair(tmp_path)
    # This compact run owns cards/, alongside the later cards/b run.
    play_matches(experiment="cards", environment=DUEL, play=play, matches=deals(players, 0, 1, 2),
             run="cards", directory=tmp_path / "a", storages=[bucket])  # fmt: skip
    first = MeasuredStorage(bucket)
    statsdb("cards", first).close()
    assert first.listings == 1 and first.requests > 0

    # Nothing new: one listing, and no file read again.
    unchanged = MeasuredStorage(bucket)
    db = statsdb("cards", unchanged)
    assert (unchanged.listings, unchanged.requests) == (1, 0)
    assert db.sql("select count(*) from matches").fetchone() == (3,)
    db.close()

    # One match more, in a run of its own: its declaration, environment, record, two
    # tables and how it ended.
    play_matches(experiment="cards", environment=DUEL, play=play, matches=deals(players, 3),
             run="b", directory=tmp_path / "b", storages=[bucket])  # fmt: skip
    grown = MeasuredStorage(bucket)
    db = statsdb("cards", grown)
    assert (grown.listings, grown.requests) == (1, 1 + 1 + 1 + 2 + 1)
    assert db.sql("select count(*), count(distinct run) from matches").fetchone() == (4, 2)
    assert db.sql("select count(*) from plays").fetchone() == (4 * 2 * 2,)
    db.close()


def test_a_reused_folder_rebinds_while_a_visible_copy_keeps_its_run(tmp_path: Path) -> None:
    source = DirectoryStorage(tmp_path / "bucket")
    players = pair(tmp_path)
    first, second = tmp_path / "first", tmp_path / "second"
    for directory, deal in ((first, 1), (second, 2)):
        play_matches(
            experiment="cards", environment=DUEL, play=play,
            matches=deals(players, deal), run="a", directory=directory,
        )  # fmt: skip
    first, second = first / "cards/a", second / "cards/a"
    original, replacement = RunRecord.read(first), RunRecord.read(second)
    assert original and original.uid and replacement and replacement.uid
    live = source.root / "cards/a"
    archive = source.root / "archive/cards/a"
    shutil.copytree(first, live)
    rollup = Rollup(name="held_hits", table="plays", by=(), sums={"hits": "hits"})
    statsdb("cards", source, rollups=(rollup,)).close()

    def projected(
        store: DirectoryStorage | MeasuredStorage, *, rebuild: bool = False
    ) -> list[tuple[str, int]]:
        with statsdb("cards", store, rebuild=rebuild, rollups=(rollup,) if rebuild else ()) as db:
            matches = db.sql("select run, config.deal::int from matches order by 2").fetchall()
            assert dict(db.sql("select run, hits from held_hits").fetchall()) == {
                run: 8 for run, _ in matches
            }
            return matches

    assert projected(source) == [(original.uid, 1)]
    expected = [(original.uid, 1), (replacement.uid, 2)]
    with statsdb("cards", source) as previous:
        shutil.copytree(first, archive)
        shutil.rmtree(live)
        shutil.copytree(second, live)
        assert projected(source) == expected
        assert previous.sql("select distinct run from matches").fetchall() == [(original.uid,)]
    assert projected(source) == projected(source, rebuild=True) == expected
    shutil.rmtree(archive)
    expected = [(replacement.uid, 2)]
    assert projected(source) == projected(source, rebuild=True) == expected


class Asked(MeasuredStorage):
    """Storage that also counts reads asked for, a missing object's included."""

    def __init__(self, storage: DirectoryStorage) -> None:
        super().__init__(storage)
        self.asked: list[str] = []

    def get(self, key: str) -> bytes:
        self.asked.append(key)
        return super().get(key)


def test_a_folder_listed_without_a_declaration_is_not_asked_for_one(tmp_path: Path) -> None:
    bucket = DirectoryStorage(tmp_path / "bucket")
    play_matches(experiment="cards", environment=DUEL, play=play, matches=deals(pair(tmp_path), 0),
             run="a", directory=tmp_path / "a", storages=[bucket])  # fmt: skip
    # A launcher's journal beside the run can hold folders shaped like a run's.
    bucket.put("a/attempts/a1/share/blocks/block.json", b"{}")
    statsdb("cards", bucket).close()
    again = Asked(bucket)
    statsdb("cards", again).close()
    assert (again.listings, again.asked) == (1, [])


def test_a_run_that_has_not_ended_is_partial(tmp_path: Path) -> None:
    bucket = DirectoryStorage(tmp_path / "bucket")
    players = pair(tmp_path)
    for run, numbers in (("a", (0,)), ("b", (1, 2))):
        play_matches(experiment="cards", environment=DUEL, play=play, matches=deals(players, *numbers),
                 run=run, directory=tmp_path / run, storages=[bucket])  # fmt: skip
    # Killed mid-pass, `b` delivered its blocks but never wrote how it ended.
    (bucket.root / "cards" / "b" / "outcome.json").unlink()
    db = statsdb("cards", bucket)
    assert db.sql("select name, state from runs order by name").fetchall() == [
        ("a", "finished"),
        ("b", None),
    ]
    assert db.sql(
        "select count(*) from matches join runs using (run) where name = 'b'"
    ).fetchone() == (2,)
    db.close()


def test_a_replaced_outcome_rebuilds_the_cache_and_keeps_scores(tmp_path: Path) -> None:
    source = DirectoryStorage(tmp_path / "bucket")
    play_matches(
        experiment="cards", environment=DUEL, play=play, matches=deals(pair(tmp_path), 1),
        run="a", directory=tmp_path / "a", storages=[source],
    )  # fmt: skip
    with statsdb("cards", source) as before:
        assert before.sql("select state from runs").fetchone() == ("finished",)
        source.put("cards/a/outcome.json", b'{"state":"failed","counters":{}}')
        with statsdb("cards", source) as warm, statsdb("cards", source, rebuild=True) as rebuilt:
            for db in (warm, rebuilt):
                assert db.sql("select state from runs").fetchone() == ("failed",)
                assert db.sql("select count(*) from plays").fetchone() == (4,)
        assert before.sql("select state from runs").fetchone() == ("finished",)


def test_a_match_counts_once_from_the_latest_block_holding_it(tmp_path: Path) -> None:
    bucket = DirectoryStorage(tmp_path / "bucket")
    play_matches(experiment="cards", environment=DUEL, play=play, matches=deals(pair(tmp_path), 0, 1),
             run="a", directory=tmp_path / "a", storages=[bucket])  # fmt: skip
    assert held("cards", bucket) == (1, 2, 2 * 2 * 2)
    # The same matches arrive again, in a later block and in an earlier one, as a
    # replayed run's may: each match's rows come from one block.
    index = next(key for key in bucket.keys("cards/a/blocks/") if key.endswith("/block.json"))
    folder = bucket.root / index.removesuffix("/block.json")
    written, writer = folder.name.split(".")
    for at in (int(written) + 1, int(written) - 1):
        shutil.copytree(folder, folder.with_name(f"{at:020d}.{writer}"))
        assert held("cards", bucket) == (1, 2, 2 * 2 * 2)


def broken(match: Match) -> Tables:
    raise RuntimeError("engine crashed")


def test_a_failed_match_retried_counts_once_as_done(tmp_path: Path) -> None:
    bucket = DirectoryStorage(tmp_path / "bucket")
    matches = deals(pair(tmp_path), 0)

    with pytest.raises(EtudeError):
        play_matches(experiment="cards", environment=DUEL, play=broken, matches=matches, run="a",
                 directory=tmp_path / "a", storages=[bucket])  # fmt: skip
    db = statsdb("cards", bucket)
    [(state, error)] = db.sql("select state, error from matches").fetchall()
    assert state == "failed"
    assert error.splitlines()[0] == "RuntimeError: engine crashed"
    db.close()
    play_matches(experiment="cards", environment=DUEL, play=play, matches=matches, run="a",
             directory=tmp_path / "a", storages=[bucket])  # fmt: skip
    db = statsdb("cards", bucket)
    assert db.sql("select state from matches").fetchall() == [("done",)]
    assert db.sql("select count(*) from seats").fetchone() == (2,)
    db.close()


def test_a_match_two_runs_played_counts_from_the_later_under_its_latest_name(
    tmp_path: Path,
) -> None:
    bucket = DirectoryStorage(tmp_path / "bucket")
    ref = CheckpointRef(
        address="hf://lab/a.pt",
        artifact=ArtifactRef(uri="hf://lab/a.pt", sha256="ab" * 32),
    )
    _, rival = pair(tmp_path)
    # One model, renamed between runs: a name is part of no key.
    for run, name in (("first", "early"), ("second", "late")):
        model = CheckpointPlayer(name=name, checkpoint=ref, config={"strength": 3})
        play_matches(experiment="cards", environment=DUEL, play=play, run=run,
                 matches=[Match(players=(model, rival), config={"deal": 0}, games=2)],
                 directory=tmp_path / run, storages=[bucket])  # fmt: skip
    db = statsdb("cards", bucket)
    try:
        assert db.sql(
            "select name, newest from matches join runs using (run) order by name"
        ).fetchall() == [
            ("first", 2),
            ("second", 1),
        ]
        found = db.sql("select name, names from players where kind = 'model'").fetchone()
        assert found is not None
        assert (found[0], json.loads(found[1])) == ("late", ["late", "early"])
    finally:
        db.close()


def test_a_kept_database_is_rebuilt_on_request_or_for_another_schema(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    bucket = DirectoryStorage(tmp_path / "bucket")
    play_matches(experiment="cards", environment=DUEL, play=play, matches=deals(pair(tmp_path), 0),
             run="a", directory=tmp_path / "a", storages=[bucket])  # fmt: skip
    statsdb("cards", bucket).close()
    for rebuild in (True, False):
        if not rebuild:
            monkeypatch.setattr(query, "SCHEMA", query.SCHEMA + 1)
        measured = MeasuredStorage(bucket)
        db = statsdb("cards", measured, rebuild=rebuild)
        # Everything is read again from the store, which stays the authority.
        assert measured.requests > 0
        assert db.sql("select count(*) from plays").fetchone() == (2 * 2,)
        db.close()


def _as_published(folder: Path) -> None:
    """Rewrite an eval run as published etude-sdk stored it: `agents`, and seats as `player`."""
    for file in folder.glob("matches/*.json"):
        record = json.loads(file.read_text())
        players = record["match"].pop("players")
        record["match"]["agents"] = [
            {"key": {"checkpoint": None, "code": each["name"], "recorded": None,
                     "config": each["config"]},
             "name": each["name"], "artifact": None, "version": each["version"]}
            for each in players
        ]  # fmt: skip
        file.write_text(json.dumps(record))
    for file in folder.glob("tables/*.parquet"):
        # Its rows named the game's own seat, if any, `seat`.
        columns = [name for name, *_ in duckdb.sql(f"describe from '{file}'").fetchall()]
        renamed = "seat as player" + (", game_seat as seat" if "game_seat" in columns else "")
        duckdb.sql(
            f"copy (select * rename ({renamed}) from read_parquet('{file}'))"
            f" to '{file}' (format parquet)"
        )


def _published(tmp_path: Path, play: Play) -> tuple[Path, Path]:
    """Run `a` played as blocks (`now`), and the same run as published etude-sdk stored it, converted."""
    players = pair(tmp_path)
    now = tmp_path / "now"
    play_matches(experiment="cards", environment=DUEL, play=play, run="a",
             matches=deals(players, 0, 1, 2), directory=now)  # fmt: skip
    published = tmp_path / "published"
    write_per_file(now / "cards/a", published / "a")
    _as_published(published / "a")
    assert all(
        '"agents"' in file.read_text() for file in (published / "a" / "matches").glob("*.json")
    )
    convert("a", published)
    return now, published


def test_eval_runs_published_etude_sdk_stored_read_as_players_and_seats(tmp_path: Path) -> None:
    now, published = (statsdb("cards", folder) for folder in _published(tmp_path, play))
    assert published.sql("select count(*) from plays where seat is not null").fetchone() == (
        3 * 2 * 2,
    )
    assert published.sql("select name, kind from players order by name").fetchall() == [
        ("strong", "code"),
        ("weak", "code"),
    ]
    assert compare(published, table="plays", value="won") == compare(
        now, table="plays", value="won"
    )


def test_a_published_table_with_the_games_own_seat_keeps_each_players_rows(tmp_path: Path) -> None:
    now, published = (statsdb("cards", folder) for folder in _published(tmp_path, play_game_seats))
    rows = (
        "select p.name, x.game, x.game_seat, x.won from plays x join seats s"
        " using (run, match, seat) join players p using (player) order by all"
    )
    assert published.sql(rows).fetchall() == now.sql(rows).fetchall()
    assert {seat for (seat,) in now.sql("select distinct game_seat from plays").fetchall()} == {
        0,
        1,
    }


class _PandasLookups:
    """Counts every search of the import path for pandas (it is not installed here)."""

    def __init__(self) -> None:
        self.count = 0

    def find_spec(self, name: str, path: object, target: object = None) -> None:
        if name == "pandas":
            self.count += 1


def test_pandas_lookups_do_not_grow_with_the_matches_played_and_held(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # DuckDB looks for pandas for each Python value a statement takes as a parameter;
    # without pandas installed, each look searches the import path. Rows reach DuckDB
    # as files instead, so playing looks never and holding a fixed few times.
    lookups = _PandasLookups()
    monkeypatch.setattr(sys, "meta_path", [lookups, *sys.meta_path])

    def counted(matches: int) -> tuple[int, int]:
        bucket = DirectoryStorage(tmp_path / f"bucket-{matches}")
        players = pair(tmp_path)
        lookups.count = 0
        play_matches(experiment="cards", environment=DUEL, play=play,
                 matches=deals(players, *range(matches)), run="a",
                 directory=tmp_path / f"run-{matches}", storages=[bucket])  # fmt: skip
        played = lookups.count
        assert held("cards", bucket) == (1, matches, matches * 2 * 2)
        return played, lookups.count - played

    few, many = counted(2), counted(3)
    assert few[0] == many[0] == 0
    assert few[1] == many[1]


def test_same_named_eval_runs_keep_each_experiments_results(tmp_path: Path) -> None:
    source = DirectoryStorage(tmp_path / "runs")
    players = pair(tmp_path)
    for experiment, numbers in (("one", (0,)), ("two", (1, 2))):
        play_matches(
            experiment=experiment,
            environment=DUEL,
            play=play,
            matches=deals(players, *numbers),
            run="a",
            directory=tmp_path / "runs" / experiment,
        )
    assert held("one", source) == (1, 1, 4)
    assert held("two", source) == (1, 2, 8)
    # Each database remembers folder declarations independently. Reopening
    # either experiment reads no source objects, even with colliding names.
    for experiment in ("one", "two"):
        measured = MeasuredStorage(source)
        statsdb(experiment, measured).close()
        assert (measured.listings, measured.requests) == (1, 0)


@pytest.mark.parametrize("sealed_rollup", [False, True])
def test_legacy_checkpoint_keys_keep_matches_tables_and_rollups_together(
    tmp_path: Path, sealed_rollup: bool
) -> None:
    bucket = DirectoryStorage(tmp_path / "bucket")
    legacy = CheckpointRef(
        address="base@0/checkpoints/updates-100.pt",
        artifact=ArtifactRef(uri="s3://weights/updates-100.pt", sha256="0" * 64),
    )
    direct = stored_inference(config={"strength": 1})
    tournament = Benchmark(
        name="legacy",
        environment=DUEL,
        seatings=(
            Seating(
                name="anchor",
                players=(direct, Code(name="fixed", config={"strength": 0})),
                configs=({},),
                games=2,
            ),
        ),
        rollups=(
            Rollup(name="wins", table="plays", by=("player", "opponents"), sums={"won": "won"}),
        )
        if sealed_rollup
        else (),
    )
    with evaluating(
        tournament,
        experiment="cards",
        checkpoint=legacy,
        run="before",
        directory=tmp_path / "evals",
        storages=[bucket],
    ) as active:
        active.play(play)
    qualified = CheckpointRef.model_validate(legacy.model_dump(), context={"experiment": "cards"})
    now = tournament.model_copy(update={"rollups": ()})
    result = played(now, experiment="cards", checkpoints=(qualified,), storages=[bucket])
    assert not result.new and len(result.delivered) == 1
    requested = Rollup(name="wins", table="plays", by=("player", "opponents"), sums={"won": "won"})
    with statsdb("cards", bucket, rollups=[requested]) as db:
        assert db.sql(
            "select distinct checkpoint from players where checkpoint is not null"
        ).fetchall() == [(qualified.key,)]
        assert db.sql("select count(*) from plays join matches using (run, match)").fetchone() == (
            4,
        )
        assert db.sql("select player from wins where player like 'checkpoint:%'").fetchall() == [
            (direct.player(qualified).key,)
        ]
        assert db.execute(
            "select opponents from wins where player = ?",
            [Code(name="fixed", config={"strength": 0}).key],
        ).fetchone() == ([direct.player(qualified).key],)
        assert (
            scores(db, "legacy", table="plays", value="won")[0].points[0].checkpoint
            == qualified.key
        )


def test_legacy_queued_evaluation_keeps_its_workers_original_checkpoint_identity(
    tmp_path: Path,
) -> None:
    legacy = CheckpointRef(
        address="base@0/checkpoints/updates-100.pt",
        artifact=ArtifactRef(uri="s3://weights/updates-100.pt", sha256="0" * 64),
    )
    direct = stored_inference(config={"strength": 1})
    tournament = Benchmark(
        name="queued",
        environment=DUEL,
        seatings=(
            Seating(
                name="anchor",
                players=(direct, Code(name="fixed", config={"strength": 0})),
                configs=({},),
                games=2,
            ),
        ),
    )
    with evaluating(
        tournament, experiment="cards", checkpoint=legacy, directory=tmp_path
    ) as active:
        assert active.play(play).played == 1
    spec = Evaluation.model_validate(
        dict(
            tournament=tournament,
            experiment="cards",
            play=Function(module="tests.eval.games", name="play"),
            checkpoints=(
                CheckpointRecord(
                    run="base@0", experiment="cards", ordinal=1, at={}, artifact=legacy.artifact
                ),
            ),
            matches=tuple(tournament.seatings[0].matches(legacy)),
        )
    )
    (result,) = hold_group(EvalGroup(evaluations=(spec,)), directory=tmp_path)
    assert result.played == 0 and result.skipped == 1


def test_statsdb_allows_concurrent_readers_and_catches_up_while_a_reader_is_open(
    tmp_path: Path,
) -> None:
    bucket = DirectoryStorage(tmp_path / "bucket")
    players = pair(tmp_path)
    play_matches(
        experiment="cards",
        environment=DUEL,
        play=play,
        matches=deals(players, 0, 1),
        run="a",
        directory=tmp_path / "a",
        storages=[bucket],
    )
    with statsdb("cards", bucket) as reader_one, statsdb("cards", bucket) as reader_two:
        assert reader_one.sql("select count(*) from matches").fetchone() == (2,)
        assert reader_two.sql("select count(*) from matches").fetchone() == (2,)
        # New results arrive while readers hold the previous snapshot open.
        play_matches(
            experiment="cards",
            environment=DUEL,
            play=play,
            matches=deals(players, 2),
            run="b",
            directory=tmp_path / "b",
            storages=[bucket],
        )
        with statsdb("cards", bucket) as updated:
            assert updated.sql("select count(*) from matches").fetchone() == (3,)
        # Existing readers keep reading their snapshot undisturbed.
        assert reader_one.sql("select count(*) from matches").fetchone() == (2,)

    # Orphaned generation files older than the sweep window are cleaned on the next catch-up.
    kept = query._kept_path("cards", bucket)
    stale = kept.with_name(f"{kept.stem}.g1.999999.duckdb")
    stale.write_bytes(b"orphan")
    old = time.time() - 120
    os.utime(stale, (old, old))
    play_matches(
        experiment="cards",
        environment=DUEL,
        play=play,
        matches=deals(players, 3),
        run="c",
        directory=tmp_path / "c",
        storages=[bucket],
    )
    with statsdb("cards", bucket) as swept:
        assert swept.sql("select count(*) from matches").fetchone() == (4,)
    assert not stale.exists()


class _TrackedConnection:
    """Wrap a DuckDB connection to count commits/checkpoints and optionally interrupt after N."""

    def __init__(
        self,
        db: duckdb.DuckDBPyConnection,
        *,
        interrupt_after_checkpoints: int | None = None,
    ) -> None:
        self.db = db
        self.commits = 0
        self.checkpoints = 0
        self._interrupt_after = interrupt_after_checkpoints

    def execute(self, statement: str, parameters: object = None) -> duckdb.DuckDBPyConnection:
        lower = statement.strip().lower()
        if lower == "commit":
            self.commits += 1
        elif lower == "checkpoint":
            self.checkpoints += 1
        result = (
            self.db.execute(statement)
            if parameters is None
            else self.db.execute(statement, parameters)
        )
        if lower == "checkpoint" and self._interrupt_after is not None:
            if self.checkpoints >= self._interrupt_after:
                raise RuntimeError("interrupted after chunk")
        return result

    def __getattr__(self, name: str) -> object:
        return getattr(self.db, name)


def test_catch_up_commits_in_chunks_and_resumes_in_place_after_interrupt(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(block, "SEAL_SECONDS", 0.0)
    monkeypatch.setattr(query, "_CATCH_UP_CHUNK", 3)

    bucket = DirectoryStorage(tmp_path / "bucket")
    players = pair(tmp_path)
    # Seed an existing database so subsequent catch-up runs in place.
    play_matches(
        experiment="cards",
        environment=DUEL,
        play=play,
        matches=deals(players, 0),
        run="seed",
        directory=tmp_path / "seed",
        storages=[bucket],
    )
    statsdb("cards", bucket).close()

    # Add 8 new blocks across two runs (5 + 3): ceil(8 / 3) = 3 chunks.
    play_matches(
        experiment="cards",
        environment=DUEL,
        play=play,
        matches=deals(players, 1, 2, 3, 4, 5),
        run="a",
        directory=tmp_path / "a",
        storages=[bucket],
    )
    play_matches(
        experiment="cards",
        environment=DUEL,
        play=play,
        matches=deals(players, 6, 7, 8),
        run="b",
        directory=tmp_path / "b",
        storages=[bucket],
    )

    connect = duckdb.connect
    opened: list[_TrackedConnection] = []

    def interrupting(
        path: Path, *, read_only: bool = False
    ) -> duckdb.DuckDBPyConnection | _TrackedConnection:
        conn = connect(path, read_only=read_only)
        if read_only:
            return conn
        tracked = _TrackedConnection(conn, interrupt_after_checkpoints=1)
        opened.append(tracked)
        return tracked

    first_pass = MeasuredStorage(bucket)
    with monkeypatch.context() as patched:
        patched.setattr(duckdb, "connect", interrupting)
        with pytest.raises(RuntimeError, match="interrupted after chunk"):
            statsdb("cards", first_pass)
    assert sum(conn.commits for conn in opened) == 1
    assert sum(conn.checkpoints for conn in opened) == 1

    # The committed first chunk left a complete, readable database holding 1 + 3 = 4 matches.
    kept = query._kept_path("cards", bucket)
    with connect(kept.resolve(), read_only=True) as partial:
        assert partial.sql("select count(*) from matches").fetchone() == (4,)
        assert partial.sql("select name, state from runs where name = 'a'").fetchall() == [
            ("a", None)
        ]

    # Resuming reads only the remaining blocks and finishes in the remaining chunks.
    resumed_conns: list[_TrackedConnection] = []

    def counting(
        path: Path, *, read_only: bool = False
    ) -> duckdb.DuckDBPyConnection | _TrackedConnection:
        conn = connect(path, read_only=read_only)
        if read_only:
            return conn
        tracked = _TrackedConnection(conn)
        resumed_conns.append(tracked)
        return tracked

    second_pass = MeasuredStorage(bucket)
    with monkeypatch.context() as patched:
        patched.setattr(duckdb, "connect", counting)
        db = statsdb("cards", second_pass)
    try:
        assert db.sql("select count(*) from matches").fetchone() == (9,)
        assert db.sql("select count(*) from plays").fetchone() == (9 * 4,)
        assert db.sql("select name, state from runs order by name").fetchall() == [
            ("a", "finished"),
            ("b", "finished"),
            ("seed", "finished"),
        ]
    finally:
        db.close()

    total_commits = sum(conn.commits for conn in [*opened, *resumed_conns])
    assert total_commits >= 8 // 3 + 1
    # Every object was fetched at most once across the interrupted and resumed passes combined.
    combined_got = [*first_pass.got, *second_pass.got]
    assert len(combined_got) == len(set(combined_got))
    # 2 runs x (run.json + environment.json + outcome.json) + 8 blocks x (block.json + 2 tables).
    assert first_pass.requests + second_pass.requests == 2 * 3 + 8 * 3
    assert second_pass.requests < first_pass.requests + second_pass.requests

    # Reopening once caught up reads nothing.
    steady = MeasuredStorage(bucket)
    statsdb("cards", steady).close()
    assert (steady.listings, steady.requests) == (1, 0)


def test_new_generation_catch_up_publishes_only_after_completing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(block, "SEAL_SECONDS", 0.0)
    monkeypatch.setattr(query, "_CATCH_UP_CHUNK", 2)

    bucket = DirectoryStorage(tmp_path / "bucket")
    players = pair(tmp_path)
    play_matches(
        experiment="cards",
        environment=DUEL,
        play=play,
        matches=deals(players, 0),
        run="seed",
        directory=tmp_path / "seed",
        storages=[bucket],
    )
    connect = duckdb.connect

    def interrupting(
        path: Path, *, read_only: bool = False
    ) -> duckdb.DuckDBPyConnection | _TrackedConnection:
        conn = connect(path, read_only=read_only)
        if read_only:
            return conn
        return _TrackedConnection(conn, interrupt_after_checkpoints=1)

    # Holding an open reader forces catch-up into a new snapshot generation.
    with statsdb("cards", bucket) as reader:
        play_matches(
            experiment="cards",
            environment=DUEL,
            play=play,
            matches=deals(players, 1, 2, 3, 4),
            run="a",
            directory=tmp_path / "a",
            storages=[bucket],
        )
        with monkeypatch.context() as patched:
            patched.setattr(duckdb, "connect", interrupting)
            with pytest.raises(RuntimeError, match="interrupted after chunk"):
                statsdb("cards", bucket)
        assert reader.sql("select count(*) from matches").fetchone() == (1,)
        kept = query._kept_path("cards", bucket)
        with connect(kept.resolve(), read_only=True) as still_old:
            assert still_old.sql("select count(*) from matches").fetchone() == (1,)


def test_catch_up_fetches_concurrently_with_deadline_context_and_thread_safe_cache(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(block, "SEAL_SECONDS", 0.0)
    bucket = DirectoryStorage(tmp_path / "bucket")
    players = pair(tmp_path)
    play_matches(
        experiment="cards",
        environment=DUEL,
        play=play,
        matches=deals(players, *range(6)),
        run="a",
        directory=tmp_path / "a",
        storages=[bucket],
    )

    cache = Cache(tmp_path / "cache")
    seen_threads: set[int] = set()
    deadline_propagated: list[bool] = []
    lock = threading.Lock()
    barrier = threading.Barrier(2)
    barrier_hit = False

    class _CachedStorage(MeasuredStorage):
        def get(self, key: str) -> bytes:
            nonlocal barrier_hit

            with lock:
                seen_threads.add(threading.get_ident())
                deadline_propagated.append(remaining() is not None)
                wait_for_peer = key.endswith("/block.json") and not barrier_hit
            if wait_for_peer:
                try:
                    barrier.wait(timeout=2.0)
                    with lock:
                        barrier_hit = True
                except threading.BrokenBarrierError:
                    pass
            body = super().get(key)
            artifact = Artifact(location=self.uri(key), immutable=True)

            class _Source:
                def read(self, start: int, end: int | None, etag: str | None) -> Fetched:
                    return Fetched(body=body, etag="v1")

                def changed(self, etag: str) -> Fetched | None:
                    return None

                def reused(self, size_bytes: int, start: int | None, end: int | None) -> None:
                    pass

            return cache.read(artifact, _Source())

    measured = _CachedStorage(bucket)
    with limit_time(60.0):
        db = statsdb("cards", measured)
    try:
        assert db.sql("select count(*) from matches").fetchone() == (6,)
    finally:
        db.close()
    assert len(seen_threads) >= 2
    assert all(deadline_propagated)
    # Re-reading all cached entries verifies `_stamps` survived concurrent updates cleanly.
    assert len(measured.got) == len(set(measured.got))


def test_cold_start_catch_up_resumes_from_committed_chunks_after_interrupt(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(block, "SEAL_SECONDS", 0.0)
    monkeypatch.setattr(query, "_CATCH_UP_CHUNK", 3)

    bucket = DirectoryStorage(tmp_path / "bucket")
    players = pair(tmp_path)
    play_matches(
        experiment="cards",
        environment=DUEL,
        play=play,
        matches=deals(players, *range(7)),
        run="a",
        directory=tmp_path / "a",
        storages=[bucket],
    )

    kept = query._kept_path("cards", bucket)
    assert not kept.exists()
    connect = duckdb.connect
    write_opens = 0

    def interrupting(
        path: Path, *, read_only: bool = False
    ) -> duckdb.DuckDBPyConnection | _TrackedConnection:
        nonlocal write_opens
        conn = connect(path, read_only=read_only)
        if read_only:
            return conn
        write_opens += 1
        # Write open 1 publishes the empty schema; write open 2 catches up in place.
        if write_opens == 2:
            return _TrackedConnection(conn, interrupt_after_checkpoints=1)
        return _TrackedConnection(conn)

    first_pass = MeasuredStorage(bucket)
    with monkeypatch.context() as patched:
        patched.setattr(duckdb, "connect", interrupting)
        with pytest.raises(RuntimeError, match="interrupted after chunk"):
            statsdb("cards", first_pass)

    # The first chunk of the cold start stayed committed on disk.
    assert kept.exists()
    with connect(kept.resolve(), read_only=True) as partial:
        assert partial.sql("select count(*) from matches").fetchone() == (3,)
        assert partial.sql("select name, state from runs").fetchall() == [("a", None)]

    # Reopening catches up only the remaining 4 blocks without re-fetching the first 3.
    second_pass = MeasuredStorage(bucket)
    with statsdb("cards", second_pass) as db:
        assert db.sql("select count(*) from matches").fetchone() == (7,)
        assert db.sql("select name, state from runs").fetchall() == [("a", "finished")]

    first_blocks = [key for key in first_pass.got if key.endswith("/block.json")]
    second_blocks = [key for key in second_pass.got if key.endswith("/block.json")]
    assert len(first_blocks) == 3
    assert len(second_blocks) == 4
    assert set(first_blocks).isdisjoint(second_blocks)
    combined = [*first_pass.got, *second_pass.got]
    assert len(combined) == len(set(combined))


def test_private_generation_runs_summaries_once_at_end(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(block, "SEAL_SECONDS", 0.0)
    monkeypatch.setattr(query, "_CATCH_UP_CHUNK", 2)

    bucket = DirectoryStorage(tmp_path / "bucket")
    players = pair(tmp_path)
    play_matches(
        experiment="cards",
        environment=DUEL,
        play=play,
        matches=deals(players, *range(6)),
        run="a",
        directory=tmp_path / "a",
        storages=[bucket],
    )

    real_summaries = query._summaries
    calls = 0

    def counted_summaries(db: duckdb.DuckDBPyConnection) -> None:
        nonlocal calls
        calls += 1
        real_summaries(db)

    monkeypatch.setattr(query, "_summaries", counted_summaries)

    # Cold start catches up in place (empty init + 3 chunks -> 4 summary builds).
    with statsdb("cards", bucket) as db:
        assert db.sql("select count(*) from matches").fetchone() == (6,)
    assert calls == 4

    # Private rebuild runs summaries once at the end across all 3 chunks.
    calls = 0
    with statsdb("cards", bucket, rebuild=True) as db:
        assert db.sql("select count(*) from matches").fetchone() == (6,)
        assert db.sql("select name, state from runs").fetchall() == [("a", "finished")]
    assert calls == 1

    # Held-reader catch-up also uses a private generation and runs summaries once.
    calls = 0
    with statsdb("cards", bucket) as reader:
        play_matches(
            experiment="cards",
            environment=DUEL,
            play=play,
            matches=deals(players, 6, 7, 8, 9),
            run="b",
            directory=tmp_path / "b",
            storages=[bucket],
        )
        with statsdb("cards", bucket) as updated:
            assert updated.sql("select count(*) from matches").fetchone() == (10,)
            assert reader.sql("select count(*) from matches").fetchone() == (6,)
    assert calls == 1
