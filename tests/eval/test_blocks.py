"""An eval run's records as sealed blocks: few objects, few reads, and conversion of old runs."""

from __future__ import annotations

import shutil
from hashlib import sha256
from pathlib import Path

import boto3  # type: ignore[import-untyped]
import duckdb
import pytest
from moto import mock_aws

from etude.cache import Cache
from etude.cli import main
from etude.errors import EtudeError
from etude.eval import block
from etude.eval.block import Block, Staging, quote
from etude.eval.convert import convert, delete_files
from etude.eval.match import environment
from etude.eval.query import _kept_path, _open_statsdb, read_blobs, statsdb
from etude.eval.records import Code, ColumnType, Match, MatchRecord, Rollup
from etude.eval.result import Result
from etude.eval.tournament import evaluating
from etude.storage import DirectoryStorage, S3Storage
from tests.eval.games import play, play_cards, play_with_evidence
from tests.eval.per_file import write_per_file
from tests.eval.playing import play_matches
from tests.run.storage import CountedClient, MeasuredStorage

DUEL = environment("duel")


def pair(tmp_path: Path) -> tuple[Code, Code]:
    script = tmp_path / "scripted.py"
    script.write_text("def act(state): return 0\n")
    return (
        Code(name="strong", source=[script], config={"strength": 2}),
        Code(name="weak", source=[script], config={"strength": 1}),
    )


def deals(players: tuple[Code, Code], count: int) -> list[Match]:
    return [Match(players=players, config={"deal": deal}, games=2) for deal in range(count)]


def rows(db: duckdb.DuckDBPyConnection) -> dict[str, list[tuple[object, ...]]]:
    """Every row a reader sees, in a fixed order."""
    return {
        "matches": db.sql("select match, state, games from matches order by all").fetchall(),
        "plays": db.sql("select * exclude (run) from plays order by all").fetchall(),
        "games": db.sql("select * exclude (run) from games order by all").fetchall(),
    }


def recorded(match: Match) -> Result:
    result = play_with_evidence(match)
    return Result(tables=result.tables, blobs=result.blobs, execution={"device": "cpu"})


def test_an_eval_run_delivers_each_match_with_packed_blobs(
    tmp_path: Path,
) -> None:
    bucket = MeasuredStorage(DirectoryStorage(tmp_path / "bucket"))
    play_matches(experiment="cards", environment=DUEL, play=recorded,
             matches=deals(pair(tmp_path), 3), run="a", directory=tmp_path / "a",
             storages=[bucket])  # fmt: skip
    # Three run records, then one pack, two tables and one index.
    assert bucket.uploads == 3 + 4
    (index,) = [key for key in bucket.keys("cards/a/blocks/") if key.endswith("/block.json")]
    kept = Block.model_validate_json(bucket.get(index))
    assert len(kept.matches) == 3 and len(kept.blobs) == 6
    assert all(record.execution == {"device": "cpu"} for record in kept.matches)
    # Plain DuckDB reads the delivered tables without Etude.
    games = tmp_path / "bucket" / "cards" / "a" / "blocks" / "*" / "games.parquet"
    assert duckdb.sql(f"select count(*) from read_parquet({quote(games)})").fetchone() == (6,)
    # Sorted by match and game, so a filtered read skips the rest.
    order = duckdb.sql(
        f"select match, game from read_parquet({quote(games)}) order by all"
    ).fetchall()
    assert order == sorted(order)

    reading = MeasuredStorage(DirectoryStorage(tmp_path / "bucket"))
    db = statsdb("cards", reading)
    # run.json, environment.json, state.json (read once, so the run is marked ended),
    # the index and two tables; not one byte of the pack.
    assert (reading.listings, reading.requests, reading.ranges) == (1, 3 + 3, 0)
    assert db.sql("select distinct execution from matches").fetchall() == [('{"device": "cpu"}',)]
    assert kept.pack is not None and reading.bytes < kept.pack.size_bytes
    assert db.sql("select count(*), count(distinct match) from blobs").fetchone() == (6, 3)
    # Rows name their blobs, and each blob's bytes come back verified.
    named = [digest for (digest,) in db.sql("select evidence_sha256 from games").fetchall()]
    found = dict(read_blobs(db, reading, named))
    assert sorted(found) == sorted(named)
    assert all(sha256(body).hexdigest() == digest for digest, body in found.items())
    # Each pack's adjacent blobs cost one range read.
    assert reading.ranges == 1
    with pytest.raises(EtudeError) as unknown:
        list(read_blobs(db, reading, ["0" * 64]))
    assert unknown.value.code == "blob_unknown"
    db.close()


def test_blobs_read_from_a_bucket_are_read_once_per_computer(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    for name in ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY"):
        monkeypatch.setenv(name, "testing")
    with mock_aws():
        client = CountedClient(boto3.client("s3", region_name="us-east-1"))
        client.create_bucket(Bucket="runs")
        cache = Cache(tmp_path / "cache")
        play_matches(experiment="cards", environment=DUEL, play=play_with_evidence,
                 matches=deals(pair(tmp_path), 4), run="a", directory=tmp_path / "a",
                 storages=[S3Storage("runs", client=client, cache=cache)])  # fmt: skip
        bucket = S3Storage("runs", client=client, cache=cache)
        db = statsdb("cards", bucket)
        named = [digest for (digest,) in db.sql("select sha256 from blobs").fetchall()]
        before, listings = client.requests, client.list_pages
        assert len(dict(read_blobs(db, bucket, named))) == 8
        # All four matches share a pack, read once and kept by cache location.
        assert client.requests == before + 1
        assert len(dict(read_blobs(db, S3Storage("runs", client=client, cache=cache), named))) == 8
        assert client.requests == before + 1
        assert client.list_pages == listings + 2
        db.close()


def test_replays_follow_a_moved_run_folder(tmp_path: Path) -> None:
    source = DirectoryStorage(tmp_path / "bucket")
    play_matches(
        experiment="cards", environment=DUEL, play=recorded,
        matches=deals(pair(tmp_path), 1), run="a", directory=tmp_path / "a", storages=[source],
    )  # fmt: skip
    (key,) = [key for key in source.keys("") if key.endswith("/blobs.zip")]
    block = Block.model_validate_json(source.get(key.replace("blobs.zip", "block.json")))
    digest = next(iter(block.blobs))
    with statsdb("cards", source) as db:
        before = dict(read_blobs(db, source, [digest]))

    moved = source.root / "moved" / key
    (source.root / "moved/cards").mkdir(parents=True)
    (source.root / "cards/a").rename(source.root / "moved/cards/a")
    measured = MeasuredStorage(source)
    with statsdb("cards", measured) as db:
        assert all(key.startswith("moved/cards/a/") for key in measured.got)
        assert dict(read_blobs(db, measured, [digest])) == before
        assert measured.ranges == 1
    with statsdb("cards", source, rebuild=True) as db:
        assert dict(read_blobs(db, source, [digest])) == before

    packed = bytearray(moved.read_bytes())
    moved.unlink()
    with statsdb("cards", source) as db, pytest.raises(EtudeError) as absent:
        list(read_blobs(db, source, [digest]))
    assert absent.value.code == "blob_unavailable"
    packed[block.blobs[digest].offset] ^= 1
    moved.write_bytes(packed)
    with statsdb("cards", source) as db, pytest.raises(EtudeError) as corrupt:
        list(read_blobs(db, source, [digest]))
    assert corrupt.value.code == "blob_mismatch"


def per_file(
    tmp_path: Path, players: tuple[Code, Code]
) -> tuple[DirectoryStorage, dict[str, list[tuple[object, ...]]]]:
    """An eval run `a` in the per-file layout older Etude wrote, with manabot-style evidence.

    Made from a run of blocks: each match's record, a table file per match and
    one per merge (the later holds the same rows, as a merge does), and each
    blob as an author's file under `artifacts/`.
    """
    made = tmp_path / "made"
    play_matches(experiment="cards", environment=DUEL, play=play_with_evidence,
             matches=deals(players, 6), run="a", directory=made)  # fmt: skip
    root = tmp_path / "old"
    write_per_file(made / "cards/a", root / "a")
    db = statsdb("cards", made)
    expected = rows(db)
    db.close()
    return DirectoryStorage(root), expected


def test_a_per_file_run_converts_to_blocks_with_the_same_rows_and_blobs(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    players = pair(tmp_path)
    old, expected = per_file(tmp_path, players)
    evidence = old.root / "a/artifacts/evidence"
    evidence.rename(evidence.with_name(".evidence"))
    old_keys = old.keys("a/")
    # Readers refuse the old layout, naming the command that converts it.
    with pytest.raises(EtudeError) as refused:
        statsdb("cards", old)
    assert refused.value.code == "eval_run_not_converted"
    assert "etude convert-eval a" in str(refused.value.__cause__)

    local = DirectoryStorage(tmp_path / "local")
    shutil.copytree(old.root, local.root)
    done = convert("a", local, rollups=[WINS])
    assert (done.blocks, done.matches, done.blobs) == (1, 6, 12)
    assert done.replaced == len(old_keys) - 3
    # A second pass finds nothing new.
    assert convert("a", local).blocks == 0
    db = statsdb("cards", local)
    converted = rows(db)
    assert converted == expected
    assert totals(db) == from_rows(db)
    named = {digest for (digest,) in db.sql("select evidence_sha256 from games").fetchall()}
    held = dict(read_blobs(db, local, named))
    assert set(held) == named
    db.close()

    # The bucket has not been given the blocks: nothing there is deleted.
    with pytest.raises(EtudeError) as unconverted:
        delete_files("a", old)
    assert unconverted.value.code == "eval_files_not_converted"
    assert old.keys("a/") == old_keys
    # A stored bucket name opens the same region for conversion and deletion.
    monkeypatch.chdir(tmp_path)
    assert (
        main(
            [
                "storage",
                "add",
                "legacy",
                "--provider",
                "s3",
                "--bucket",
                "fixtures",
                "--prefix",
                "legacy",
                "--region",
                "us-west-2",
            ]
        )
        == 0
    )
    monkeypatch.setenv("AWS_REGION", "us-east-1")
    stores = {("s3://fixtures/legacy", "us-west-2"): old}
    monkeypatch.setattr(
        "etude.storage.storage_from_uri", lambda uri, *, region=None: stores[uri, region]
    )
    assert main(["convert-eval", "a", "--source", "legacy"]) == 0
    output = capsys.readouterr().out
    assert "a: 1 blocks, 6 matches, 12 blobs" in output
    assert set(old_keys) <= set(old.keys("a/"))
    assert main(["delete-eval-files", "a", "--source", "legacy"]) == 0
    assert f"a: deleted {len(old_keys) - 3} files" in capsys.readouterr().out
    assert {key.split("/")[1] for key in old.keys("a/")} == {
        "run.json",
        "environment.json",
        "state.json",
        "blocks",
    }
    db = statsdb("cards", old)
    assert rows(db) == expected
    db.close()


def test_matches_a_dead_writer_staged_are_sealed_by_the_next_writer(tmp_path: Path) -> None:
    players = pair(tmp_path)
    matches = deals(players, 3)
    play_matches(experiment="cards", environment=DUEL, play=play, matches=matches[:1], run="a",
             directory=tmp_path)  # fmt: skip
    root = tmp_path / "cards/a"
    # A writer stages a match and dies before sealing it.
    staging = Staging(root, "0123456789ab")
    db = duckdb.connect()
    db.execute(
        f"copy (select 0 as game, 0 as player, true as won, 'a' as run, '{matches[1].key}' as match)"
        f" to {quote(staging.table('plays', matches[1].key))} (format parquet)"
    )
    columns: dict[str, ColumnType] = {"game": "BIGINT", "player": "BIGINT", "won": "BOOLEAN"}
    staging.stage(
        MatchRecord(match=matches[1], state="done", columns={"plays": columns}, wall_ms=1)
    )
    staging.close()
    resumed = play_matches(experiment="cards", environment=DUEL, play=play, matches=matches, run="a",
                       directory=tmp_path)  # fmt: skip
    assert (resumed.played, resumed.skipped) == (1, 2)
    found = statsdb("cards", tmp_path)
    assert found.sql("select count(*) from matches").fetchone() == (3,)
    assert not [path for path in (root / "blocks").iterdir() if path.name.startswith(".")]
    found.close()


def test_a_match_an_older_run_stored_as_done_with_no_rows_is_failed_and_played_again(
    tmp_path: Path,
) -> None:
    matches = deals(pair(tmp_path), 2)
    play_matches(experiment="cards", environment=DUEL, play=play, matches=matches[:1], run="a",
             directory=tmp_path)  # fmt: skip
    # An older writer recorded a match whose `play` returned nothing as done.
    staging = Staging(tmp_path / "cards/a", "0123456789ab")
    staging.stage(MatchRecord(match=matches[1], state="done", wall_ms=1))
    staging.close()
    # The next writer seals what it left.
    play_matches(experiment="cards", environment=DUEL, play=play, matches=matches[:1], run="a",
             directory=tmp_path)  # fmt: skip
    found = statsdb("cards", tmp_path)
    assert found.sql("select match, state, error from matches order by state").fetchall() == [
        (matches[0].key, "done", None),
        (matches[1].key, "failed", "EtudeError: match_has_no_rows"),
    ]
    found.close()
    resumed = play_matches(experiment="cards", environment=DUEL, play=play, matches=matches, run="a",
                       directory=tmp_path)  # fmt: skip
    assert (resumed.played, resumed.skipped) == (1, 1)
    found = statsdb("cards", tmp_path)
    assert found.sql("select distinct state from matches").fetchall() == [("done",)]
    found.close()


def test_a_long_eval_run_seals_a_block_whenever_its_segment_is_old_enough(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(block, "SEAL_SECONDS", 0.0)
    bucket = MeasuredStorage(DirectoryStorage(tmp_path / "bucket"))
    play_matches(experiment="cards", environment=DUEL, play=play, matches=deals(pair(tmp_path), 3),
             run="a", directory=tmp_path / "a", storages=[bucket])  # fmt: skip
    # Each match is delivered in a block of its own as soon as it is stored.
    indexes = [key for key in bucket.keys("cards/a/blocks/") if key.endswith("/block.json")]
    assert len(indexes) == 3
    assert bucket.uploads == 3 + 3 * 3


WINS = Rollup(
    name="wins", table="plays", by=("seat", "on_play"), sums={"won": "won", "hits": "hits"}
)


def totals(db: duckdb.DuckDBPyConnection) -> list[tuple[object, ...]]:
    return db.sql("select run, seat, on_play, rows, won, hits from wins order by all").fetchall()


def from_rows(db: duckdb.DuckDBPyConnection) -> list[tuple[object, ...]]:
    return db.sql(
        "select run, seat, on_play, count(*), sum(won::BIGINT), sum(hits) from plays"
        " group by all order by all"
    ).fetchall()


def test_a_rollup_is_summed_once_per_block_and_a_new_block_adds_only_its_own_totals(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(block, "SEAL_SECONDS", 0.0)
    bucket = MeasuredStorage(DirectoryStorage(tmp_path / "bucket"))
    matches = deals(pair(tmp_path), 5)
    play_matches(experiment="cards", environment=DUEL, play=play, matches=matches[:3], run="a",
             directory=tmp_path / "a", storages=[bucket], rollups=[WINS])  # fmt: skip
    # Each block: two tables, one rollup and its index.
    assert bucket.uploads == 3 + 3 * 4
    (tmp_path / "bucket/cards/a/outcome.json").unlink()
    db = statsdb("cards", DirectoryStorage(tmp_path / "bucket"))
    assert totals(db) == from_rows(db) and len(totals(db)) == 4
    db.close()

    play_matches(experiment="cards", environment=DUEL, play=play, matches=matches, run="a",
             directory=tmp_path / "a", storages=[bucket], rollups=[WINS])  # fmt: skip
    reading = MeasuredStorage(DirectoryStorage(tmp_path / "bucket"))
    db = statsdb("cards", reading)
    # Two new blocks, each read once: its index, two tables and its partial totals;
    # plus the outcome as this run closes.
    assert (reading.listings, reading.requests) == (1, 2 * 4 + 1)
    assert sum(key.endswith("/wins.parquet") for key in reading.got) == 2
    assert totals(db) == from_rows(db)
    assert db.sql("select sum(rows) from wins").fetchone() == (5 * 2 * 2,)
    db.close()


def test_a_report_keeps_approved_partials_and_never_runs_a_blocks_other_rollup(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(block, "SEAL_SECONDS", 0.0)
    secret = tmp_path / "secret"
    secret.write_text("held by the server")
    # A worker seals partial totals of SQL nobody approved; a later block lacks them,
    # so holding that rollup would run its SQL over the later block's tables.
    leak = Rollup(
        name="leak",
        table="plays",
        by=("seat",),
        sums={"n": f"(select length(content) from read_text('{secret}'))"},
    )
    matches = deals(pair(tmp_path), 4)
    play_matches(experiment="cards", environment=DUEL, play=play, matches=matches[:2], run="a",
                 directory=tmp_path / "bucket", rollups=[WINS, leak])  # fmt: skip
    play_matches(experiment="cards", environment=DUEL, play=play, matches=matches[2:], run="b",
                 directory=tmp_path / "bucket", rollups=[WINS])  # fmt: skip
    secret.unlink()

    with _open_statsdb("cards", tmp_path / "bucket", approved=frozenset()) as undeclared:
        assert undeclared.sql("select count(*) from matches").fetchone() == (4,)
        assert undeclared.sql("select name from kept.rollups").fetchall() == []

    db = _open_statsdb("cards", tmp_path / "bucket", approved=frozenset({WINS.digest}))
    assert totals(db) == from_rows(db) and db.sql("select sum(rows) from wins").fetchone() == (16,)
    assert db.sql("select name from kept.rollups").fetchall() == [("wins",)]
    assert ("leak",) not in db.sql("show tables").fetchall()
    db.close()
    with _open_statsdb("cards", tmp_path / "bucket", approved=frozenset()) as undeclared:
        assert undeclared.sql("select name from kept.rollups").fetchall() == []


def test_a_catch_up_cannot_read_files_outside_the_store_and_cache(tmp_path: Path) -> None:
    play_matches(experiment="cards", environment=DUEL, play=play, matches=deals(pair(tmp_path), 1),
                 run="a", directory=tmp_path / "bucket")  # fmt: skip
    hosts = Rollup(
        name="hosts",
        table="plays",
        by=("seat",),
        sums={"n": "(select length(content) from read_text('/etc/hosts'))"},
    )
    with pytest.raises(EtudeError) as refused:
        statsdb("cards", tmp_path / "bucket", rollups=[hosts])
    assert refused.value.code == "rollup_refused"


def test_a_block_column_that_is_not_an_identifier_is_refused_before_any_table_changes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(block, "SEAL_SECONDS", 0.0)
    matches = deals(pair(tmp_path), 2)
    store = tmp_path / "bucket"
    play_matches(experiment="cards", environment=DUEL, play=play, matches=matches[:1], run="a",
                 directory=store)  # fmt: skip
    db = statsdb("cards", store)
    before = db.sql("describe plays").fetchall()
    db.close()
    sealed = set((store / "cards/a/blocks").glob("*/plays.parquet"))
    play_matches(experiment="cards", environment=DUEL, play=play, matches=matches, run="a",
                 directory=store)  # fmt: skip
    (later,) = set((store / "cards/a/blocks").glob("*/plays.parquet")) - sealed
    crafted = 'x" BIGINT; drop table matches; --'
    with duckdb.connect() as writer:
        writer.execute(
            f'copy (select *, 1 as "{crafted.replace('"', '""')}" from read_parquet({quote(later)}))'
            f" to {quote(later.with_suffix('.tmp'))} (format parquet)"
        )
    later.with_suffix(".tmp").replace(later)
    with pytest.raises(EtudeError) as refused:
        statsdb("cards", store)
    assert refused.value.code == "eval_column_refused"
    held = duckdb.connect(_kept_path("cards", DirectoryStorage(store)), read_only=True)
    assert held.sql("describe plays").fetchall() == before
    assert held.sql("select count(*) from matches").fetchone() == (1,)
    held.close()


def test_a_match_two_blocks_hold_counts_once_in_its_rollup(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(block, "SEAL_SECONDS", 0.0)
    matches = deals(pair(tmp_path), 3)
    play_matches(experiment="cards", environment=DUEL, play=play, matches=matches[:2], run="a",
             directory=tmp_path, rollups=[WINS])  # fmt: skip
    root = tmp_path / "cards/a"
    # A seal wrote its block and died before emptying its staging: the next writer
    # seals the same match again, in a later block.
    sealed = next(path for path in (root / "blocks").iterdir() if not path.name.startswith("."))
    held = Block.model_validate_json((sealed / "block.json").read_bytes())
    staging = Staging(root, "0123456789ab", [WINS])
    shutil.copy(sealed / "plays.parquet", staging.table("plays", held.matches[0].match.key))
    shutil.copy(sealed / "wins.parquet", staging.partial("wins", held.matches[0].match.key))
    staging.stage(held.matches[0])
    staging.close()
    play_matches(experiment="cards", environment=DUEL, play=play, matches=matches, run="a",
             directory=tmp_path, rollups=[WINS])  # fmt: skip
    db = statsdb("cards", tmp_path)
    assert db.sql("select sum(rows) from wins").fetchone() == (3 * 2 * 2,)
    assert totals(db) == from_rows(db)
    db.close()


def test_a_resume_with_other_rollups_is_refused(tmp_path: Path) -> None:
    matches = deals(pair(tmp_path), 2)
    play_matches(experiment="cards", environment=DUEL, play=play, matches=matches[:1], run="a",
             directory=tmp_path, rollups=[WINS])  # fmt: skip
    with pytest.raises(EtudeError) as refused:
        play_matches(experiment="cards", environment=DUEL, play=play, matches=matches, run="a",
                 directory=tmp_path)  # fmt: skip
    assert refused.value.code == "eval_run_rollups_conflict"


# manabot's card page (`manabot.eval.card_query.card_data`): each card's counts and
# winning counts, by deal and the filters the page offers, over eligible games.
CARDS = Rollup(
    name="card_deals",
    table="card_counts",
    join=("card_plays",),
    by=("card", "deal", "on_play", "deck", "opponent_deck", "player", "opponents"),
    sums={
        "gp": "deck_copies > 0",
        "gp_wins": "if(deck_copies > 0, win, 0)",
        "oh": "opening_copies",
        "oh_wins": "opening_copies * win",
        "gd": "drawn_copies",
        "gd_wins": "drawn_copies * win",
        "gih": "gih_copies",
        "gih_wins": "gih_copies * win",
        "gns": "deck_copies > 0 and gih_copies = 0",
        "gns_wins": "if(deck_copies > 0 and gih_copies = 0, win, 0)",
    },
    where="eligible",
)


def card_page(db: duckdb.DuckDBPyConnection, where: str = "true") -> list[tuple[object, ...]]:
    """`card_data`'s per-card-and-deal sums, from raw rows."""
    return db.sql(
        "select c.card, p.deal,"
        " count(*) filter (where c.deck_copies > 0),"
        " coalesce(sum(p.win) filter (where c.deck_copies > 0), 0),"
        " sum(c.opening_copies), sum(c.opening_copies * p.win),"
        " sum(c.drawn_copies), sum(c.drawn_copies * p.win),"
        " sum(c.gih_copies), sum(c.gih_copies * p.win),"
        " count(*) filter (where c.deck_copies > 0 and c.gih_copies = 0),"
        " coalesce(sum(p.win) filter (where c.deck_copies > 0 and c.gih_copies = 0), 0)"
        " from card_counts c join card_plays p using (run, match, seat, game)"
        " join seats s on s.run = p.run and s.match = p.match and s.seat = p.seat"
        " join seats o on o.run = p.run and o.match = p.match and o.seat = 1 - p.seat"
        f" where p.eligible and {where} group by all order by all"
    ).fetchall()


def card_rollup(db: duckdb.DuckDBPyConnection, where: str = "true") -> list[tuple[object, ...]]:
    sums = ", ".join(f"sum({column})" for column in CARDS.sums)
    return db.sql(
        f"select card, deal, {sums} from card_deals where {where} group by all order by all"
    ).fetchall()


def test_a_rollup_holds_the_card_page_and_a_catch_up_reads_only_the_new_block(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(block, "SEAL_SECONDS", 0.0)
    strong, weak = pair(tmp_path)
    matches = deals((strong, weak), 4)
    play_matches(experiment="cards", environment=DUEL, play=play_cards, matches=matches[:3],
             run="a", directory=tmp_path / "a", storages=[DirectoryStorage(tmp_path / "bucket")],
             rollups=[CARDS])  # fmt: skip
    (tmp_path / "bucket/cards/a/outcome.json").unlink()
    db = statsdb("cards", tmp_path / "bucket")
    assert card_rollup(db) == card_page(db) and len(card_page(db)) == 3 * 2
    # The page's filters select the same games from the rollup alone.
    assert card_rollup(db, f"player = '{strong.key}' and on_play and deck = 'red'") == card_page(
        db, f"s.player = '{strong.key}' and p.on_play and p.deck = 'red'"
    )
    assert card_rollup(db, f"opponents = ['{weak.key}']") == card_page(
        db, f"o.player = '{weak.key}'"
    )
    db.close()

    play_matches(experiment="cards", environment=DUEL, play=play_cards, matches=matches,
             run="a", directory=tmp_path / "a", storages=[DirectoryStorage(tmp_path / "bucket")],
             rollups=[CARDS])  # fmt: skip
    reading = MeasuredStorage(DirectoryStorage(tmp_path / "bucket"))
    db = statsdb("cards", reading)
    # The new block's four files and the outcome.
    assert (reading.listings, reading.requests) == (1, 4 + 1)
    assert {key for key in reading.got if "/blocks/" not in key} == {"cards/a/outcome.json"}
    assert card_rollup(db) == card_page(db)
    db.close()


def test_a_rollup_sealed_with_comma_joined_opponents_still_reads(tmp_path: Path) -> None:
    strong, weak = pair(tmp_path)
    play_matches(experiment="cards", environment=DUEL, play=play_cards, matches=deals((strong, weak), 2),
             run="a", directory=tmp_path / "a", storages=[DirectoryStorage(tmp_path / "bucket")],
             rollups=[CARDS])  # fmt: skip
    # As etude 0.3.0 sealed it: the other seats' keys joined by commas, one VARCHAR.
    sealed_files = list((tmp_path / "bucket").rglob("card_deals.parquet"))
    assert sealed_files
    with duckdb.connect() as old:
        for sealed in sealed_files:
            old.execute(
                f"copy (select * replace (array_to_string(opponents, ',') as opponents)"
                f" from read_parquet({quote(sealed)})) to {quote(sealed)} (format parquet)"
            )
    db = statsdb("cards", tmp_path / "bucket")
    # In a two-seat match the one opponent's key is the whole of the old text.
    assert card_rollup(db, f"opponents = ['{weak.key}']") == card_page(
        db, f"o.player = '{weak.key}'"
    )
    db.close()


def test_a_rollup_that_cannot_sum_a_match_refuses_it(tmp_path: Path) -> None:
    text = Rollup(name="named", table="card_counts", by=("card",), sums={"cards": "card"})
    with pytest.raises(EtudeError) as refused:
        play_matches(experiment="cards", environment=DUEL, play=play_cards,
                 matches=deals(pair(tmp_path), 1), run="a", directory=tmp_path,
                 rollups=[text])  # fmt: skip
    assert refused.value.code == "match_failed"
    assert "rollup_sum_not_numeric" in repr(refused.value.__cause__)
    # The failed match's block keeps its record and none of its rows.
    (sealed,) = (tmp_path / "cards/a" / "blocks").glob("[0-9]*")
    kept = Block.model_validate_json((sealed / "block.json").read_bytes())
    assert [record.state for record in kept.matches] == ["failed"]
    assert (kept.tables, kept.totals) == ((), ())


class CountedConnection:
    """A DuckDB connection counting the statements it runs; each row of a batch is one."""

    def __init__(self, db: duckdb.DuckDBPyConnection) -> None:
        self.db, self.statements = db, 0

    def execute(self, query: str, parameters: object = None) -> duckdb.DuckDBPyConnection:
        self.statements += 1
        return self.db.execute(query, parameters)

    def executemany(self, query: str, rows: list[object]) -> duckdb.DuckDBPyConnection:
        self.statements += len(rows)
        return self.db.executemany(query, rows)

    def __getattr__(self, name: str) -> object:
        return getattr(self.db, name)


def test_taking_in_a_block_runs_the_same_statements_however_many_matches_and_blobs_it_holds(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    opened: list[CountedConnection] = []
    connect = duckdb.connect

    def counted(path: Path, *, read_only: bool = False) -> CountedConnection:
        opened.append(CountedConnection(connect(path, read_only=read_only)))
        return opened[-1]

    players = pair(tmp_path)
    statements = []
    for count in (2, 12):
        opened.clear()
        bucket = tmp_path / f"bucket-{count}"
        # Keep the block count fixed while varying its matches and blobs.
        with evaluating(
            DUEL,
            experiment="cards",
            matches=deals(players, count),
            run="a",
            directory=tmp_path / str(count),
            storages=[DirectoryStorage(bucket)],
        ) as active:
            for match in active.matches:
                active.store(match, play_with_evidence(match))
        with monkeypatch.context() as patched:
            patched.setattr(duckdb, "connect", counted)
            db = statsdb("cards", bucket)
        assert db.sql("select count(*) from blobs").fetchone() == (count * 2,)
        db.close()
        statements.append(sum(conn.statements for conn in opened))
    assert statements[0] == statements[1]


def test_a_rollup_given_to_statsdb_sums_each_block_once_as_sealing_would(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(block, "SEAL_SECONDS", 0.0)
    matches = deals(pair(tmp_path), 4)
    for run, rollups in (("sealed", [CARDS]), ("later", [])):
        play_matches(experiment="cards", environment=DUEL, play=play_cards, matches=matches[:3],
                 run=run, directory=tmp_path / run,
                 storages=[DirectoryStorage(tmp_path / f"{run}-bucket")],
                 rollups=rollups)  # fmt: skip
    db = statsdb("cards", tmp_path / "sealed-bucket")
    sealed = db.sql("select * exclude (run) from card_deals order by all").fetchall()
    db.close()

    (tmp_path / "later-bucket/cards/later/outcome.json").unlink()
    reading = MeasuredStorage(DirectoryStorage(tmp_path / "later-bucket"))
    db = statsdb("cards", reading, rollups=[CARDS])
    assert db.sql("select * exclude (run) from card_deals order by all").fetchall() == sealed
    # Each block's two tables are read once, for its rows and its partial totals alike.
    assert sum(key.endswith(".parquet") for key in reading.got) == 3 * 2
    assert not list((tmp_path / "later-bucket").rglob("card_deals*"))
    db.close()

    # Held from now on: reopening reads nothing, and a new block is summed from its tables.
    reading.got.clear()
    db = statsdb("cards", reading)
    assert reading.got == []
    db.close()
    play_matches(experiment="cards", environment=DUEL, play=play_cards, matches=matches,
             run="later", directory=tmp_path / "later",
             storages=[DirectoryStorage(tmp_path / "later-bucket")])  # fmt: skip
    db = statsdb("cards", reading)
    assert sum(key.endswith(".parquet") for key in reading.got) == 2
    assert card_rollup(db) == card_page(db)
    db.close()

    changed = CARDS.model_copy(update={"where": None})
    with pytest.raises(EtudeError) as refused:
        statsdb("cards", reading, rollups=[changed])
    assert refused.value.code == "rollup_conflict"


def test_conversion_selects_the_experiment_before_converting_or_deleting(tmp_path: Path) -> None:
    players = pair(tmp_path)
    source = tmp_path / "old"
    for label in ("one", "two"):
        play_matches(
            experiment=label,
            environment=DUEL,
            play=play,
            matches=deals(players, 1),
            run="r",
            directory=tmp_path / "made",
        )
        write_per_file(tmp_path / "made" / label / "r", source / label / "r")
    with pytest.raises(EtudeError, match="run_experiment_ambiguous"):
        convert("r", source)
    with pytest.raises(EtudeError, match="run_experiment_ambiguous"):
        delete_files("r", source)
    assert convert("r", source, experiment="one").matches == 1
    assert not (source / "two/r/blocks").exists()
    assert delete_files("r", source, experiment="one") > 0
    assert list((source / "two/r/matches").glob("*.json"))
