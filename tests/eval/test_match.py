"""Eval runs end to end: play matches in game processes, resume from storage, query with DuckDB."""

from __future__ import annotations

import random
import shutil
import subprocess
from collections.abc import Sequence
from hashlib import sha256
from itertools import permutations
from pathlib import Path
from typing import Any

import boto3  # type: ignore[import-untyped]
import numpy as np
import numpy.typing as npt
import pytest
from moto import mock_aws
from pydantic import BaseModel

from etude.checkpoints import CheckpointRef
from etude.errors import EtudeError
from etude.eval import query
from etude.eval.match import environment
from etude.eval.query import Estimate, compare, estimate, statsdb
from etude.eval.records import (
    CheckpointPlayer,
    Code,
    Config,
    Match,
    Player,
    checkpoint_player,
)
from etude.launch.storage.files import read_result
from etude.records import ArtifactRef
from etude.storage import DirectoryStorage, S3Storage
from tests.eval.games import (
    play,
    play_failing_deal_one,
    play_seat_and_player,
    play_teams,
    play_text_hits,
    play_unkeyed,
)
from tests.eval.playing import play_matches, wait_for_games
from tests.eval.stored import stored_inference
from tests.run.storage import CountedClient, MeasuredStorage


def roster(tmp_path: Path) -> list[Player]:
    script = tmp_path / "scripted.py"
    script.write_text("def act(state): return 0\n")
    file = ArtifactRef(uri="s3://models/a.pt", sha256=sha256(b"a").hexdigest())
    model = CheckpointRef(address=file.uri, artifact=file)
    return [
        CheckpointPlayer(
            name="deep",
            checkpoint=model,
            config={"strength": 3, "search": {"simulations": 64}},
        ),
        CheckpointPlayer(
            name="shallow",
            checkpoint=model,
            config={"strength": 2, "search": {"simulations": 8}},
        ),
        Code(name="scripted", source=[script], config={"strength": 1}),
        Code(name="random", source=[script], config={"strength": 0}),
    ]


def seatings(players: Sequence[Player], *, configs: Sequence[Config], games: int) -> list[Match]:
    """Every ordered seating of two distinct players, with each config."""
    return [
        Match(players=seated, config=given, games=games)
        for given in configs
        for seated in permutations(players, 2)
    ]


def test_matches_in_the_shared_pool_resume_from_storage_without_replaying(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    players = roster(tmp_path)
    # One checkpoint at two search budgets is two models; one script at two strengths too.
    assert len({each.key for each in players}) == 4
    world = environment("duel", config={"world": "w6"})
    matches = seatings(players, configs=[{"deal": 0}, {"deal": 1}], games=4)
    assert len(matches) == 24
    bucket = DirectoryStorage(tmp_path / "bucket")
    first = play_matches(
        experiment="league", environment=world, matches=matches, play=play,
        run="league-1", directory=tmp_path / "local", storages=[bucket],
    )  # fmt: skip
    assert (first.played, first.skipped) == (24, 0)
    # One plain line per stored match, so a long eval run is never silent.
    progress = [line for line in capsys.readouterr().err.splitlines() if "matches played" in line]
    assert len(progress) == 24
    assert progress[-1].startswith("etude: league-1: 24/24 matches played, ")
    # Every completed match is sealed and available before the run ends.
    indices = [key for key in bucket.keys("league/league-1/blocks/") if key.endswith("block.json")]
    assert len(indices) == 24
    for index in indices:
        folder = index.removesuffix("block.json")
        assert sorted(bucket.keys(folder)) == [
            folder + name for name in ("block.json", "games.parquet", "plays.parquet")
        ]

    shutil.rmtree(tmp_path / "local")
    measured = MeasuredStorage(bucket)
    again = play_matches(
        experiment="league", environment=world, matches=matches, play=play,
        run="league-1", directory=tmp_path / "local", storages=[measured],
    )  # fmt: skip
    assert (again.played, again.skipped) == (0, 24)
    # One listing and one index read for each completed match.
    assert (measured.listings, measured.requests) == (1, 24)

    db = statsdb("league", bucket)
    assert db.sql("select count(*) from plays").fetchone() == (24 * 4 * 2,)
    assert db.sql("select count(*), count(distinct match) from games").fetchone() == (96, 24)
    assert db.sql("select distinct state from matches").fetchall() == [("done",)]


def test_sql_joins_results_to_players_by_config_key(tmp_path: Path) -> None:
    players = roster(tmp_path)
    play_matches(
        experiment="league", environment=environment("duel"), play=play,
        matches=seatings(players, configs=[{"deal": 0}], games=6), directory=tmp_path,
    )  # fmt: skip
    db = statsdb("league", tmp_path)
    found = db.sql(
        'select a."config.search.simulations", avg(won::int) from plays '
        "join seats using (run, match, seat) join players a using (player) "
        'where a."config.search.simulations" is not null and not on_play '
        "group by all order by 1"
    ).fetchall()
    # Off the play, a player loses every third game; otherwise the stronger wins.
    # Shallow beats the two scripts and never the deep search.
    assert found == [(8, pytest.approx(4 / 9)), (64, pytest.approx(2 / 3))]
    names = dict(db.sql("select name, kind from players").fetchall())
    assert names == {
        "deep": "model",
        "shallow": "model",
        "scripted": "code",
        "random": "code",
    }


def test_compare_gives_a_rate_with_an_interval_that_resamples_matches(tmp_path: Path) -> None:
    players = roster(tmp_path)
    play_matches(
        experiment="league", environment=environment("duel"), play=play,
        matches=seatings(players[:2], configs=[{"deal": d} for d in range(5)], games=6),
        directory=tmp_path,
    )  # fmt: skip
    db = statsdb("league", tmp_path)
    found = compare(db, table="plays", value="hits", per="attacks", by=["on_play"])
    deep, shallow = players[0].key, players[1].key
    cell = next(
        c
        for c in found
        if c.subject == (deep,) and c.opponent == (shallow,) and c.split == {"on_play": False}
    )
    # Off the play in 3 games a match, deep wins 2: 3 + 3 + 1 hits of 12 attacks.
    assert (cell.matches, cell.rows) == (10, 30)
    assert cell.value == pytest.approx(7 / 12)
    assert cell.interval == pytest.approx((7 / 12, 7 / 12))
    everyone = next(
        c
        for c in found
        if c.subject == (deep,) and c.opponent is None and c.split == {"on_play": False}
    )
    assert everyone.value == cell.value
    on_play = compare(db, table="plays", value="won", where="on_play")
    assert {(c.subject, c.opponent): c.value for c in on_play} == {
        ((deep,), (shallow,)): 1.0,
        ((deep,), None): 1.0,
        # Shallow wins only when on the play in every third game.
        ((shallow,), (deep,)): pytest.approx(1 / 3),
        ((shallow,), None): pytest.approx(1 / 3),
    }


def test_a_row_without_seat_or_group_is_refused_and_nothing_of_its_match_is_stored(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr("etude.eval.resources.available_cpus", lambda: 1)
    players = roster(tmp_path)
    with pytest.raises(EtudeError) as refused:
        play_matches(
            experiment="league", environment=environment("duel"), play=play_unkeyed,
            matches=seatings(players[:2], configs=[{}], games=1), directory=tmp_path,
        )  # fmt: skip
    assert refused.value.code == "match_failed"
    cause = refused.value.__cause__
    assert isinstance(cause, EtudeError) and cause.code == "row_needs_seat_or_group"
    db = statsdb("league", tmp_path)
    assert db.sql("select state, error from matches").fetchall() == [
        ("failed", "EtudeError: row_needs_seat_or_group")
    ]
    assert "plays" not in {name for (name,) in db.sql("show tables").fetchall()}


def test_a_row_naming_a_player_column_is_refused(tmp_path: Path) -> None:
    # Older stored tables named the seat `player`; refusing it keeps them recognisable.
    with pytest.raises(EtudeError) as refused:
        play_matches(
            experiment="league", environment=environment("duel"), play=play_seat_and_player,
            matches=seatings(roster(tmp_path)[:2], configs=[{}], games=1), directory=tmp_path,
        )  # fmt: skip
    cause = refused.value.__cause__
    assert isinstance(cause, EtudeError) and cause.code == "column_name_refused"


def test_a_column_keeps_its_type_through_an_eval_run(tmp_path: Path) -> None:
    players = roster(tmp_path)

    matches = seatings(players[:2], configs=[{}], games=1)
    play_matches(experiment="league", environment=environment("duel"), play=play, matches=matches[:1],
             run="typed", directory=tmp_path)  # fmt: skip
    with pytest.raises(EtudeError) as refused:
        play_matches(experiment="league", environment=environment("duel"), play=play_text_hits,
                 matches=matches[1:], run="typed", directory=tmp_path)  # fmt: skip
    cause = refused.value.__cause__
    assert isinstance(cause, EtudeError) and cause.code == "column_type_conflict"


def test_two_environments_are_never_pooled(tmp_path: Path) -> None:
    players = roster(tmp_path)[:2]
    matches = seatings(players, configs=[{}], games=6)
    six, seven = (
        environment("duel", config={"world": "w6"}),
        environment("duel", config={"world": "w7"}),
    )
    for name, world in (("on-w6", six), ("on-w7", seven)):
        play_matches(experiment="league", environment=world, play=play, matches=matches, run=name,
                 directory=tmp_path)  # fmt: skip
    with pytest.raises(EtudeError) as conflict:
        play_matches(experiment="league", environment=seven, play=play, matches=matches, run="on-w6",
                 directory=tmp_path)  # fmt: skip
    assert conflict.value.code == "eval_run_environment_conflict"
    found = compare(statsdb("league", tmp_path), table="plays", value="won")
    pooled = [c for c in found if c.subject == (players[0].key,) and c.opponent is None]
    assert sorted(c.environment for c in pooled) == sorted([six.identity, seven.identity])
    assert all(c.matches == 2 for c in pooled)


def test_group_keyed_rows_compare_teams_in_a_two_on_two(tmp_path: Path) -> None:
    a, b, c, d = roster(tmp_path)
    match = Match(players=(a, b, c, d), groups={"north": (0, 2), "south": (1, 3)}, games=4)
    assert match.groups["all"] == (0, 1, 2, 3)
    play_matches(experiment="teams", environment=environment("doubles"), play=play_teams,
             matches=[match], directory=tmp_path)  # fmt: skip
    found = compare(statsdb("teams", tmp_path), table="teams", value="won")
    north, south = (
        tuple(sorted((a.key, c.key))),
        tuple(sorted((b.key, d.key))),
    )
    by_pair = {(x.subject, x.opponent): x.value for x in found}
    assert by_pair == {
        (north, south): 0.75,
        (north, None): 0.75,
        (south, north): 0.25,
        (south, None): 0.25,
    }


def test_an_eval_run_delivered_to_a_bucket_is_queried_from_it(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    for name in ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY"):
        monkeypatch.setenv(name, "testing")
    monkeypatch.setenv("AWS_DEFAULT_REGION", "us-east-1")
    with mock_aws():
        client = boto3.client("s3")
        client.create_bucket(Bucket="runs")
        bucket = S3Storage("runs", "evals", client=client)
        play_matches(
            experiment="league", environment=environment("duel"), play=play,
            matches=seatings(roster(tmp_path), configs=[{}], games=4),
            directory=tmp_path / "local", storages=[bucket],
        )  # fmt: skip
        db = statsdb("league", bucket)
        assert db.sql("select count(*) from plays").fetchone() == (12 * 4 * 2,)
        split = compare(db, table="plays", value="won", by=["on_play"])
        names = dict(db.sql("select player, name from players").fetchall())
    assert {c.split["on_play"] for c in split} == {True, False}
    assert "deep" in {names[c.subject[0]] for c in split}


def test_a_player_may_play_itself(tmp_path: Path) -> None:
    deep = roster(tmp_path)[0]
    play_matches(experiment="mirror", environment=environment("duel"), play=play,
             matches=[Match(players=(deep, deep), games=6)], directory=tmp_path)  # fmt: skip
    found = compare(statsdb("mirror", tmp_path), table="plays", value="won")
    # Equal strength: seat 1 wins the ties, and each seat its every-third games on the play.
    assert {(c.subject, c.opponent): (c.value, c.rows) for c in found} == {
        ((deep.key,), (deep.key,)): (0.5, 12),
        ((deep.key,), None): (0.5, 12),
    }


class Direct(BaseModel):
    search: int = 0


def _git(repo: Path, *args: str) -> None:
    subprocess.run(["git", "-C", str(repo), *args], check=True, capture_output=True)


def test_a_models_inference_code_is_its_version_not_its_key(tmp_path: Path) -> None:
    file = ArtifactRef(uri="s3://models/updates-100.pt", sha256=sha256(b"a").hexdigest())
    checkpoint = CheckpointRef(experiment="", job="ppo-1", name="updates-100.pt", artifact=file)
    inference = tmp_path / "inference.py"
    inference.write_text("def act(state): return 0\n")
    before = stored_inference(source=[inference], config=Direct()).player(checkpoint)
    assert before.key == 'checkpoint:ppo-1/checkpoints/updates-100.pt {"search":0}'
    assert before.name == "updates-100.pt"
    inference.write_text("def act(state): return 1\n")
    changed = stored_inference(source=[inference], config=Direct()).player(checkpoint)
    assert changed.key == before.key
    assert changed.version.source != before.version.source
    # The same bytes under another key are another model.
    copied = CheckpointRef(experiment="", job="ppo-2", name="updates-100.pt", artifact=file)
    assert stored_inference(config=Direct()).player(copied).key != before.key


def test_where_a_checkpoint_stood_is_carried_by_its_seat_and_is_not_its_identity() -> None:
    file = ArtifactRef(uri="hf://lab/u600.pt", sha256=sha256(b"a").hexdigest())
    key = file.uri
    seated = checkpoint_player(CheckpointRef(address=key, artifact=file, at={"updates": 600}))
    corrected = checkpoint_player(
        CheckpointRef(address=key, artifact=file, at={"updates": 612}, line="seed-2")
    )
    rival = Code(name="rival", source=[__file__])
    assert (seated.checkpoint.at, corrected.checkpoint.at) == ({"updates": 600}, {"updates": 612})
    assert (seated.checkpoint.line, corrected.checkpoint.line) == (None, "seed-2")
    # Correcting a position or a line neither forks the model nor replays its match.
    assert seated.key == corrected.key
    assert Match(players=(seated, rival)).key == Match(players=(corrected, rival)).key


def test_a_code_players_version_is_its_commit_and_tracked_files_in_a_checkout_or_launched(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = tmp_path / "repo"
    (repo / "players").mkdir(parents=True)
    (repo / "players" / "greedy.py").write_text("STRENGTH = 4\n")
    (repo / "game.py").write_text("RULES = 1\n")
    _git(repo, "init", "-q")
    _git(repo, "add", ".")
    _git(repo, "-c", "user.name=t", "-c", "user.email=t@example.invalid", "commit", "-qm", "c")
    # As the launcher extracts a commit: its files without `.git`, somewhere else.
    source = tmp_path / "session" / "src"
    shutil.copytree(repo, source, ignore=shutil.ignore_patterns(".git"))
    # Caches and scratch beside the checked-out code are untracked.
    (repo / "players" / "__pycache__").mkdir()
    (repo / "players" / "__pycache__" / "greedy.pyc").write_bytes(b"\0")
    (repo / "players" / "notes.txt").write_text("scratch\n")
    calls = 0
    run = subprocess.run

    def counted(*args: Any, **kwargs: Any) -> subprocess.CompletedProcess[bytes]:
        nonlocal calls
        calls += 1
        return run(*args, **kwargs)

    monkeypatch.setattr(subprocess, "run", counted)
    checked_out = Code(name="greedy", source=[repo / "players", repo / "game.py"])
    # One `git ls-files` for the checkout, whatever number of paths are in it, and its commit.
    assert calls == 2
    assert checked_out.key == "code:greedy"
    assert checked_out.version.commit is not None
    monkeypatch.chdir(source)
    monkeypatch.setenv("ETUDE_SOURCE_DIR", str(source))
    monkeypatch.setenv("ETUDE_COMMIT", checked_out.version.commit)
    launched = Code(name="greedy", source=["players", "game.py"])
    assert (launched.key, launched.version) == (checked_out.key, checked_out.version)
    with pytest.raises(EtudeError) as refused:
        Code(name="cache", source=[repo / "players" / "__pycache__"])
    assert refused.value.code == "identity_path_without_files"
    # An uncommitted edit is the same player, at another version of the same commit.
    (repo / "players" / "greedy.py").write_text("STRENGTH = 5\n")
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("ETUDE_SOURCE_DIR")
    edited = Code(name="greedy", source=[repo / "players", repo / "game.py"])
    assert edited.key == checked_out.key
    assert edited.version.commit == checked_out.version.commit
    assert edited.version.source != checked_out.version.source


def test_an_interval_does_not_depend_on_the_order_blocks_are_read_in() -> None:
    hits = (0, 1, 1, 2, 3, 3, 4, 4, 2, 0, 1, 3)
    # Blocks of unequal length, so the order of resampled blocks would show.
    blocks = [
        (f"deal-{each:02}", [float(hit)], [float(4 + hit % 3)]) for each, hit in enumerate(hits)
    ]
    shuffled = blocks[:]
    random.Random(7).shuffle(shuffled)
    assert shuffled != blocks
    assert estimate(*zip(*shuffled)) == estimate(*zip(*blocks))


def test_one_bootstrap_estimates_every_column_as_one_column_alone() -> None:
    keys = [f"deal-{each:02}" for each in range(12)]
    # Counts per deal: wins, games, and a column of a card nobody drew.
    wins = [[float(each % 3), float(each % 2), 0.0] for each in range(12)]
    games = [[float(2 + each % 4), float(1 + each % 3), 0.0] for each in range(12)]
    batched = estimate(keys, wins, games)
    alone = [
        estimate(keys, [[row[column]] for row in wins], [[row[column]] for row in games])[0]
        for column in range(3)
    ]
    assert batched == alone
    first, second, undrawn = batched
    assert first is not None and first.value == sum(r[0] for r in wins) / sum(r[0] for r in games)
    assert first.interval is not None and first.interval[0] < first.value < first.interval[1]
    assert second is not None and second.interval != first.interval
    assert undrawn is None
    single, _, _ = estimate(keys[:1], wins[:1], games[:1])
    assert single is not None and single.interval is None


def test_intervals_take_numpys_percentiles_of_replicates_missing_a_ratio() -> None:
    rng = np.random.default_rng(5)
    samples = rng.normal(size=(2000, 8))
    samples[rng.random(samples.shape) < 0.3] = np.nan
    samples[:, 1] = np.nan
    samples[17, 1] = 0.25  # one replicate holds a ratio
    samples[:, 2] = rng.normal(size=2000)  # no replicate misses one
    samples[:3, 3] = [0.5, -1.0, 2.0]
    samples[3:, 3] = np.nan
    samples[:, 4] = np.nan  # no replicate holds one
    samples[::2, 5] = 1.5  # ties
    small = samples[:5].copy()
    for each in (samples, small):
        with pytest.warns(RuntimeWarning, match="All-NaN slice"):
            expected = np.nanpercentile(each, [2.5, 97.5], axis=0)
        np.testing.assert_array_equal(query._percentiles(each, (2.5, 97.5)), expected)


def test_estimates_over_a_few_block_counts_draw_each_counts_weights_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    drawn: list[int] = []
    draw = query._draw

    def counted(n: int) -> npt.NDArray[np.float64]:
        drawn.append(n)
        return draw(n)

    monkeypatch.setattr(query, "_drawn", {})
    monkeypatch.setattr(query, "_draw", counted)

    def estimates() -> list[list[Estimate | None]]:
        return [
            estimate([f"deal-{each:02}" for each in range(n)], [[1.0]] * n, [[2.0]] * n)
            for n in (3, 5, 8)
        ]

    first = estimates()
    for _ in range(4):
        assert estimates() == first
    assert sorted(drawn) == [3, 5, 8]


def test_queries_reports_and_resumes_read_each_bucket_file_once_per_computer(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    for name in ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY"):
        monkeypatch.setenv(name, "testing")
    with mock_aws():
        client = CountedClient(boto3.client("s3", region_name="us-east-1"))
        client.create_bucket(Bucket="runs")
        matches = seatings(roster(tmp_path), configs=[{}], games=4)
        play_matches(
            experiment="league", environment=environment("duel"), play=play, matches=matches,
            run="league-1", directory=tmp_path / "local", storages=[S3Storage("runs", client=client)],
        )  # fmt: skip
        written = client.stored("runs")
        # Each use opens the bucket afresh, as separate commands on one computer do.
        db = statsdb("league", S3Storage("runs", client=client))
        assert db.sql("select count(*) from plays").fetchone() == (12 * 4 * 2,)
        first = client.bytes
        assert 0 < first <= written
        for _ in range(3):
            # A watched report opens the database again every few seconds.
            statsdb("league", S3Storage("runs", client=client)).close()
        shutil.rmtree(tmp_path / "local")
        again = play_matches(
            experiment="league", environment=environment("duel"), play=play, matches=matches,
            run="league-1", directory=tmp_path / "local", storages=[S3Storage("runs", client=client)],
        )  # fmt: skip
        assert again.skipped == 12
        # Later queries and the resume ask only by ETag, and storage sends no body.
        assert client.bytes == first


def test_a_launched_eval_run_reports_its_tally_a_few_times_not_once_per_match(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    outputs = tmp_path / "outputs"
    outputs.mkdir()
    monkeypatch.setenv("ETUDE_OUTPUT_DIR", str(outputs))
    put = DirectoryStorage.put
    reports = 0

    def counted(self: DirectoryStorage, key: str, body: bytes) -> None:
        nonlocal reports
        reports += key == "etude-result.json"
        put(self, key, body)

    monkeypatch.setattr(DirectoryStorage, "put", counted)
    matches = seatings(roster(tmp_path), configs=[{"deal": d} for d in range(3)], games=1)
    play_matches(
        experiment="league", environment=environment("duel"), play=play,
        matches=matches, directory=tmp_path,
    )  # fmt: skip
    tally = read_result(outputs).tally
    assert tally is not None
    assert (tally.done, tally.total, tally.failed) == (len(matches), len(matches), 0)
    assert len(matches) > 10 and reports == 2  # at the start and at the end


def test_a_launched_eval_run_that_fails_reports_what_it_played_and_what_failed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr("etude.eval.resources.available_cpus", lambda: 2)
    monkeypatch.setattr("etude.eval.resources.memory_bytes", lambda: 2 * 1024**3)
    wait_for_games(monkeypatch, processes=2)
    outputs = tmp_path / "outputs"
    outputs.mkdir()
    monkeypatch.setenv("ETUDE_OUTPUT_DIR", str(outputs))
    players = tuple(roster(tmp_path)[:2])
    matches = [Match(players=players, config={"deal": deal}, games=1) for deal in (0, 1)]
    with pytest.raises(EtudeError) as failed:
        play_matches(
            experiment="league", environment=environment("duel"), play=play_failing_deal_one,
            matches=matches, directory=tmp_path,
        )  # fmt: skip
    assert failed.value.code == "match_failed"
    tally = read_result(outputs).tally
    assert tally is not None
    assert (tally.done, tally.total, tally.failed) == (1, 2, 1)
