"""An experiment's evals on its page: checkpoints placed by seat or key, anchors once, gaps kept."""

from __future__ import annotations

import json
import os
import sys
from collections.abc import Callable, Iterator
from hashlib import sha256
from pathlib import Path
from typing import Concatenate

import duckdb
import pytest

import etude.page as reports
from etude.block_file import parse
from etude.carriage import EVAL_BLOCK_PACK, checkpoint_file
from etude.checkpoints import CheckpointRef
from etude.errors import EtudeError
from etude.eval.match import environment
from etude.eval.query import _kept_path, compare, statsdb
from etude.eval.records import (
    Benchmark,
    CheckpointPlayer,
    CheckpointSlot,
    Code,
    Fraction,
    Match,
    Player,
    Scenario,
    Scenarios,
    Seating,
    checkpoint_player,
)
from etude.eval.result import Result, Row
from etude.eval.tournament import evaluating
from etude.experiment import observe
from etude.page import Absent, Drawn, OutsideTournaments, Page, PanelSelection
from etude.reconciler.advance import advance
from etude.reconciler.experiment import read_experiment
from etude.reconciler.report import build_report_page
from etude.records import ArtifactRef, Clock, Continuation, SourceKey
from etude.report import Matches, Report, Score, Scorecard
from etude.run import declare
from etude.storage import DirectoryStorage, S3Storage, Storage
from etude.train.tracking import TrainingRun
from tests.eval.games import play, play_failing_deal_one, play_teams, play_with_evidence
from tests.eval.playing import play_matches, play_tournament
from tests.eval.stored import stored_inference
from tests.experiments import authored, experiment_file
from tests.run.storage import MeasuredStorage, MemoryBucket
from tests.train.tracking import open_run

LAB = """
from etude.eval.match import environment
from tests.eval.stored import stored_inference, stored_relative
from etude.eval.records import (CheckpointSlot,Benchmark, Code, Seating, CheckpointPlayer)
from etude.checkpoints import CheckpointId, CheckpointRef
from etude.records import ArtifactRef
from etude.jobs import EvalJob
from etude.report import Anchors, Curve, Matches, Report, Score
from tests.eval.games import play, play_failing_deal_one

DUEL = environment("duel")
DIRECT = stored_inference(config={"search": 0})
DEALS = ({"deal": 0}, {"deal": 1})
WEAK = Code(name="weak", source=[__file__], config={"strength": 0})
STRONG = Code(name="strong", source=[__file__], config={"strength": 9})
OUTSIDE = CheckpointPlayer(
    name="outside",
    checkpoint=CheckpointRef(
        address="hf://lab/outside.pt",
        artifact=ArtifactRef(uri="hf://lab/outside.pt", sha256="ab" * 32),
    ),
    config={"strength": 5},
)


def versus(name, first, second):
    return Seating(name=name, players=(first, second), configs=DEALS, games=2, tags=("anchor",))


def eval_jobs(state):
    rated = [each for run in state.runs for each in run.checkpoints.every(2)]
    ladder = Benchmark(name="ladder", environment=DUEL, seatings=(
        versus("vs weak", DIRECT, WEAK),
        versus("vs outside", DIRECT, OUTSIDE),
        versus("strong vs weak", STRONG, WEAK),
        versus("outside vs weak", OUTSIDE, WEAK),
    ))
    corrupt = Benchmark(name="corrupt", environment=DUEL, seatings=(
        Seating(name="deal 1", players=(DIRECT, WEAK), configs=({"deal": 1},), games=3),
    ))
    return [
        EvalJob(tournament=ladder, play=play, checkpoints=rated, max_hours=0.1),
        EvalJob(tournament=corrupt, play=play_failing_deal_one, checkpoints=rated[:1], max_hours=0.1),
    ]


def report():
    return Report(
        score=Score(table="plays", value="won", reference=0.5),
        evals=(
            Curve(),
            Curve(matches=Matches(seating="vs outside")),
            Curve(matches=Matches(seating="vs nobody")),
            Anchors(),
        ),
    )
"""

CLOCKS = [Clock(name="updates", kind="step", meaning="optimizer updates")]


def test_report_explains_recorded_team_scores_it_cannot_draw(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("ETUDE_HOME", str(tmp_path / "home"))
    runs = tmp_path / "runs"
    file = experiment_file(
        tmp_path / "experiments",
        "teams",
        "from etude.report import Report, Score\n"
        "def report():\n"
        "    return Report(score=Score(table='teams', value='won'))\n",
    )
    play_matches(
        experiment="teams",
        environment=environment("team-game"),
        matches=[
            Match(
                players=tuple(Code(name=f"player-{seat}") for seat in range(4)),
                groups={"north": (0, 1), "south": (2, 3)},
                games=4,
            )
        ],
        play=play_teams,
        directory=runs,
    )
    page = build_report_page(DirectoryStorage(runs), read_experiment(file))
    assert page.cells == ()
    assert (
        "Team results for teams.won are recorded, but report charts only draw individual players. "
        "Read the team scores with etude.eval.query.statsdb or compare."
    ) in page.notes
    with statsdb("teams", runs) as db:
        assert db.sql("select count(*) from teams").fetchone() == (8,)


def save(run: TrainingRun, tmp_path: Path, updates: range) -> None:
    """Checkpoints with the same bytes in every run, as runs warm-started from one file save."""
    for update in updates:
        weights = tmp_path / "weights.pt"
        weights.write_text(f"weights at {update}")
        run.checkpoint(weights, updates=update)


@pytest.fixture(scope="module")
def lab(tmp_path_factory: pytest.TempPathFactory) -> Iterator[tuple[Path, Path]]:
    """Two runs of `lab`, four checkpoints each, evaluated once; then `a` saves two more."""
    tmp_path = tmp_path_factory.mktemp("lab")
    runs = tmp_path / "runs"
    outside = tmp_path / "outside.pt"
    outside.write_bytes(b"outside weights")
    declaration = LAB.replace(
        'ArtifactRef(uri="hf://lab/outside.pt", sha256="ab" * 32)',
        f"ArtifactRef(uri={outside.as_uri()!r}, sha256={sha256(outside.read_bytes()).hexdigest()!r}, size_bytes={outside.stat().st_size})",
    )
    file = experiment_file(tmp_path / "experiments", "lab", declaration)
    with pytest.MonkeyPatch.context() as patch:
        patch.setenv("ETUDE_HOME", str(tmp_path / "home"))
        # Running an experiment file puts its folder on the import path.
        patch.setattr(sys, "path", list(sys.path))
        for name in ("a", "b"):
            run = open_run(experiment="lab", run=name, job=name, clocks=CLOCKS, directory=runs)
            save(run, tmp_path, range(100, 500, 100))
            run.finish(timeout=30)
        # Deal 1 of the corrupt benchmark fails, and the pass stops.
        with pytest.raises(EtudeError, match="match_failed"):
            advance(read_experiment(file), source=DirectoryStorage(runs), directory=runs)
        resumed = open_run(
            resume=True, experiment="lab", run="a", job="a", clocks=CLOCKS, directory=runs
        )
        save(resumed, tmp_path, range(500, 700, 100))
        resumed.finish(timeout=30)
        yield runs, file


@pytest.fixture(scope="module")
def page(lab: tuple[Path, Path]) -> Page:
    runs, file = lab
    return build_report_page(DirectoryStorage(runs), read_experiment(file))


def run_name(page: Page, key: str | None) -> str | None:
    return next((run.name for run in page.training.runs if run.key == key), key)


def player(page: Page, name: str, run: str | None = None) -> int:
    (found,) = [
        i
        for i, each in enumerate(page.players)
        if each.name == name and run_name(page, each.run) == run
    ]
    return found


def selection(page: Page, tournament: str | None, *, seating: str | None = None) -> int:
    return next(
        i
        for i, each in enumerate(page.selections)
        if isinstance(each, Matches)
        and (each.tournament, each.seating, each.tag) == (tournament, seating, None)
    )


def test_checkpoints_are_bound_by_key_and_fixed_players_are_anchors(page: Page) -> None:
    # Identical bytes under two keys are two models, each where its own run stood.
    bound = {
        (run_name(page, each.run), each.ordinal) for each in page.players if each.run is not None
    }
    assert bound == {("a", 2), ("a", 4), ("b", 2), ("b", 4)}
    marks = {(run_name(page, m.run), m.ordinal): m.at for m in page.training.checkpoints}
    assert authored(marks[("a", 2)]) == authored(marks[("b", 2)]) == {"updates": 200}
    # Code and an outside checkpoint are fixed: no run, no ordinal.
    assert {each.name for each in page.players if each.run is None} == {"weak", "strong", "outside"}
    ladder = selection(page, "ladder")
    a2, b2 = player(page, "updates-200.pt", "a"), player(page, "updates-200.pt", "b")
    weak, strong = player(page, "weak"), player(page, "strong")
    against = {
        (c.subject, c.opponent): c
        for c in page.cells
        if c.selection == ladder and not c.fixed and not c.split
    }
    assert against[(a2, weak)].matches == against[(b2, weak)].matches == 2
    # Anchors meet once, not once per checkpoint, and each has a strength among anchors.
    assert against[(strong, weak)].matches == 2 and against[(strong, weak)].value > 0.5
    (strength,) = [
        c for c in page.cells if c.fixed and c.subject == strong and c.selection == ladder
    ]
    assert strength.opponent is None and strength.matches == 2


def test_a_page_shows_what_was_not_evaluated_not_yet_played_and_failed(page: Page) -> None:
    coverage = {(run_name(page, c.run), c.ordinal, c.tournament): c for c in page.coverage}
    # Every second checkpoint is rated; the others were not evaluated.
    assert not [key for key in coverage if key[1] % 2]
    assert (coverage[("a", 2, "ladder")].played, coverage[("a", 2, "ladder")].unplayed) == (4, 0)
    # Saved after the pass: eval_jobs(state) wants it, and nothing has played it yet.
    assert (coverage[("a", 6, "ladder")].played, coverage[("a", 6, "ladder")].unplayed) == (0, 4)
    # The failed match is counted and listed as failed, never as not yet played.
    failed = coverage[("a", 2, "corrupt")]
    assert (failed.played, failed.failed, failed.unplayed) == (0, 1, 0)
    (failure,) = page.failures
    assert [page.players[i].name for i in failure.players] == ["updates-200.pt", "weak"]
    assert "deal 1 crashed" in (failure.error or "")


def test_panels_select_matches_by_tournament_seating_or_tag(page: Page) -> None:
    chosen = {
        (each.tournament, each.seating, each.tag)
        for each in page.selections
        if isinstance(each, Matches)
    }
    # A panel naming a seating without a tournament has it over every tournament.
    assert {("ladder", None, "anchor"), (None, "vs outside", None)} <= chosen
    outside = selection(page, None, seating="vs outside")
    # The checkpoints' opponents in that seating's matches are the outside anchor alone.
    opponents = {
        page.players[c.opponent].name
        for c in page.cells
        if c.selection == outside
        and c.opponent is not None
        and page.players[c.subject].run is not None
    }
    assert opponents == {"outside"}
    assert "A Curve panel names seating 'vs nobody', which no tournament declares." in page.notes
    # Each panel draws the selection the page made for it; one naming nothing held, none.
    assert page.panel_selections == (
        PanelSelection(control=True),
        PanelSelection(selection=outside),
        PanelSelection(),
        PanelSelection(control=True),
    )
    assert page.drawn[outside] == Drawn(seated=True, tournaments=("ladder",))


def test_union_seating_notes_use_declarations_before_any_checkpoints(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    runs = tmp_path / "runs"
    monkeypatch.setenv("ETUDE_HOME", str(tmp_path / "home"))
    open_run(experiment="standing", run="a", directory=runs).finish(timeout=30)
    report = """
from etude.report import Curve, Matches, Report

NAMES = tuple(f"vs-{n}" for n in range(316))

def report():
    declared = tuple(Matches(seating=name) for name in NAMES)
    typos = tuple(Matches(seating=f"typo-{n}") for n in range(5))
    return Report(evals=(
        Curve(matches=declared),
        Curve(matches=(declared[0], *typos)),
        Curve(matches=Matches(tournament="standing")),
        Curve(matches=Matches(tag="anchor")),
    ))
"""
    jobs = """
from etude.eval.match import environment
from etude.eval.records import Benchmark, CheckpointSlot, Code, Seating
from etude.jobs import EvalJob
from tests.eval.games import play

def eval_jobs(state):
    standing = Benchmark(
        name="standing",
        environment=environment("duel"),
        seatings=tuple(
            Seating(
                name=name, players=(CheckpointSlot(), Code(name=name)), games=1, tags=("anchor",)
            )
            for name in NAMES
        ),
    )
    return EvalJob(tournament=standing, play=play, checkpoints=state.checkpoints)
"""
    file = experiment_file(tmp_path, "standing", report + jobs)
    page = build_report_page(DirectoryStorage(runs), read_experiment(file))
    assert not page.cells and not page.points
    assert [note for note in page.notes if note.startswith("A Curve panel")] == [
        "A Curve panel names seatings 'typo-0', 'typo-1' and 3 more, which no tournament declares.",
    ]
    assert page.panel_selections[0].selection is not None
    assert Matches(tournament="standing", tag="anchor") in page.selections
    assert page.panel_selections[3] == PanelSelection(
        selection=page.selections.index(Matches(tag="anchor"))
    )

    file.write_text(report)
    archived = build_report_page(DirectoryStorage(runs), read_experiment(file))
    assert [note for note in archived.notes if note.startswith("A Curve panel")] == [
        "A Curve panel names seatings 'vs-0', 'vs-1' and 314 more, which no tournament declares.",
        "A Curve panel names seatings 'vs-0', 'typo-0' and 4 more, which no tournament declares.",
        "A Curve panel names tournament 'standing', which no tournament declares.",
        "A Curve panel names tag 'anchor', which no tournament declares.",
    ]


def test_report_projection_reads_each_bucket_file_once_per_computer(
    lab: tuple[Path, Path], page: Page
) -> None:
    runs, file = lab
    client = MemoryBucket("lab")
    local = DirectoryStorage(runs)
    for key in local.keys(""):
        S3Storage(client.bucket).put(key, local.get(key))
    first = build_report_page(S3Storage(client.bucket), read_experiment(file))
    assert first.cells == page.cells and first.coverage == page.coverage
    read_once = client.bytes
    for _ in range(3):
        assert build_report_page(S3Storage(client.bucket), read_experiment(file)) == first
    assert client.bytes == read_once


def test_a_report_reads_no_checkpoint_bytes(lab: tuple[Path, Path], page: Page) -> None:
    runs, file = lab
    client = MemoryBucket("lab")
    local = DirectoryStorage(runs)
    stored = [key for key in local.keys("") if checkpoint_file(key)]
    for key in local.keys(""):
        S3Storage(client.bucket).put(key, local.get(key))
    assert stored
    assert build_report_page(S3Storage(client.bucket), read_experiment(file)).cells == page.cells
    assert client.read and not [key for key in client.read if checkpoint_file(key)]


VERSIONED = """
from etude.eval.match import environment
from tests.eval.stored import stored_inference, stored_relative
from etude.eval.records import CheckpointSlot, Benchmark, Code, Seating, checkpoint_player
from etude.jobs import EvalJob
from tests.eval.games import play

DIRECT = stored_inference(config={"search": 0})
WEAK = Code(name="weak", source=[__file__], config={"strength": 0})


def eval_jobs(state):
    rated = [each for run in state.runs for each in run.checkpoints]
    versus = Seating(name="vs weak", players=(DIRECT, WEAK), configs=({"deal": 0},), games=2)
    ladder = Benchmark(name="ladder", environment=environment("duel"), seatings=(versus,))
    return [EvalJob(tournament=ladder, play=play, checkpoints=rated, max_hours=0.1)]
"""


def test_a_page_offers_each_commit_its_matches_were_played_at(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    runs = tmp_path / "runs"
    file = experiment_file(tmp_path / "experiments", "versioned", VERSIONED)
    monkeypatch.setenv("ETUDE_HOME", str(tmp_path / "home"))
    monkeypatch.setattr(sys, "path", list(sys.path))
    # As in a launched job: the player's code is a source extracted at a commit.
    monkeypatch.setenv("ETUDE_SOURCE_DIR", str(file.parent))
    for commit, updates in (("a" * 40, range(100, 300, 100)), ("b" * 40, range(300, 400, 100))):
        # Each pass sees exactly the checkpoints delivered before it: the run
        # finishes, as a resumed job's attempt does, before the eval advances.
        run = open_run(
            resume=updates.start > 100,
            experiment="versioned",
            run="a",
            job="a",
            clocks=CLOCKS,
            directory=runs,
        )
        save(run, tmp_path, updates)
        run.finish(timeout=30)
        monkeypatch.setenv("ETUDE_COMMIT", commit)
        advance(read_experiment(file), source=DirectoryStorage(runs), directory=runs)
    page = build_report_page(DirectoryStorage(runs), read_experiment(file))
    assert [(each.commit, each.matches) for each in page.commits] == [("a" * 40, 2), ("b" * 40, 1)]
    weak = player(page, "weak")
    played = {
        commit: {page.players[c.subject].name for c in page.cells if c.commit == commit
                 and c.opponent == weak and not c.split}
        for commit in (None, "a" * 40, "b" * 40)
    }  # fmt: skip
    # Each commit's view holds the matches played at it; the latest view holds them all.
    assert played == {
        None: {"updates-100.pt", "updates-200.pt", "updates-300.pt"},
        "a" * 40: {"updates-100.pt", "updates-200.pt"},
        "b" * 40: {"updates-300.pt"},
    }


EVALUATION_ONLY = """
from etude.report import Crosstable, Curve, Report, Score


def report():
    return Report(
        score=Score(table="plays", value="won", reference=0.5),
        clock="updates",
        evals=(Curve(title="Score"), Crosstable()),
    )
"""

DUEL = environment("duel")
HEURISTIC = Code(name="heuristic", source=[__file__], config={"strength": 5})
CURVE_ONLY = EVALUATION_ONLY.replace(" Crosstable()", "")


def outside(
    name: str, at: dict[str, float], line: str | None = None, **config: int
) -> CheckpointPlayer:
    """A checkpoint no Etude run recorded, keyed by its address, seated where `at` says."""
    address = f"hf://lab/{name}.pt" if line is None else f"hf://lab/{line}/{name}.pt"
    ref = CheckpointRef(
        address=address,
        artifact=ArtifactRef(uri=address, sha256="cd" * 32),
        at=at,
        line=line,
    )
    return CheckpointPlayer(name=name, checkpoint=ref, config={**config})


def duel(first: Player, second: Player, deal: int = 0) -> Match:
    return Match(players=(first, second), config={"deal": deal}, games=2)


def recorded_execution(match: Match) -> Result:
    return Result(
        tables=play(match),
        execution={
            "device": os.environ["ETUDE_TEST_DEVICE"],
            "compute": os.environ["ETUDE_TEST_COMPUTE"],
        },
    )


def test_mixed_execution_fills_requested_games_and_replays_count_once(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    runs = tmp_path / "runs"
    file = experiment_file(tmp_path / "experiments", "lab", EVALUATION_ONLY)
    monkeypatch.setenv("ETUDE_HOME", str(tmp_path / "home"))
    monkeypatch.setenv("ETUDE_SOURCE_DIR", str(file.parent))
    monkeypatch.setattr(sys, "path", list(sys.path))
    checkpoint = outside("u100", {"updates": 100}, "learner").checkpoint

    for run, device, compute, commit in (
        ("cpu", "cpu", "serial", "a" * 40),
        ("cuda", "cuda:0", "shared-eval-v2", "b" * 40),
    ):
        monkeypatch.setenv("ETUDE_TEST_DEVICE", device)
        monkeypatch.setenv("ETUDE_TEST_COMPUTE", compute)
        monkeypatch.setenv("ETUDE_COMMIT", commit)
        monkeypatch.setenv("ETUDE_RUN", run)
        seating = Seating(
            name="vs heuristic",
            players=(stored_inference(source=[file], config={"search": 0}), HEURISTIC),
            configs=({"deal": 0}, {"deal": 1}),
            games=2,
        )
        benchmark = Benchmark(name="mixed", environment=DUEL, seatings=(seating,))
        matches = seating.matches(checkpoint)
        held = play_tournament(
            benchmark,
            experiment="lab",
            checkpoints=[checkpoint],
            matches=matches[:1] if run == "cpu" else None,
            play=recorded_execution,
            directory=runs,
        )
        assert held.played == 1
        # Read once between arrivals too: the kept database must retain each result's setup.
        with statsdb("lab", runs) as db:
            assert db.sql("select count(*) from matches where state = 'done'").fetchone() == (
                1 if run == "cpu" else 2,
            )

    # A replay on another setup still names the same requested games and seed.
    monkeypatch.setenv("ETUDE_TEST_DEVICE", "mps")
    monkeypatch.setenv("ETUDE_TEST_COMPUTE", "serial")
    play_matches(
        experiment="lab",
        environment=DUEL,
        matches=matches[:1],
        play=recorded_execution,
        run="z-replay",
        directory=runs,
    )
    monkeypatch.setenv("ETUDE_RUN", "complete")
    assert (
        play_tournament(
            benchmark,
            experiment="lab",
            checkpoints=[checkpoint],
            play=recorded_execution,
            directory=runs,
        ).played
        == 0
    )

    page = build_report_page(DirectoryStorage(runs), read_experiment(file))
    assert len(page.players) == 2
    selected = selection(page, "mixed")
    subject = next(i for i, p in enumerate(page.players) if p.name == "u100.pt")
    cell = next(
        c
        for c in page.cells
        if c.selection == selected and c.subject == subject and not c.split and c.commit is None
    )
    assert (cell.matches, cell.rows, cell.value) == (2, 4, 0.5)
    with statsdb("lab", runs) as db:
        provenance = db.sql(
            "select r.name, m.seed, m.execution, s.commit from matches m join seats s"
            " using (run, match) join runs r on r.run=m.run where s.seat = 0 order by r.name"
        ).fetchall()
    # A schema-8 cache has no execution column; rebuilding must recover provenance.
    with duckdb.connect(_kept_path("lab", DirectoryStorage(runs))) as legacy:
        legacy.execute("drop index matches_identity")
        legacy.execute("alter table matches drop column execution")
        legacy.execute("update kept.statsdb set schema = 8")
    with statsdb("lab", runs) as db:
        assert (
            db.sql(
                "select r.name, m.seed, m.execution, s.commit from matches m join seats s"
                " using (run, match) join runs r on r.run=m.run where s.seat = 0 order by r.name"
            ).fetchall()
            == provenance
        )
    assert [
        (run, seed, json.loads(execution), commit) for run, seed, execution, commit in provenance
    ] == [
        ("cpu", matches[0].seed, {"device": "cpu", "compute": "serial"}, "a" * 40),
        ("cuda", matches[1].seed, {"device": "cuda:0", "compute": "shared-eval-v2"}, "b" * 40),
        ("z-replay", matches[0].seed, {"device": "mps", "compute": "serial"}, "b" * 40),
    ]


@pytest.fixture(scope="module")
def evaluation_only(tmp_path_factory: pytest.TempPathFactory) -> Iterator[tuple[Path, Path]]:
    """Two plain eval runs of `lab`, and no training run: checkpoints placed by their seats."""
    tmp_path = tmp_path_factory.mktemp("evaluation_only")
    runs = tmp_path / "runs"
    file = experiment_file(tmp_path / "experiments", "lab", EVALUATION_ONLY)
    u = {n: outside(f"u{n}", {"updates": n}) for n in (0, 200, 400, 600)}
    loose = outside("loose", {}, strength=4)
    grids = [duel(each, HEURISTIC, deal) for each in u.values() for deal in (0, 1)]
    pairs = [duel(u[600], u[200]), duel(u[400], u[0]), duel(u[600], u[400])]
    with pytest.MonkeyPatch.context() as patch:
        patch.setenv("ETUDE_HOME", str(tmp_path / "home"))
        patch.setattr(sys, "path", list(sys.path))
        # (600, 400) is delivered by both runs; "drift" is seated at two positions.
        for run, matches in (
            ("plain-a", [*grids[:4], *pairs, duel(loose, HEURISTIC)]),
            ("plain-b", [*grids[4:], pairs[2]]),
        ):
            drift = outside("drift", {"updates": 300 if run == "plain-a" else 350}, strength=6)
            drift = drift.model_copy(
                update={"checkpoint": drift.checkpoint.model_copy(update={"outside_line": run})}
            )
            # Seated before Etude's hour clocks, then with them: the same position.
            hours = outside(
                "hours100", {"updates": 100} | ({"running_hours": 0.25} if run == "plain-b" else {})
            )
            play_matches(
                experiment="lab",
                environment=DUEL,
                matches=[
                    *matches,
                    duel(drift, HEURISTIC, deal=int(run == "plain-b")),
                    duel(hours, HEURISTIC, deal=int(run == "plain-b")),
                ],
                play=play,
                run=run,
                directory=runs,
            )
        yield runs, file


def test_an_evaluation_only_experiment_draws_checkpoints_where_their_seats_say(
    evaluation_only: tuple[Path, Path], monkeypatch: pytest.MonkeyPatch
) -> None:
    runs, file = evaluation_only
    monkeypatch.setenv("ETUDE_HOME", str(runs.parent / "home"))
    page = build_report_page(DirectoryStorage(runs), read_experiment(file))
    assert page.training.runs == ()
    outside_tournaments = page.selections.index(OutsideTournaments())
    assert not page.drawn[outside_tournaments].seated
    at = {each.name: each.at for each in page.players}
    assert {name: at[name] for name in ("u0", "u200", "u400", "u600")} == {
        f"u{n}": {"updates": n} for n in (0, 200, 400, 600)
    }
    # Unplaced: code, and a checkpoint seated without `at`.
    assert at["heuristic"] == at["loose"] == {}
    assert all(each.run is None for each in page.players)
    assert any("loose" in note and "anchors" in note for note in page.notes)
    # Seats that disagree: the latest is drawn, and the earlier is named.
    assert at["drift"] == {"updates": 350}
    assert next(each.line for each in page.players if each.name == "drift") == "plain-b"
    assert (
        "drift follows plain-b, as its latest seat says; earlier seats said plain-a." in page.notes
    )
    assert (
        "drift is drawn at updates 350, as its latest seat says; earlier seats said updates 300."
        in page.notes
    )
    # Seats that only add clocks agree: merged, with no note.
    assert at["hours100"] == {"updates": 100, "running_hours": 0.25}
    assert not any(note.startswith("hours100 ") for note in page.notes)
    pair = {
        (page.players[c.subject].name, page.players[c.opponent].name): c
        for c in page.cells
        if c.selection == outside_tournaments and c.opponent is not None and not c.split
    }
    # The match both runs delivered counts once, where reading every row counts it twice.
    assert pair[("u600", "u400")].matches == pair[("u400", "u600")].matches == 1
    db = statsdb("lab", runs)
    try:
        direct = {
            (each.subject, each.opponent): each for each in compare(db, table="plays", value="won")
        }
    finally:
        db.close()
    keys = {each.name: each.key for each in page.players}
    for (subject, opponent), cell in pair.items():
        found = direct[((keys[subject],), (keys[opponent],))]
        if {subject, opponent} == {"u600", "u400"}:
            assert found.matches == 2
            continue
        assert (cell.value, cell.interval, cell.matches) == (
            found.value,
            found.interval,
            found.matches,
        )
    assert {"u0", "u200", "u400", "u600"} <= {s for s, o in pair if o == "heuristic"}


def test_commit_views_keep_each_environment_of_a_match(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    runs = tmp_path / "runs"
    file = experiment_file(tmp_path / "experiments", "lab", EVALUATION_ONLY)
    monkeypatch.setenv("ETUDE_HOME", str(tmp_path / "home"))
    monkeypatch.setenv("ETUDE_SOURCE_DIR", str(file.parent))
    monkeypatch.setattr(sys, "path", list(sys.path))
    for commit in ("a" * 40, "b" * 40):
        monkeypatch.setenv("ETUDE_COMMIT", commit)
        for name in ("first", "second"):
            rival = Code(name="heuristic", source=[str(file)], config={"strength": 5})
            play_matches(
                experiment="lab",
                environment=environment(name),
                matches=[duel(outside("u0", {"updates": 0}), rival)],
                play=play,
                run=f"{commit[0]}-{name}",
                directory=runs,
            )
    page = build_report_page(DirectoryStorage(runs), read_experiment(file))
    # A commit view counts the match once in each environment, just like the latest view.
    assert [(each.commit, each.matches) for each in page.commits] == [
        ("a" * 40, 2),
        ("b" * 40, 2),
    ]
    assert {cell.commit for cell in page.cells} == {None, "a" * 40, "b" * 40}


def test_an_evaluation_only_page_reads_each_bucket_object_once(
    evaluation_only: tuple[Path, Path], monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    runs, file = evaluation_only
    monkeypatch.setenv("ETUDE_HOME", str(tmp_path / "home"))
    client = MemoryBucket("lab")
    local = DirectoryStorage(runs)
    for key in local.keys(""):
        S3Storage(client.bucket).put(key, local.get(key))
    first = build_report_page(S3Storage(client.bucket), read_experiment(file))
    assert first.training.runs == () and first.cells
    sizes = {key: len(local.get(key)) for key in local.keys("")}
    assert all(read <= sizes[key] for key, read in client.read.items())
    read_once = client.bytes
    assert build_report_page(S3Storage(client.bucket), read_experiment(file)) == first
    assert client.bytes == read_once


def test_checkpoints_of_two_named_lines_at_the_same_positions_are_two_lines(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    runs = tmp_path / "runs"
    file = experiment_file(tmp_path / "experiments", "lab", EVALUATION_ONLY)
    monkeypatch.setenv("ETUDE_HOME", str(tmp_path / "home"))
    monkeypatch.setattr(sys, "path", list(sys.path))
    seeds = {
        line: {n: outside(f"u{n}", {"updates": n}, line) for n in (0, 400)}
        for line in ("seed-1", "seed-2")
    }
    play_matches(
        experiment="lab",
        environment=DUEL,
        matches=[duel(u[400], u[0]) for u in seeds.values()],
        play=play,
        run="plain",
        directory=runs,
    )
    page = build_report_page(DirectoryStorage(runs), read_experiment(file))
    placed = sorted((each.line, each.name, each.at["updates"]) for each in page.players)
    assert placed == [
        ("seed-1", "u0", 0),
        ("seed-1", "u400", 400),
        ("seed-2", "u0", 0),
        ("seed-2", "u400", 400),
    ]
    # Each line's 400 met its own 0, and nothing says one hides the other.
    met = {
        (page.players[c.subject].line, page.players[c.opponent].line)
        for c in page.cells
        if c.opponent is not None
    }
    assert met == {("seed-1", "seed-1"), ("seed-2", "seed-2")}
    assert not any("stood at" in note for note in page.notes)


SEATED = """
from etude.report import Report, Score


def report():
    return Report(score=Score(table="plays", value="won", reference=0.5))
"""


def test_a_tracked_checkpoint_is_placed_by_its_seat_first_and_its_training_record_else(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    runs = tmp_path / "runs"
    file = experiment_file(tmp_path / "experiments", "seated", SEATED)
    monkeypatch.setenv("ETUDE_HOME", str(tmp_path / "home"))
    monkeypatch.setattr(sys, "path", list(sys.path))
    run = open_run(experiment="seated", run="a", job="a", clocks=CLOCKS, directory=runs)
    save(run, tmp_path, range(100, 300, 100))
    run.finish(timeout=30)
    first, second = observe(DirectoryStorage(runs), "seated").runs[0].checkpoints
    # Seated as stored matches were: without `at`, and once where the seat says otherwise.
    bare = first.ref.model_copy(update={"at": {}})
    moved = second.ref.model_copy(update={"at": {"updates": 250}})
    play_matches(
        experiment="seated",
        environment=DUEL,
        matches=[
            duel(checkpoint_player(bare), HEURISTIC),
            duel(checkpoint_player(moved), HEURISTIC),
        ],
        play=play,
        run="plain",
        directory=runs,
    )
    page = build_report_page(DirectoryStorage(runs), read_experiment(file))
    placed = {
        each.name: (run_name(page, each.run), authored(each.at))
        for each in page.players
        if each.run is not None
    }
    assert placed == {
        "updates-100.pt": ("a", {"updates": 100}),
        "updates-200.pt": ("a", {"updates": 250}),
    }
    assert "updates-200.pt: seated at updates 250; its training record says 200." in page.notes


def test_a_failure_outside_a_tournament_is_kept_until_its_environment_plays_it(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    runs = tmp_path / "runs"
    file = experiment_file(tmp_path / "experiments", "lab", SEATED)
    monkeypatch.setenv("ETUDE_HOME", str(tmp_path / "home"))
    monkeypatch.setattr(sys, "path", list(sys.path))
    crashing = duel(outside("u0", {"updates": 0}), HEURISTIC, deal=1)
    with pytest.raises(EtudeError, match="match_failed"):
        play_matches(
            experiment="lab",
            environment=DUEL,
            matches=[crashing],
            play=play_failing_deal_one,
            run="failed-in-duel",
            directory=runs,
        )
    play_matches(
        experiment="lab",
        environment=environment("other"),
        matches=[crashing],
        play=play,
        run="done-in-other",
        directory=runs,
    )
    page = build_report_page(DirectoryStorage(runs), read_experiment(file))
    (failure,) = page.failures
    assert failure.tournament is None
    assert [page.players[i].name for i in failure.players] == ["u0", "heuristic"]
    assert failure.error is not None and "deal 1 crashed" in failure.error


def test_a_continued_run_is_one_line_with_the_run_it_continues(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    runs = tmp_path / "runs"
    file = experiment_file(tmp_path / "experiments", "seated", SEATED)
    monkeypatch.setenv("ETUDE_HOME", str(tmp_path / "home"))
    monkeypatch.setattr(sys, "path", list(sys.path))
    first = open_run(experiment="seated", run="a", job="a", clocks=CLOCKS, directory=runs)
    save(first, tmp_path, range(100, 300, 100))
    first.finish(timeout=30)
    parent = SourceKey(namespace="local", kind="run", source_id="a")
    continued = open_run(
        experiment="seated",
        run="b",
        job="a",
        clocks=CLOCKS,
        directory=runs,
        continues=Continuation(parent=parent, clock="updates", value=200),
    )
    save(continued, tmp_path, range(600, 700, 100))
    continued.finish(timeout=30)
    state = observe(DirectoryStorage(runs), "seated")
    saved = [each for run in state.runs for each in run.checkpoints]
    assert {(each.run, each.ref.line) for each in saved} == {("a", "a"), ("b", "a")}
    # Seated with no line, as matches recorded before seats carried one: each checkpoint's
    # line is its training run's, the first run of its chain.
    unlined = [
        checkpoint_player(CheckpointRef(address=each.key, artifact=each.artifact, at=each.at))
        for each in saved
    ]
    play_matches(
        experiment="seated",
        environment=DUEL,
        matches=[duel(unlined[-1], unlined[0])],
        play=play,
        run="plain",
        directory=runs,
    )
    page = build_report_page(DirectoryStorage(runs), read_experiment(file))
    lines = {(run_name(page, each.run), each.line, each.at["updates"]) for each in page.players}
    assert lines == {("a", "a", 100), ("b", "a", 600)}
    # The continuation shares its parent's learner line.
    assert [job.label for job in page.training.jobs] == ["a · 1 run"]


def test_a_running_eval_runs_results_show_and_are_marked_partial(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Blocks delivered before a run ends count; a killed pass keeps them."""
    monkeypatch.setattr(sys, "path", list(sys.path))
    runs = tmp_path / "runs"
    file = experiment_file(tmp_path / "experiments", "lab", LAB)
    players = tuple(
        Code(name=name, source=[__file__], config={"strength": n}) for n, name in enumerate("ab")
    )
    play_matches(
        experiment="lab", environment=environment("duel"), play=play, run="killed",
        matches=[Match(players=players, config={"deal": 0}, games=1)],
        directory=runs,
    )  # fmt: skip
    root = runs / "lab/killed"
    assert not any(
        "Partial results" in note
        for note in build_report_page(DirectoryStorage(runs), read_experiment(file)).notes
    )
    declare(experiment="lab", run="killed", kind="evaluation", clocks=(),
            directory=runs, resume=True, assigned=False)  # fmt: skip
    assert not (root / "outcome.json").exists()
    built = build_report_page(DirectoryStorage(runs), read_experiment(file))
    assert any("Partial results" in note and "killed" in note for note in built.notes)
    assert built.latest_result_ms is not None


def test_union_selections_aggregate_matches_once_before_computing_scores(
    lab: tuple[Path, Path],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    runs, _ = lab
    monkeypatch.setenv("ETUDE_HOME", str(runs.parent / "home"))
    file = experiment_file(
        tmp_path,
        "lab",
        """
from etude.report import Curve, Matches, Report, Score

def report():
    return Report(score=Score(table="plays", value="won", unit="games"), evals=(
        Curve(matches=(Matches(tournament="ladder"),
                       Matches(tournament="ladder", tag="anchor"),
                       Matches(tournament="ladder"))),
        Curve(split="deal", matches=(Matches(tournament="ladder", seating="vs weak"),
                       Matches(tournament="ladder", seating="vs outside"))),
    ))
""",
    )
    page = build_report_page(DirectoryStorage(runs), read_experiment(file))
    ladder = selection(page, "ladder")
    unions = [i for i, s in enumerate(page.selections) if isinstance(s, tuple)]
    assert len(unions) == 2
    # An overlap, including the exact same selection twice, retains the same
    # rows, matches, value and bootstrap interval as the single tournament.
    original = [c.model_dump(exclude={"selection"}) for c in page.cells if c.selection == ladder]
    overlap = [c.model_dump(exclude={"selection"}) for c in page.cells if c.selection == unions[0]]
    assert sorted(overlap, key=str) == sorted(original, key=str)
    components = {selection(page, "ladder", seating=name) for name in ("vs weak", "vs outside")}
    for subject in (player(page, "updates-200.pt", "a"), player(page, "updates-200.pt", "b")):
        (combined,) = [
            c
            for c in page.cells
            if c.selection == unions[1]
            and c.subject == subject
            and c.opponent is None
            and not c.split
            and c.commit is None
        ]
        parts = [
            c
            for c in page.cells
            if c.selection in components
            and c.subject == subject
            and not c.split
            and c.commit is None
        ]
        assert combined.rows == sum(c.rows for c in parts)
        assert combined.matches == sum(c.matches for c in parts)
        assert combined.value == pytest.approx(sum(c.value * c.rows for c in parts) / combined.rows)
    assert page.scores[0].unit == "games"


class KeysRead(MeasuredStorage):
    """Storage that keeps the key of every read, in order."""

    def __init__(self, storage: Storage) -> None:
        super().__init__(storage)
        self.read: list[str] = []

    def get(self, key: str) -> bytes:
        self.read.append(key)
        return super().get(key)

    def get_range(self, key: str, start: int, length: int) -> bytes:
        self.read.append(key)
        return super().get_range(key, start, length)


SCHEDULED = """
def eval_jobs(state):
    return []
"""


def test_a_page_reads_metrics_from_training_jobs_once_and_no_eval_blob(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("ETUDE_HOME", str(tmp_path / "home"))
    monkeypatch.setattr(sys, "path", list(sys.path))
    runs = tmp_path / "runs"
    file = experiment_file(tmp_path / "experiments", "lab", SCHEDULED)
    trained = open_run(experiment="lab", run="t", job="t", clocks=CLOCKS, directory=runs)
    for update in range(1, 200):
        trained.log({"loss": 1 / update}, updates=update)
    save(trained, tmp_path, range(100, 300, 100))
    trained.finish(timeout=30)
    play_matches(
        experiment="lab",
        environment=DUEL,
        matches=[duel(outside("u100", {"updates": 100}), HEURISTIC)],
        play=play_with_evidence,
        run="e",
        directory=runs,
    )
    storage = KeysRead(DirectoryStorage(runs))
    assert [key for key in storage.keys("") if key.endswith(EVAL_BLOCK_PACK)]

    # eval_jobs(state) is given the experiment's checkpoints: no metric block or index is read.
    state = observe(storage, "lab")
    assert [len(run.checkpoints) for run in state.runs] == [2]
    metrics = [key for key in storage.read if "/metrics/" in key]
    assert metrics and all(_attempt(key) for key in metrics)

    storage.read.clear()
    page = build_report_page(storage, read_experiment(file))
    assert "loss" in page.training.metrics and page.cells
    assert not [key for key in storage.read if key.endswith(EVAL_BLOCK_PACK)]
    # The training reader takes an eval run's declaration and state, nothing more;
    # the eval database its index and tables.
    evals = {key.split("/e/", 1)[1] for key in storage.read if "/e/" in key}
    assert {k for k in evals if not k.startswith("blocks/")} <= {
        "run.json",
        "state.json",
        "environment.json",
        "outcome.json",
        "tournament.json",
    }
    assert {k.rsplit("/", 1)[1] for k in evals if k.startswith("blocks/")} <= {
        "block.json",
        "plays.parquet",
        "games.parquet",
    }
    # A training run's cumulative indexes are read once per build, not once per reader.
    indexes = [key for key in storage.read if key.endswith((".index.json", ".permanent.json"))]
    assert indexes and len(indexes) == len(set(indexes))


def _attempt(key: str) -> bool:
    """Whether a key under a run's `metrics/` is an attempt record, not a block or index."""
    name = "metrics/" + key.rsplit("/metrics/", 1)[1]
    return parse(name) is None and not name.endswith((".index.json", ".permanent.json"))


REVISED = """
from etude.eval.match import environment
from tests.eval.stored import stored_inference, stored_relative
from etude.eval.records import CheckpointSlot, Benchmark, Code, Seating, checkpoint_player
from etude.jobs import EvalJob
from etude.report import Curve, Matches, Report, Score
from tests.eval.games import play

# A later revision of the file: its environment carries another source digest.
DUEL = environment("duel", config={"source": SOURCE})
DIRECT = stored_inference(config={"search": 0})
WEAK = Code(name="weak", source=[__file__], config={"strength": 0})


def eval_jobs(state):
    held = [each for run in state.runs for each in run.checkpoints]
    ladder = Benchmark(name="ladder", environment=DUEL, seatings=(
        Seating(name="vs weak", players=(DIRECT, WEAK), configs=({"deal": 0},), games=2),
    ))
    return EvalJob(tournament=ladder, play=play, checkpoints=held, max_hours=0.1)


def report():
    return Report(
        score=Score(table="plays", value="won"),
        evals=(Curve(matches=Matches(seating="vs weak")),),
    )
"""


def test_a_report_draws_what_eval_runs_recorded_after_the_file_changes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("ETUDE_HOME", str(tmp_path / "home"))
    monkeypatch.setattr(sys, "path", list(sys.path))
    runs = tmp_path / "runs"
    file = experiment_file(tmp_path / "experiments", "lab", REVISED.replace("SOURCE", "'v1'"))
    trained = open_run(experiment="lab", run="a", job="a", clocks=CLOCKS, directory=runs)
    save(trained, tmp_path, range(100, 300, 100))
    trained.finish(timeout=30)
    (first,) = advance(
        read_experiment(file), source=DirectoryStorage(runs), directory=runs
    ).tournaments
    assert first.played == 2
    drawn = build_report_page(DirectoryStorage(runs), read_experiment(file))

    file.write_text(REVISED.replace("SOURCE", "'v2'"))
    storage = MeasuredStorage(DirectoryStorage(runs))
    page = build_report_page(storage, read_experiment(file))
    # Exactly what the held runs recorded, with a note rather than a refusal.
    assert page.cells == drawn.cells and page.points == drawn.points
    assert [note for note in page.notes if "ladder" in note] == [
        "Tournament ladder is drawn as its eval runs recorded it:"
        " eval_jobs(state) now defines it otherwise (tournament_conflict)."
    ]
    # Both completed matches share one block index. Their tables stay cached.
    assert sum(key.endswith("/block.json") for key in storage.got) == 1
    assert not any(key.endswith(".parquet") for key in storage.got)
    # Declaration capture reads five local metadata files before projection.
    assert (storage.listings, storage.requests) == (1, 14)
    # Scheduling new games still needs the definition to agree.
    with pytest.raises(EtudeError, match="tournament_conflict"):
        advance(read_experiment(file), source=DirectoryStorage(runs), directory=runs)


SETUPS = """
from etude.eval.match import environment
from tests.eval.stored import stored_inference, stored_relative
from etude.eval.records import CheckpointSlot, Benchmark, Code, Seating, checkpoint_player
from etude.jobs import EvalJob
from etude.report import Curve, Matches, Report, Score
from tests.eval.games import play


def ladder(name, device):
    # How it runs is setup: the CUDA ladder is the CPU one's environment and players.
    duel = environment("duel", config={"world": "w6", "setup": {"device": device}})
    direct = stored_inference(config={"search": 0, "setup": {"device": device}})
    weak = Code(name="weak", config={"strength": 0, "setup": {"device": device}})
    seating = Seating(name="vs weak", players=(direct, weak), configs=({"deal": 0},), games=2)
    return Benchmark(name=name, environment=duel, seatings=(seating,))


def eval_jobs(state):
    (run,) = state.runs
    return [
        EvalJob(tournament=ladder("cpu", "cpu"), play=play, checkpoints=run.checkpoints[:1], max_hours=0.1),
        EvalJob(tournament=ladder("cuda", "cuda"), play=play, checkpoints=run.checkpoints, max_hours=0.1),
    ]


def report():
    return Report(
        score=Score(table="plays", value="won"),
        evals=(Curve(matches=Matches(seating="vs weak")),),
    )
"""


def test_a_seating_pools_every_tournament_and_setup_that_played_it(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("ETUDE_HOME", str(tmp_path / "home"))
    monkeypatch.setattr(sys, "path", list(sys.path))
    runs = tmp_path / "runs"
    file = experiment_file(tmp_path / "experiments", "lab", SETUPS)
    trained = open_run(experiment="lab", run="a", job="a", clocks=CLOCKS, directory=runs)
    save(trained, tmp_path, range(100, 300, 100))
    trained.finish(timeout=30)
    passes = advance(
        read_experiment(file), source=DirectoryStorage(runs), directory=runs
    ).tournaments
    # The CUDA ladder reuses the match the CPU one played for 100: one match, one setup apart.
    assert {each.tournament: each.played for each in passes} == {"cpu": 1, "cuda": 1}
    page = build_report_page(DirectoryStorage(runs), read_experiment(file))
    assert len(page.environments) == 1
    assert not [note for note in page.notes if "also played in" in note]
    weak = player(page, "weak")
    pooled = selection(page, None, seating="vs weak")
    cells = {
        page.players[c.subject].at["updates"]: c.matches
        for c in page.cells
        if c.selection == pooled and c.opponent == weak and not c.split and c.commit is None
    }
    # Both checkpoints, each from its one match, whichever tournament held it.
    assert cells == {100: 1, 200: 1}
    # One point per checkpoint: 100, held by both tournaments, is not drawn twice.
    points = sorted((p.at["updates"], p.matches) for p in page.points if p.selection == pooled)
    assert points == [(100, 1), (200, 1)]


FIXED_PAIRS = """
from etude.report import Curve, Matches, Report, Score


def report():
    return Report(
        score=Score(table="plays", value="won", reference=0.5),
        clock="updates",
        evals=(Curve(matches=tuple(Matches(seating=f"at-{n}") for n in (100, 200))),),
    )
"""


def test_fixed_pairs_are_drawn_once_where_their_first_seat_stood(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    runs = tmp_path / "runs"
    file = experiment_file(tmp_path / "experiments", "lab", FIXED_PAIRS)
    monkeypatch.setenv("ETUDE_HOME", str(tmp_path / "home"))
    monkeypatch.setenv("ETUDE_SOURCE_DIR", str(file.parent))
    monkeypatch.setattr(sys, "path", list(sys.path))
    # Each seating pits one line's checkpoint against another line's at its own position,
    # as a comparison of two jobs at equal training does.
    seatings = tuple(
        Seating(
            name=f"at-{n}",
            players=(
                outside(f"large-{n}", {"updates": n}, "large", strength=9),
                outside(f"small-{n}", {"updates": n // 2}, "small"),
            ),
            configs=({"deal": 0},),
            games=2,
        )
        for n in (100, 200)
    )
    play_tournament(
        Benchmark(name="pairs", environment=DUEL, seatings=seatings),
        experiment="lab",
        play=play,
        directory=runs,
    )
    page = build_report_page(DirectoryStorage(runs), read_experiment(file))
    (pairs,) = [i for i, each in enumerate(page.selections) if isinstance(each, tuple)]
    assert page.drawn[pairs].seated
    # One point per pair, at the first seat's checkpoint and line: none for the second seat.
    drawn = sorted(
        (p.line, p.at["updates"], p.matches)
        for p in page.points
        if p.selection == pairs and not p.split and p.commit is None
    )
    assert drawn == [("large", 100, 1), ("large", 200, 1)]


def test_curve_can_draw_a_rate_beside_the_report_score(
    lab: tuple[Path, Path], tmp_path: Path
) -> None:
    runs, _ = lab
    file = experiment_file(
        tmp_path,
        "lab",
        """
from etude.report import Curve, Report, Score

def report():
    rate = Score(table="plays", value="won", per="won")
    return Report(score=Score(table="plays", value="won"),
                  evals=(Curve(score=rate), Curve(), Curve(score=rate)))
""",
    )
    page = build_report_page(DirectoryStorage(runs), read_experiment(file))
    assert [s.per for s in page.scores] == [None, "won"]
    assert any(0 < c.value < 1 for c in page.cells if c.score == 0)
    rates = [c.value for c in page.cells if c.score == 1]
    assert rates and set(rates) == {1}


def test_curve_score_range_fixes_the_axis_and_reaches_the_page(
    lab: tuple[Path, Path], tmp_path: Path
) -> None:
    runs, _ = lab
    file = experiment_file(
        tmp_path,
        "lab",
        """
from etude.report import Curve, Report, Score

def report():
    rate = Score(table="plays", value="won", per="won", range=(0, 1))
    return Report(score=Score(table="plays", value="won"), evals=(Curve(score=rate), Curve()))
""",
    )
    page = build_report_page(DirectoryStorage(runs), read_experiment(file))
    assert [s.range for s in page.scores] == [None, (0.0, 1.0)]
    assert '"range": [0.0, 1.0]' in json.dumps(page.model_dump(mode="json"))
    with pytest.raises(ValueError, match="low to high"):
        Score(table="plays", value="won", range=(1, 0))


def test_scorecard_validates_details_without_adding_comparison_splits() -> None:
    with pytest.raises(ValueError, match="pattern"):
        Scorecard(details=("bad-name",))
    measure = Score(table="tactics", value="solved")
    report = Report(evals=(Scorecard(details=("reason",), score=measure),))
    assert report.scores() == (measure,)
    assert report.columns() == ()


def test_scorecard_embeds_scenario_items_and_failed_policies_beside_games(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    runs = tmp_path / "runs"
    file = experiment_file(
        tmp_path,
        "scorecard_scenarios",
        """
from etude.report import Curve, Matches, Report, Score, Scorecard

def report():
    tactics = Score(table="tactics", value="solved", per="trials", range=(0, 1))
    scenarios = Matches(tournament="tactics", tag="scenarios")
    return Report(
        clock="updates",
        labels={"small": "Small net"},
        score=Score(table="games", value="won"),
        evals=(
            Curve(matches=Matches(tournament="paired")),
            Curve(score=tactics, matches=scenarios),
            Scorecard(details=("reason", "nulls"),
                      score=tactics, matches=scenarios),
            Scorecard(score=tactics, matches=Matches(tournament="paired")),
            Scorecard(score=Score(table="tactics", value="band"),
                      matches=Matches(tournament="tactics", seating="expert")),
        ),
    )
""",
    )
    monkeypatch.setenv("ETUDE_HOME", str(tmp_path / "home"))
    for name in ("small", "large"):
        run = open_run(experiment=file.stem, run=name, job=name, clocks=CLOCKS, directory=runs)
        save(run, tmp_path, range(100, 300, 100))
        run.finish(timeout=30)
    trained = tuple(c.ref for c in observe(runs, file.stem, retained=()).checkpoints)
    expert, broken = Code(name="expert"), Code(name="broken")
    untagged = Code(name="untagged")
    external = outside("u300", {"updates": 300}, "external")
    opponent = Code(name="scripted")
    tactics = Benchmark(
        name="tactics",
        environment=environment(
            "probes",
            scenarios=Scenarios(
                table="tactics",
                version="1",
                items=(
                    Scenario(name="<fork>", category="attack"),
                    Scenario(name="pin", category="attack"),
                    Scenario(name="guard", category="defense"),
                ),
            ),
        ),
        seatings=(
            Seating(
                name="checkpoints",
                players=(CheckpointSlot(), opponent),
                games=1,
                tags=("scenarios",),
            ),
            Seating(name="expert", players=(expert, opponent), games=1, tags=("scenarios",)),
            Seating(name="broken", players=(broken, opponent), games=1, tags=("scenarios",)),
            Seating(name="untagged", players=(untagged, opponent), games=1),
        ),
    )
    with evaluating(
        tactics, experiment=file.stem, checkpoints=(*trained, external.checkpoint),
        directory=runs,
    ) as active:  # fmt: skip
        for match in active.matches:
            if match.players[0] in (broken, untagged):
                with pytest.raises(EtudeError, match="match_failed"):
                    active.fail(match, ValueError("no moves returned"))
                continue
            active.store(
                match,
                {
                    "tactics": [
                        {"item": "<fork>", "solved": 1, "trials": 3, "band": 2},
                        {
                            "item": "pin",
                            "solved": None,
                            "trials": 50,
                            "reason": "position unavailable",
                            "nulls": None,
                        },
                        {"item": "guard", "solved": 1, "trials": 1},
                    ]
                },
            )
    paired = Benchmark(
        name="paired",
        environment=DUEL,
        seatings=(Seating(name="test", players=(CheckpointSlot(), expert), games=1),),
    )
    with evaluating(
        paired, experiment=file.stem, checkpoints=trained[:1], directory=runs
    ) as active:
        (match,) = active.matches
        active.store(match, {"games": [{"seat": 0, "won": 1}, {"seat": 1, "won": 0}]})

    query_log: list[str] = []

    def trace[**P, R](
        read: Callable[Concatenate[duckdb.DuckDBPyConnection, P], R],
    ) -> Callable[Concatenate[duckdb.DuckDBPyConnection, P], R]:
        def traced(db: duckdb.DuckDBPyConnection, /, *args: P.args, **kwargs: P.kwargs) -> R:
            db.execute("set enable_logging = true")
            result = read(db, *args, **kwargs)
            query_log.extend(
                message
                for (message,) in db.sql(
                    "select message from duckdb_logs() where type = 'QueryLog'"
                ).fetchall()
            )
            return result

        return traced

    monkeypatch.setattr(reports, "_score_evals", trace(reports._score_evals))
    page = build_report_page(DirectoryStorage(runs), read_experiment(file))
    assert "<fork>" not in reports.render(page)
    assert sum("r join selected using (run, match)" in q for q in query_log) == 1
    assert Absent(table="tactics", column="nulls") not in page.absent
    assert {page.scores[c.score].table for c in page.cells} == {"games", "tactics"}

    cards = page.scorecards
    view, expert_view = cards.views
    assert (view.panel, view.score) == (2, 1)
    assert (expert_view.panel, expert_view.score) == (4, 2)
    (expert_index,) = expert_view.matches
    assert expert_index in view.matches
    assert page.players[cards.matches[expert_index].subject].name == "expert"
    assert len(cards.matches) == len(view.matches)
    assert view.commit is None
    policies = [cards.matches[i] for i in view.matches]
    placed = [page.players[m.subject] for m in policies if page.players[m.subject].placed]
    assert {(run_name(page, p.run), int(p.at["updates"])) for p in placed} == {
        ("small", 100),
        ("small", 200),
        ("large", 100),
        ("large", 200),
        (None, 300),
    }
    assert page.report.labels == {"small": "Small net"}
    assert {page.players[f.players[0]].name for f in page.failures} == {"broken", "untagged"}
    (failure,) = (page.failures[i] for i in view.failures)
    assert page.players[failure.players[0]].name == "broken"
    assert failure.error == "ValueError: no moves returned"

    (items,) = cards.items.values()
    assert {(i.category, i.name) for i in items} == {
        ("attack", "<fork>"),
        ("attack", "pin"),
        ("defense", "guard"),
    }
    for policy in policies:
        item_rows = {items[i].name: j for j, i in enumerate(policy.items)}
        pin = item_rows["pin"]
        assert policy.columns["reason"][pin] == "position unavailable"
        if policy.subject == cards.matches[expert_index].subject:
            assert policy.columns["band"][item_rows["<fork>"]] == 2
        else:
            assert "band" not in policy.columns
        assert "nulls" not in policy.columns
        (cell,) = [
            c
            for c in page.cells
            if c.subject == policy.subject
            and c.selection == view.selection
            and c.score == view.score
            and c.opponent is not None
        ]
        assert cell.opponent is not None and page.players[cell.opponent].name == "scripted"
        assert cell.value == 0.5
        assert {
            item: (policy.columns["solved"][i], policy.columns["trials"][i])
            for item, i in item_rows.items()
        } == {"<fork>": (1, 3), "guard": (1, 1), "pin": (None, 50)}


def test_scorecard_keeps_scenarios_without_a_scored_value(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    runs = tmp_path / "runs"
    file = experiment_file(
        tmp_path,
        "scorecard_missing_scenarios",
        """
from etude.report import Report, Score, Scorecard

def report():
    return Report(evals=(Scorecard(score=Score(table="tactics", value="solved")),))
""",
    )
    monkeypatch.setenv("ETUDE_HOME", str(tmp_path / "home"))
    scenarios = Scenarios(
        table="tactics", version="probes-1", items=(Scenario(name="fork", category="attack"),)
    )
    opponent = Code(name="opponent")
    blank, unscored, failed = [
        duel(Code(name=name), opponent) for name in ("blank", "unscored", "failed")
    ]
    with evaluating(
        environment("probes", scenarios=scenarios),
        experiment=file.stem,
        matches=[blank, unscored, failed],
        directory=runs,
    ) as active:
        active.store(blank, {"other": [{"seat": 0, "finished": True}]})
        active.store(unscored, {"tactics": [{"seat": 0, "item": "fork", "solved": None}]})
        with pytest.raises(EtudeError, match="match_failed"):
            active.fail(failed, ValueError("unable to load position"))

    page = build_report_page(DirectoryStorage(runs), read_experiment(file))
    cards = page.scorecards
    (view,) = cards.views
    assert {
        page.players[cards.matches[i].subject].name: cards.matches[i].items for i in view.matches
    } == {
        "blank": (),
        "unscored": (0,),
    }
    assert cards.items == {0: scenarios.items}
    assert all("solved" not in match.columns for match in cards.matches)
    assert [page.players[page.failures[i].players[0]].name for i in view.failures] == ["failed"]


@pytest.mark.parametrize("declare", [False, True])
def test_scorecard_requires_a_declaration_for_the_selected_table(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, declare: bool
) -> None:
    runs = tmp_path / "runs"
    monkeypatch.setenv("ETUDE_HOME", str(tmp_path / "home"))
    file = experiment_file(
        tmp_path,
        f"undeclared_scorecard_{declare}",
        """
from etude.report import Report, Score, Scorecard

def report():
    return Report(evals=(
        Scorecard(score=Score(table="tactics", value="solved")),
        Scorecard(score=Score(table="tactic", value="solved")),
    ))
""",
    )
    scenarios = Scenarios(
        table="tactics", version="1", items=(Scenario(name="fork", category="attack"),)
    )
    match = duel(Code(name="policy"), Code(name="opponent"))
    with evaluating(
        environment("probes", scenarios=scenarios if declare else None),
        experiment=file.stem,
        matches=[match],
        directory=runs,
    ) as active:
        row: Row = {"seat": 0, "item": "fork", "category": "attack", "solved": 1}
        active.store(match, {"tactics": [row]})

    page = build_report_page(DirectoryStorage(runs), read_experiment(file))
    assert {card.panel for card in page.scorecards.views} == ({0} if declare else set())
    assert Absent(table="tactic", column="solved") in page.absent


def test_scorecard_views_isolate_environments_and_show_latest_evaluated_headline(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    runs = tmp_path / "runs"
    file = experiment_file(
        tmp_path,
        "scorecard_commits",
        """
from etude.report import Report, Score, Scorecard

def report():
    return Report(evals=(Scorecard(score=Score(table="tactics", value="solved", per="trials")),))
""",
    )
    monkeypatch.setenv("ETUDE_HOME", str(tmp_path / "home"))
    external = outside("u400", {"updates": 400}, "external")
    for version, value, commit, wall_ms in (
        ("superseded", 0, "a" * 40, 500),
        ("first", 1, "a" * 40, 1000),
        ("latest", 3, "b" * 40, 2000),
        ("unscored", None, "c" * 40, 3000),
    ):
        monkeypatch.setattr("etude.eval.run._now_ms", lambda wall_ms=wall_ms: wall_ms)
        policy = external.model_copy(
            update={"version": external.version.model_copy(update={"commit": commit})}
        )
        scenarios = Scenarios(
            table="tactics", version=version, items=(Scenario(name=version, category="attack"),)
        )
        with evaluating(
            environment(version, scenarios=scenarios), experiment=file.stem, matches=[duel(policy, Code(name="scripted"))],
            directory=runs, run=version,
        ) as active:  # fmt: skip
            (match,) = active.matches
            active.store(match, {"tactics": [{"item": version, "solved": value, "trials": 4}]})
    page = build_report_page(DirectoryStorage(runs), read_experiment(file))
    cards = page.scorecards
    assert len(cards.matches) == 3
    assert {item.name for items in cards.items.values() for item in items} == {
        "first",
        "latest",
        "unscored",
    }
    assert {
        view.commit: [
            (
                page.environments[cards.matches[i].environment].name.split(" · ")[0],
                cards.matches[i].columns.get("solved"),
            )
            for i in view.matches
        ]
        for view in cards.views
    } == {
        None: [("latest", (3,))],
        "a" * 40: [("first", (1,))],
        "b" * 40: [("latest", (3,))],
        "c" * 40: [("unscored", None)],
    }
    assert any("1 value was also played in first" in note for note in page.notes)
    assert page.headline() == "tactics.solved 0.75"


def test_one_unplaced_opponent_keeps_the_paired_comparisons(tmp_path: Path) -> None:
    file = experiment_file(tmp_path, "only_opponent")
    with evaluating(
        DUEL, experiment=file.stem, directory=tmp_path / "runs",
        matches=[duel(outside("u100", {"updates": 100}), HEURISTIC)],
    ) as active:  # fmt: skip
        (match,) = active.matches
        active.store(match, {"games": [{"seat": 0, "won": 1}, {"seat": 1, "won": 0}]})
    page = build_report_page(DirectoryStorage(tmp_path / "runs"), read_experiment(file))
    (cell,) = page.cells
    assert not cell.fixed and cell.opponent is not None
    assert (page.players[cell.subject].name, page.players[cell.opponent].name, cell.value) == (
        "u100",
        "heuristic",
        1,
    )


def test_opponents_are_named_as_anchors_only_after_they_meet(tmp_path: Path) -> None:
    runs = tmp_path / "runs"
    file = experiment_file(tmp_path, "lab", EVALUATION_ONLY)
    learner = outside("u100", {"updates": 100})
    weak, strong = (outside(name, {}, strength=n) for name, n in (("weak", 1), ("strong", 8)))
    play_matches(
        experiment="lab",
        environment=DUEL,
        matches=[duel(learner, weak), duel(learner, strong)],
        play=play,
        run="opponents",
        directory=runs,
    )
    page = build_report_page(DirectoryStorage(runs), read_experiment(file))
    assert not any("Drawn as anchors" in n for n in page.notes)
    assert {page.players[c.subject].name for c in page.cells} == {"u100"}
    assert {page.players[c.opponent].name for c in page.cells if c.opponent is not None} == {
        "weak",
        "strong",
    }

    play_matches(
        experiment="lab",
        environment=DUEL,
        matches=[duel(weak, strong)],
        play=play,
        run="anchors",
        directory=runs,
    )
    page = build_report_page(DirectoryStorage(runs), read_experiment(file))
    (note,) = [n for n in page.notes if "Drawn as anchors" in n]
    assert "weak" in note and "strong" in note


def test_environment_note_counts_only_the_overlapping_checkpoint_score(tmp_path: Path) -> None:
    runs = tmp_path / "runs"
    file = experiment_file(tmp_path, "lab", EVALUATION_ONLY)
    a, b = (outside(f"u{n}", {"updates": n}) for n in (100, 200))
    for name, learner in (("first", a), ("second", b)):
        play_matches(
            experiment="lab",
            environment=environment(name),
            matches=[duel(learner, HEURISTIC)],
            play=play,
            run=name,
            directory=runs,
        )
    page = build_report_page(DirectoryStorage(runs), read_experiment(file))
    assert not any("also played in" in n for n in page.notes)

    play_matches(
        experiment="lab",
        environment=environment("second"),
        matches=[duel(a, HEURISTIC)],
        play=play,
        run="overlap",
        directory=runs,
    )
    page = build_report_page(DirectoryStorage(runs), read_experiment(file))
    (note,) = [n for n in page.notes if "also played in" in n]
    assert note.startswith("1 value was also played in first")
    assert {
        (page.players[c.subject].name, page.environments[c.environment].name) for c in page.cells
    } == {("u100", "second"), ("u200", "second")}


def test_curve_names_an_outside_checkpoint_only_when_it_draws_its_score(tmp_path: Path) -> None:
    runs = tmp_path / "runs"
    file = experiment_file(tmp_path, "lab", CURVE_ONLY)
    learner = outside("u100", {"updates": 100})
    baseline = outside("baseline", {}, strength=3)
    play_matches(
        experiment="lab",
        environment=DUEL,
        matches=[duel(learner, baseline), duel(HEURISTIC, baseline), duel(HEURISTIC, HEURISTIC)],
        play=play,
        run="vs-baseline",
        directory=runs,
    )
    page = build_report_page(DirectoryStorage(runs), read_experiment(file))
    assert not any("Drawn as anchors" in n for n in page.notes)
    assert not any(c.subject == c.opponent for c in page.cells)

    play_matches(
        experiment="lab",
        environment=DUEL,
        matches=[duel(learner, HEURISTIC)],
        play=play,
        run="vs-heuristic",
        directory=runs,
    )
    (note,) = [
        n
        for n in build_report_page(DirectoryStorage(runs), read_experiment(file)).notes
        if "Drawn as anchors" in n
    ]
    assert note.endswith(": baseline.")


@pytest.mark.parametrize(
    ("other_opponents", "crosstable", "count"),
    [
        pytest.param((), False, 2, id="sole-opponent-backs-each-score"),
        pytest.param(("c",), False, 0, id="only-named-opponent-selectable"),
        pytest.param(("a", "b"), False, 2, id="only-aggregates-selectable"),
        pytest.param(("a", "b"), True, 4, id="crosstable-also-draws-both-pairs"),
    ],
)
def test_environment_notes_count_selectable_placed_pairs(
    tmp_path: Path, other_opponents: tuple[str, ...], crosstable: bool, count: int
) -> None:
    runs = tmp_path / "runs"
    report = EVALUATION_ONLY if crosstable else CURVE_ONLY
    file = experiment_file(tmp_path, "lab", report)
    checkpoints = {
        name: outside(f"u{at}", {"updates": at}, line="learner" if crosstable else name)
        for name, at in (("a", 100), ("b", 200), ("c", 300))
    }
    pair = duel(checkpoints["a"], checkpoints["b"])
    for name, matches in (
        ("first", [pair]),
        ("second", [pair, *(duel(checkpoints[k], HEURISTIC) for k in other_opponents)]),
    ):
        play_matches(
            experiment="lab",
            environment=environment(name),
            matches=matches,
            play=play,
            run=name,
            directory=runs,
        )
    notes = [
        n
        for n in build_report_page(DirectoryStorage(runs), read_experiment(file)).notes
        if "also played in" in n
    ]
    assert [n.split(" also played in")[0] for n in notes] == (
        [f"{count} values were"] if count else []
    )


def test_seated_points_pool_matches_like_compare(tmp_path: Path) -> None:
    runs = tmp_path / "runs"
    file = experiment_file(
        tmp_path,
        "lab",
        """
from etude.report import Curve, Matches, Report, Score

def report():
    return Report(
        score=Score(table="plays", value="hits", per="attacks"),
        evals=(Curve(matches=tuple(Matches(seating=name) for name in ("a", "b", "c", "alias"))),),
    )
""",
    )
    subject = outside("u100", {"updates": 100})
    seatings = tuple(
        Seating(name=name, players=(subject, Code(name=name)), games=games)
        for name, games in (("a", 1), ("b", 2), ("c", 4))
    )
    benchmark = Benchmark(
        name="controls",
        environment=DUEL,
        seatings=(*seatings, seatings[0].model_copy(update={"name": "alias"})),
    )
    with evaluating(benchmark, experiment="lab", directory=runs) as run:
        for match in run.matches:
            hits, attacks = {"a": (1, 1), "b": (1, 2), "c": (0, 3)}[match.players[1].name]
            run.store(match, {"plays": [{"seat": 0, "hits": hits, "attacks": attacks}]})
    with statsdb("lab", runs) as db:
        (pooled,) = [
            comparison
            for comparison in compare(db, table="plays", value="hits", per="attacks")
            if comparison.subject == (subject.key,) and comparison.opponent is None
        ]

    page = build_report_page(DirectoryStorage(runs), read_experiment(file))
    (panel,) = page.panel_selections
    (point,) = [p for p in page.points if p.selection == panel.selection]
    (cell,) = [
        c for c in page.cells if c.selection == selection(page, "controls") and c.opponent is None
    ]
    assert point.value == pooled.value == cell.value == 3 / 17
    assert point.interval == pooled.interval == cell.interval
    assert point.interval is not None and point.interval[0] < point.value < point.interval[1]
    assert point.rows == pooled.rows == cell.rows == 7
    assert point.matches == pooled.matches == cell.matches == 7
    assert point.environment == cell.environment
    assert {page.players[o].name for o in point.opponents} == {"a", "b", "c"}


def test_seated_points_and_notes_follow_the_newest_environment(tmp_path: Path) -> None:
    runs = tmp_path / "runs"
    file = experiment_file(
        tmp_path,
        "lab",
        """
from etude.report import Curve, Matches, Report, Score

def report():
    return Report(score=Score(table="plays", value="won"), evals=(
        Curve(matches=(Matches(seating="first"), Matches(seating="second"))),
        Curve(matches=Matches(seating="reversed")),
    ))
""",
    )
    checkpoint = outside("u100", {"updates": 100}).checkpoint
    held = stored_inference(config={"strength": 0})
    for name, rival in (("first", HEURISTIC), ("second", outside("baseline", {}, strength=8))):
        env = environment(name)
        play_tournament(
            Benchmark(
                name=name,
                environment=env,
                seatings=(
                    Seating(name=name, players=(held, rival), games=1),
                    Seating(name="reversed", players=(HEURISTIC, held), games=1),
                ),
            ),
            experiment="lab",
            play=play,
            checkpoint=checkpoint,
            directory=runs,
        )
        # Also overlap in a selection neither curve offers.
        play_matches(
            experiment="lab",
            environment=env,
            matches=[
                duel(outside("baseline", {}, strength=8), HEURISTIC),
                duel(outside("u300", {"updates": 300}), HEURISTIC),
            ],
            play=play,
            run=f"outside-{name}",
            directory=runs,
        )
    page = build_report_page(DirectoryStorage(runs), read_experiment(file))
    (note,) = [n for n in page.notes if "also played in" in n]
    # Both the union and the reversed seating have an older result.
    assert note.startswith("2 values were also played in first;")
    assert not any("Drawn as anchors" in n for n in page.notes)
    union, reversed_seats = (p.selection for p in page.panel_selections)
    (point,) = [p for p in page.points if p.selection == union]
    assert (point.at["updates"], point.matches, point.interval) == (100, 1, None)
    assert point.environment == 0 and page.environments[point.environment].name == "second"
    assert [page.players[o].name for o in point.opponents] == ["baseline"]
    assert [
        (p.at["updates"], p.value, p.matches) for p in page.points if p.selection == reversed_seats
    ] == [(100, 1.0, 1)]


def test_seated_points_record_unplayed_and_failed_only_for_the_held_checkpoint(
    tmp_path: Path,
) -> None:
    runs = tmp_path / "runs"
    with open_run(
        experiment="lab",
        run="a",
        clocks=[Clock(name="updates", meaning="optimizer updates", kind="step")],
        directory=runs,
    ) as run:
        for updates in (200, 300, 400, 500, 600, 1000):
            weights = tmp_path / f"u{updates}.pt"
            weights.write_bytes(f"u{updates}".encode())
            run.checkpoint(weights, updates=updates)

    file = experiment_file(
        tmp_path,
        "lab",
        """
from etude.eval.match import environment
from etude.eval.records import Benchmark, CheckpointSlot, Fraction, Seating
from etude.jobs import EvalJob
from etude.report import Curve, Matches, Report, Score
from tests.eval.games import play

DUEL = environment("duel")


def eval_jobs(state):
    by_u = {int(c.at["updates"]): c for r in state.runs for c in r.checkpoints}
    held = [by_u[u] for u in (400, 600, 1000) if u in by_u]
    half = Benchmark(
        name="half",
        environment=DUEL,
        seatings=(
            Seating(
                name="vs half",
                players=(CheckpointSlot(), Fraction(clock="updates", value=0.5)),
                configs=({"deal": 1},),
                games=2,
            ),
        ),
    )
    return [EvalJob(tournament=half, play=play, checkpoints=held, max_hours=0.1)]


def report():
    return Report(
        score=Score(table="plays", value="won"),
        evals=(Curve(title="Half", matches=Matches(seating="vs half")),),
    )
""",
    )

    state = observe(runs, "lab")
    by_u = {int(c.at["updates"]): c for r in state.runs for c in r.checkpoints}
    half = Benchmark(
        name="half",
        environment=DUEL,
        seatings=(
            Seating(
                name="vs half",
                players=(CheckpointSlot(), Fraction(clock="updates", value=0.5)),
                configs=({"deal": 1},),
                games=2,
            ),
        ),
    )

    # Play u400 vs u200 and u600 vs u300; leave u1000 vs u500 unplayed.
    for u in (400, 600):
        play_tournament(
            half,
            experiment="lab",
            play=play,
            checkpoint=by_u[u].ref,
            lines=state.lines,
            directory=runs,
        )

    page = build_report_page(DirectoryStorage(runs), read_experiment(file))
    sel = page.panel_selections[0].selection
    assert sel is not None
    by_updates = {int(p.at["updates"]): p for p in page.points if p.selection == sel}
    assert set(by_updates) == {400, 600, 1000}
    assert by_updates[400].value is not None and by_updates[600].value is not None
    # u1000 is held for the unplayed u1000 vs u500 match; u500 only sat in seat 2 and gets no Point.
    assert (by_updates[1000].value, by_updates[1000].unplayed, by_updates[1000].failed) == (
        None,
        1,
        0,
    )
    assert 500 not in by_updates

    # Now fail deal 1 for u1000 vs u500: u1000 is marked failed, not u500.
    with pytest.raises(EtudeError):
        play_tournament(
            half,
            experiment="lab",
            play=play_failing_deal_one,
            checkpoint=by_u[1000].ref,
            lines=state.lines,
            directory=runs,
        )
    page_failed = build_report_page(DirectoryStorage(runs), read_experiment(file))
    sel_failed = page_failed.panel_selections[0].selection
    assert sel_failed is not None
    by_updates_failed = {
        int(p.at["updates"]): p for p in page_failed.points if p.selection == sel_failed
    }
    assert set(by_updates_failed) == {400, 600, 1000}
    assert (
        by_updates_failed[1000].value,
        by_updates_failed[1000].failed,
        by_updates_failed[1000].unplayed,
    ) == (None, 1, 0)
    assert 500 not in by_updates_failed


def test_partially_scored_seated_point_keeps_failed_and_unplayed_counts(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr("etude.eval.pool.available_cpus", lambda: 2)
    monkeypatch.setattr("etude.eval.pool.memory_bytes", lambda: 2 * 1024**3)
    runs = tmp_path / "runs"
    with open_run(
        experiment="lab",
        run="a",
        clocks=[Clock(name="updates", meaning="optimizer updates", kind="step")],
        directory=runs,
    ) as run:
        for updates in (200, 400):
            weights = tmp_path / f"u{updates}.pt"
            weights.write_bytes(f"u{updates}".encode())
            run.checkpoint(weights, updates=updates)

    file = experiment_file(
        tmp_path,
        "lab",
        """
from etude.eval.match import environment
from etude.eval.records import Benchmark, CheckpointSlot, Fraction, Seating
from etude.jobs import EvalJob
from etude.report import Curve, Matches, Report, Score
from tests.eval.games import play

DUEL = environment("duel")


def eval_jobs(state):
    by_u = {int(c.at["updates"]): c for r in state.runs for c in r.checkpoints}
    held = [by_u[400]] if 400 in by_u else []
    played_half = Benchmark(
        name="half-a",
        environment=DUEL,
        seatings=(
            Seating(
                name="vs half",
                players=(CheckpointSlot(), Fraction(clock="updates", value=0.5)),
                configs=({"deal": 1}, {"deal": 2}),
                games=2,
            ),
        ),
    )
    pending_half = Benchmark(
        name="half-b",
        environment=DUEL,
        seatings=(
            Seating(
                name="vs half",
                players=(CheckpointSlot(), Fraction(clock="updates", value=0.5)),
                configs=({"deal": 3},),
                games=2,
            ),
        ),
    )
    return [
        EvalJob(tournament=played_half, play=play, checkpoints=held, max_hours=0.1),
        EvalJob(tournament=pending_half, play=play, checkpoints=held, max_hours=0.1),
    ]


def report():
    return Report(
        score=Score(table="plays", value="won"),
        evals=(Curve(title="Half", matches=Matches(seating="vs half")),),
    )
""",
    )

    state = observe(runs, "lab")
    by_u = {int(c.at["updates"]): c for r in state.runs for c in r.checkpoints}
    # Deal 1 fails, deal 2 succeeds in half-a; deal 3 in half-b stays unplayed.
    played_half = Benchmark(
        name="half-a",
        environment=DUEL,
        seatings=(
            Seating(
                name="vs half",
                players=(CheckpointSlot(), Fraction(clock="updates", value=0.5)),
                configs=({"deal": 1}, {"deal": 2}),
                games=2,
            ),
        ),
    )
    with pytest.raises(EtudeError):
        play_tournament(
            played_half,
            experiment="lab",
            play=play_failing_deal_one,
            checkpoint=by_u[400].ref,
            lines=state.lines,
            directory=runs,
        )

    page = build_report_page(DirectoryStorage(runs), read_experiment(file))
    sel = page.panel_selections[0].selection
    assert sel is not None
    scored = [p for p in page.points if p.selection == sel and p.value is not None]
    assert len(scored) == 1
    assert scored[0].at["updates"] == 400.0
    assert (scored[0].matches, scored[0].failed, scored[0].unplayed) == (1, 1, 1)
    # A status point is also emitted so split/commit filters with no scored cell still show failures.
    status = [p for p in page.points if p.selection == sel and p.value is None]
    assert len(status) == 1
    assert status[0].at["updates"] == 400.0
    assert (status[0].failed, status[0].unplayed) == (1, 1)
