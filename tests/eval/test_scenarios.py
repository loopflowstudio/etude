"""A benchmark plays authored scenarios with a common scripted opponent."""

import json
from pathlib import Path
from textwrap import dedent

import pytest

from etude.cli import main
from etude.errors import EtudeError, LauncherError
from etude.eval.match import environment
from etude.eval.query import compare, statsdb
from etude.eval.records import Code, Environment, Match, Scenario, Scenarios
from etude.eval.result import Row
from etude.eval.tournament import evaluating, scores
from etude.jobs import EvalJob
from etude.page import Page
from tests.eval.games import play


def test_short_evaluation_requires_an_opponent() -> None:
    with pytest.raises(LauncherError, match="an EvalJob needs an opponent and a game count"):
        EvalJob(play=play, games=1)


def test_scenarios_version_and_items_identify_the_environment() -> None:
    fork = Scenario(name="fork", category="attack")
    scenarios = Scenarios(table="tactics", version="1", items=(fork,))
    original = Environment(name="probes", files="0" * 64, scenarios=scenarios)
    assert Environment.model_validate_json(original.model_dump_json()).identity == original.identity
    for different in (
        Scenarios(table="tactics", version="2", items=(fork,)),
        Scenarios(table="tactics", version="1", items=(Scenario(name="fork", category="pin"),)),
        Scenarios(table="tactics", version="1", items=(Scenario(name="other", category="attack"),)),
    ):
        assert different.identity != scenarios.identity
        assert original.model_copy(update={"scenarios": different}).identity != original.identity
    with pytest.raises(ValueError, match="duplicate_scenario_item"):
        Scenarios(table="tactics", version="1", items=(fork, fork))


@pytest.mark.parametrize(
    ("rows", "error"),
    (
        ([{"seat": 0, "item": "unknown"}], "unknown_scenario_item"),
        ([{"seat": 0, "position": "fork"}], "scenario_row_needs_item"),
        ([{"seat": 0, "item": "fork", "category": "defense"}], "scenario_category_mismatch"),
        ([{"seat": 0, "item": "fork"}] * 2, "duplicate_scenario_row"),
        ([{"seat": 1, "item": "fork"}], "scenario_row_needs_first_seat"),
        ([{"seat": None, "item": "fork"}], "scenario_row_needs_first_seat"),
        ([{"seat": False, "item": "fork"}], "scenario_row_needs_first_seat"),
    ),
)
def test_bad_scenario_rows_fail_the_match_before_tables_are_stored(
    tmp_path: Path, rows: list[Row], error: str
) -> None:
    scenarios = Scenarios(
        table="tactics", version="1", items=(Scenario(name="fork", category="attack"),)
    )
    match = Match(players=(Code(name="policy"), Code(name="opponent")))
    with evaluating(
        environment("probes", scenarios=scenarios),
        experiment="invalid_scenarios",
        matches=[match],
        directory=tmp_path,
    ) as active:
        with pytest.raises(EtudeError, match=error):
            active.store(match, {"ordinary": [{"seat": 0, "won": 1}], "tactics": rows})
    with statsdb("invalid_scenarios", tmp_path) as db:
        assert db.sql("select state from matches").fetchall() == [("failed",)]
        assert "ordinary" not in {name for (name,) in db.sql("show tables").fetchall()}


def test_cli_plays_scenarios_beside_ordinary_games_and_reuses_deliveries(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    file = tmp_path / "tactics_with_games.py"
    file.write_text(
        dedent("""\
        import os
        import etude
        from etude.report import Curve, Matches, Scorecard
        from pydantic import BaseModel

        class Config(BaseModel):
            size: int

        def train(config: Config) -> None:
            with etude.track(config=config, clocks=["updates"]) as run:
                for updates in (1, 2):
                    path = run.out / f"policy-{updates}.txt"
                    path.write_text(str(config.size * updates))
                    run.checkpoint(path, updates=updates)

        def training_jobs() -> list[etude.TrainingJob]:
            return [
                etude.TrainingJob(name=name, train=train, config=Config(size=size), repo=None,
                                  max_hours=0.1)
                for name, size in (("small", 1), ("large", 2))
            ]

        def play(match: etude.Match) -> etude.Tables:
            return {"games": [{"seat": 0, "won": 1}, {"seat": 1, "won": 0}]}

        def play_scenarios(match: etude.Match) -> etude.Tables:
            player, opponent = match.players
            if opponent.name != "scripted":
                raise ValueError("scenarios require the scripted opponent")
            if isinstance(player, etude.CheckpointPlayer):
                solved = int(player.checkpoint.path.read_text())
            else:
                solved = 3 if player.name == "heuristic" else 0
            return {"tactics": [
                {"item": "fork", "solved": solved, "trials": 4, "band": "hard"},
                {"item": "pin", "solved": None, "trials": 1, "reason": "no position"},
                {"item": "guard", "solved": solved // 2, "trials": 2, "band": "easy"},
            ]}

        def eval_jobs(state: etude.ExperimentState) -> list[etude.EvalJob]:
            version = os.environ.get("ETUDE_TEST_SCENARIO_VERSION", "v1")
            name = os.environ.get("ETUDE_TEST_SCENARIO_NAME", "tactics")
            random = etude.Code(name="random")
            heuristic = etude.Code(name="heuristic")
            scenarios = etude.Scenarios(
                table="tactics", version=version,
                items=tuple(etude.Scenario(name=item, category=category) for item, category in
                            (("fork", "attack"), ("pin", "attack"), ("guard", "defense"),
                             ("bishop", "endgame"))),
            )
            world = etude.environment("probes", scenarios=scenarios)
            common = dict(workers=1, max_hours=0.1, repo=None)
            if os.environ.get("ETUDE_TEST_SCENARIO_KIND") == "round_robin":
                ladder = etude.RoundRobin(name=name, environment=world, config={}, games=1)
                return [etude.EvalJob(tournament=ladder, play=play, enter=(random, heuristic), **common)]
            trials = int(os.environ.get("ETUDE_TEST_SCENARIO_TRIALS", "4"))
            opponent = etude.Code(name="scripted")
            tactics = etude.Benchmark(
                name=name,
                environment=world,
                seatings=tuple(
                    etude.Seating(name=label, players=(player, opponent), games=1,
                                  config={"trials": trials})
                    for label, player in (("checkpoints", etude.CheckpointSlot()),
                                          ("random", random), ("heuristic", heuristic))
                ),
            )
            return [
                etude.EvalJob(name="paired", play=play, vs=random, games=2,
                              checkpoints=state.checkpoints, **common),
                etude.EvalJob(tournament=tactics, play=play_scenarios,
                              checkpoints=state.checkpoints, **common),
            ]

        def report() -> etude.Report:
            tactics = etude.Score(table="tactics", value="solved", per="trials", range=(0, 1), unit="trials")
            scenarios = Matches(tournament="tactics")
            return etude.Report(
                score=etude.Score(table="games", value="won"), clock="updates",
                evals=(
                    Curve(title="Games", matches=Matches(tournament="paired")),
                    Curve(title="Solve rate", score=tactics, matches=scenarios),
                    Scorecard(title="Tactics competency", details=("band", "reason"),
                              score=tactics, matches=scenarios),
                ),
            )
        """)
    )
    source = tmp_path / "runs"
    args = [str(file), "--source", str(source)]
    assert main(["train", *args]) == 0
    capsys.readouterr()
    assert main(["check", *args]) == 0
    checked = capsys.readouterr().out
    assert "paired  benchmark  4 checkpoints  8 matches  8 games" in checked
    assert "tactics  benchmark  4 checkpoints  6 matches  6 games" in checked
    assert main(["check", *args, "--format", "json"]) == 0
    plans = {plan["name"]: plan for plan in json.loads(capsys.readouterr().out)["evals"]}
    assert (plans["tactics"]["matches"], plans["tactics"]["games"]) == (6, 6)
    assert (plans["paired"]["matches"], plans["paired"]["games"]) == (8, 8)
    assert main(["smoke", *args, "--step", "eval"]) == 0
    smoked = capsys.readouterr().err
    paired, scenarios = (
        next(line for line in smoked.splitlines() if name in line)
        for name in ("smoke eval paired: passed", "smoke eval tactics: passed")
    )
    assert paired.endswith("(4 matches, 1 game each)")
    assert scenarios.endswith("(6 matches, 1 game each)")
    assert main(["eval", *args]) == 0
    evaluated = capsys.readouterr().out
    assert "eval paired: 8 new, 0 running, 0 failed, 8 played" in evaluated
    assert "eval tactics: 6 new, 0 running, 0 failed, 6 played" in evaluated
    assert main(["eval", *args]) == 0
    assert "nothing to play" in capsys.readouterr().out

    with statsdb(file.stem, source) as db:
        assert db.sql("select format from tournaments order by tournament").fetchall() == [
            ("benchmark",),
            ("benchmark",),
        ]
        assert db.sql("select count(*) from games").fetchone() == (16,)
        assert db.sql("select distinct seat from tactics").fetchall() == [(0,)]
        compared = compare(db, table="tactics", value="solved", per="trials")
        assert sorted((row.value, row.rows, row.matches) for row in compared if row.opponent) == [
            (solved / 6, 2, 1) for solved in (0, 1, 3, 3, 4, 6)
        ]
        scored = scores(db, "tactics", table="tactics", value="solved", per="trials")
        assert {line.seating for line in scored} == {"checkpoints"}
        assert sorted(point.value for line in scored for point in line.points) == [
            solved / 6 for solved in (1, 3, 3, 6)
        ]

    out = tmp_path / "reports"
    assert main(["report", *args, "--out", str(out)]) == 0
    html = (out / f"{file.stem}.html").read_text()
    payload = html.split('id="data">', 1)[1].split("</script>", 1)[0]
    page = Page.model_validate_json(payload, extra="ignore")
    assert tuple(p.kind for p in page.report.evals) == ("curve", "curve", "scorecard")
    assert 'id="scorecard-items"' in html
    (scorecard,) = page.scorecards
    assert (scorecard.panel, scorecard.score) == (2, 1)
    (view,) = scorecard.views
    assert len(view.matches) == 6
    (baseline,) = (m for m in scorecard.matches if page.players[m.subject].name == "heuristic")
    assert {
        (scorecard.items[item].name, scorecard.items[item].category)
        for item in scorecard.expected[baseline.environment]
    } == {("fork", "attack"), ("pin", "attack"), ("guard", "defense"), ("bishop", "endgame")}
    assert {
        scorecard.items[item].name: value
        for item, value in zip(baseline.items, baseline.values, strict=True)
    } == {"fork": 3, "pin": None, "guard": 1}

    for variable, value, message in (
        ("VERSION", "v2", "tournament_conflict: tournament 'tactics' differs in environment"),
        ("TRIALS", "5", "seating_conflict: seating 'checkpoints' differs in config"),
        ("KIND", "round_robin", "tournament_conflict: tournament 'tactics' differs in kind"),
    ):
        with monkeypatch.context() as patch:
            patch.setenv(f"ETUDE_TEST_SCENARIO_{variable}", value)
            assert main(["check", *args]) == 1
            assert message in capsys.readouterr().out
            assert main(["eval", *args]) == 1
            assert message in capsys.readouterr().err
    monkeypatch.setenv("ETUDE_TEST_SCENARIO_VERSION", "v2")
    monkeypatch.setenv("ETUDE_TEST_SCENARIO_NAME", "tactics-v2")
    assert main(["eval", *args]) == 0
    assert "eval tactics-v2: 6 new, 0 running, 0 failed, 6 played" in capsys.readouterr().out
    with statsdb(file.stem, source) as db:
        assert (
            db.sql("select count(*) from tactics group by match order by match").fetchall()
            == [(6,)] * 6
        )
