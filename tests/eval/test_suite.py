"""A single-policy suite uses the same runs, scheduling and measurements as paired games."""

from pathlib import Path
from textwrap import dedent

import pytest
from pydantic import BaseModel, ValidationError

from etude.cli import main
from etude.errors import LauncherError
from etude.eval.match import environment
from etude.eval.query import compare, statsdb
from etude.eval.records import CheckpointSlot, Code, Earlier, Match, Suite, assemble, compose
from etude.eval.result import Tables
from etude.eval.tournament import evaluating, played, scores, stored_runs
from etude.jobs import EvalJob
from etude.storage import DirectoryStorage
from tests.eval.trees import Ensemble
from tests.run.storage import MeasuredStorage


class Rules(BaseModel):
    trials: int = 3


def play_suite(match: Match[Rules]) -> Tables:
    return {"tactics": [{"solved": 1, "trials": match.config.trials}]}


def test_short_suite_resolves_typed_config_and_matches_an_explicit_suite() -> None:
    entrant = Code(name="reference")
    short = EvalJob(play=play_suite, enter=(entrant,), base_seed=23).recorded("tactics")
    explicit = EvalJob(
        play=play_suite,
        enter=(entrant,),
        tournament=Suite[Rules](
            name="tactics", environment=environment(play_suite), config=Rules(), base_seed=23
        ),
    ).recorded()
    expected = Match(players=(entrant,), config={"trials": 3}, base_seed=23)
    for holds in ([short], [explicit], [short, explicit]):
        (scheduled,) = assemble(holds).schedule()
        assert scheduled.match.model_dump_json() == expected.model_dump_json()
        assert scheduled.match.key == expected.key
    with pytest.raises(LauncherError, match="games= needs vs="):
        EvalJob(play=play_suite, games=2)
    with pytest.raises(LauncherError, match="a benchmark takes checkpoints"):
        EvalJob(play=play_suite, enter=(entrant,), vs=entrant, games=1)
    for seat in (entrant, Earlier(clock="updates", by=1)):
        with pytest.raises(ValidationError, match="suite_seat_needs_a_checkpoint_slot"):
            Suite(name="invalid", environment=environment("tactics"), seat=seat)
    relative = compose(Ensemble(members=(CheckpointSlot(), Earlier(clock="updates", by=1))))
    with pytest.raises(ValidationError, match="suite_seat_cannot_be_relative"):
        Suite(name="invalid", environment=environment("tactics"), seat=relative)


def test_suite_adds_entrants_without_replaying_delivered_matches(tmp_path: Path) -> None:
    bucket = DirectoryStorage(tmp_path / "bucket")
    suite = Suite(name="tactics", environment=environment("tactics"))
    reference, late = Code(name="reference"), Code(name="late")
    with evaluating(
        suite, experiment="cup", enter=(reference,), storages=[bucket],
        directory=tmp_path / "first",
    ) as active:  # fmt: skip
        (match,) = active.matches
        assert match.players == (reference,)
        active.store(match, {"tactics": [{"solved": 1, "trials": 1}]})

    measured = MeasuredStorage(bucket)
    runs = stored_runs("cup", directory=tmp_path / "reader", storages=[measured])
    across = played(suite, experiment="cup", enter=(reference, late), runs=runs)
    assert (measured.listings, measured.requests) == (1, 3)
    assert across.delivered[0].match.players == (reference,)
    assert across.new[0].players == (late,)
    with evaluating(
        suite, experiment="cup", enter=(reference, late), storages=[bucket],
        directory=tmp_path / "second",
    ) as active:  # fmt: skip
        (match,) = active.matches
        assert match.players == (late,)
        active.store(match, {"tactics": [{"solved": 0, "trials": 1}]})
    with statsdb("cup", bucket) as db:
        assert db.sql("select seat, solved from tactics order by solved").fetchall() == [
            (0, 0),
            (0, 1),
        ]


def test_cli_plays_a_suite_beside_a_benchmark_and_versions_it_by_environment(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    file = tmp_path / "suite_with_paired.py"
    file.write_text(
        dedent("""\
        import os
        import etude
        from pydantic import BaseModel

        class Config(BaseModel):
            size: int

        def train(config: Config) -> None:
            with etude.track(config=config, clocks=["updates"]) as run:
                path = run.out / "policy.txt"
                path.write_text(str(config.size))
                run.checkpoint(path, updates=1)

        def training_jobs() -> list[etude.TrainingJob]:
            return [
                etude.TrainingJob(name=name, train=train, config=Config(size=size), repo=None,
                                  max_hours=0.1)
                for name, size in (("small", 1), ("large", 2))
            ]

        def play(match: etude.Match) -> etude.Tables:
            if len(match.players) == 2:
                return {"games": [{"seat": 0, "won": 1}, {"seat": 1, "won": 0}]}
            (player,) = match.players
            solved = int(player.checkpoint.path.read_text()) if isinstance(player, etude.CheckpointPlayer) else 0
            return {"tactics": [
                {"item": "fork", "category": "attack", "solved": solved, "trials": 2},
                {"item": "pin", "category": "attack", "solved": None, "trials": 1},
            ]}

        def eval_jobs(state: etude.ExperimentState) -> list[etude.EvalJob]:
            version = os.environ.get("ETUDE_TEST_SUITE_VERSION", "v1")
            name = os.environ.get("ETUDE_TEST_SUITE_NAME", "tactics")
            reference = etude.Code(name="reference")
            suite = etude.Suite(name=name, environment=etude.environment("probes", config={"version": version}))
            common = dict(play=play, checkpoints=state.checkpoints, workers=1, max_hours=0.1, repo=None)
            return [
                etude.EvalJob(name="paired", vs=reference, games=2, **common),
                etude.EvalJob(tournament=suite, enter=(reference,), **common),
            ]
        """)
    )
    source = tmp_path / "runs"
    args = [str(file), "--source", str(source)]
    assert main(["train", *args]) == 0
    capsys.readouterr()
    assert main(["check", *args]) == 0
    checked = capsys.readouterr().out
    assert "paired  benchmark  2 checkpoints  4 matches" in checked
    assert "tactics  suite  2 checkpoints, 1 entrant  3 matches" in checked
    assert main(["smoke", *args, "--step", "eval"]) == 0
    smoked = capsys.readouterr().err
    assert "smoke eval paired: passed" in smoked
    assert "smoke eval tactics: passed" in smoked
    assert main(["eval", *args]) == 0
    evaluated = capsys.readouterr().out
    assert "eval paired: 4 new, 0 running, 0 failed, 4 played" in evaluated
    assert "eval tactics: 3 new, 0 running, 0 failed, 3 played" in evaluated
    assert main(["eval", *args]) == 0
    assert "nothing to play" in capsys.readouterr().out

    with statsdb(file.stem, source) as db:
        assert db.sql("select format from tournaments order by tournament").fetchall() == [
            ("benchmark",),
            ("suite",),
        ]
        assert db.sql("select count(*) from games").fetchone() == (8,)
        assert db.sql("select distinct seat from tactics").fetchall() == [(0,)]
        compared = compare(db, table="tactics", value="solved", per="trials")
        assert sorted((row.value, row.rows, row.matches) for row in compared) == [
            (0.0, 1, 1),
            (0.5, 1, 1),
            (1.0, 1, 1),
        ]
        scored = scores(db, "tactics", table="tactics", value="solved", per="trials")
        assert all(line.seating is None for line in scored)
        assert sorted(point.value for line in scored for point in line.points) == [0.5, 1.0]

    monkeypatch.setenv("ETUDE_TEST_SUITE_VERSION", "v2")
    assert main(["eval", *args]) == 1
    assert "tournament_conflict" in capsys.readouterr().err
    monkeypatch.setenv("ETUDE_TEST_SUITE_NAME", "tactics-v2")
    assert main(["eval", *args]) == 0
    assert "eval tactics-v2: 3 new, 0 running, 0 failed, 3 played" in capsys.readouterr().out
    with statsdb(file.stem, source) as db:
        assert db.sql("select count(*) from tactics group by match order by match").fetchall() == [
            (4,),
            (4,),
            (4,),
        ]
