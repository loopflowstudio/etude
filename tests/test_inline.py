"""Local experiment recipes, explicit games, and reuse of delivered matches."""

from collections.abc import Sequence
from pathlib import Path
from typing import cast

import pytest
from pydantic import BaseModel

import etude
from etude.errors import EtudeError, LauncherError
from etude.eval.game import Play
from etude.eval.tournament import evaluating
from etude.storage import DirectoryStorage
from tests.run.storage import MeasuredStorage


class TrainingConfig(BaseModel, frozen=True):
    value: int = 2


class Updates(BaseModel):
    count: int = 0


class Rules(BaseModel, frozen=True):
    fail_if_present: str = ""


def one(inputs: list[object]) -> list[object]:
    return [1] * len(inputs)


def zero(inputs: list[object]) -> list[object]:
    return [0] * len(inputs)


async def play(match: etude.Match[Rules], agents: Sequence[etude.Forward]) -> etude.Tables:
    if match.config.fail_if_present and Path(match.config.fail_if_present).is_file():
        raise ValueError("deliberate game error")
    left, right = [int(str(await agent.one(None))) for agent in agents]
    return {"scores": [{"seat": 0, "won": left > right}, {"seat": 1, "won": right > left}]}


MEASURE = etude.Score(table="scores", value="won")
ONE = etude.Code(name="one", fn=one)
ZERO = etude.Code(name="zero", fn=zero)


def test_experiment_trains_in_process_and_reuses_finished_runs(tmp_path: Path) -> None:
    experiment = etude.Experiment("train", directory=tmp_path)
    called: list[int] = []

    def train(config: TrainingConfig) -> None:
        called.append(config.value)
        with etude.track(config=config) as run:
            target = run.out / "value.txt"
            target.write_text(str(config.value))
            run.checkpoint(target)

    def next_stage(config: TrainingConfig) -> None:
        with etude.track(config=config) as run:
            given = int(run.input("start").read_text())
            target = run.out / "value.txt"
            target.write_text(str(given + config.value))
            run.checkpoint(target)

    first = experiment.train(train, TrainingConfig(), seed=3)
    assert first.address == "train/train@3"
    assert first.final is not None
    second = experiment.train(next_stage, TrainingConfig(value=5), start=first.final)
    assert second.final is not None
    assert second.final.ref.path.read_text() == "7"
    assert second.stored is not None
    assert second.stored.file is not None and second.stored.file.start == first.final.key

    assert experiment.train(train, TrainingConfig(), seed=3).final == first.final
    assert called == [2]
    assert set(run.address for run in experiment.state().runs) == {
        "train/train@3",
        "train/next_stage@0",
    }
    with pytest.raises(EtudeError, match="run_name_taken"):
        experiment.train(train, TrainingConfig(value=8), seed=3)


def test_experiment_requires_explicit_resume_after_stopping(tmp_path: Path) -> None:
    experiment = etude.Experiment("stops", directory=tmp_path)
    stopped = False

    def train(config: TrainingConfig) -> None:
        nonlocal stopped
        with etude.track(config=config):
            if not stopped:
                stopped = True
                raise etude.Stopped()

    with pytest.raises(etude.Stopped):
        experiment.train(train, TrainingConfig())
    assert experiment.state().run("train@0").state == "stopped"
    with pytest.raises(EtudeError, match="resume=True"):
        experiment.train(train, TrainingConfig())
    assert experiment.train(train, TrainingConfig(), resume=True).state == "finished"


def test_experiment_resumes_a_finished_run_to_a_later_absolute_target(tmp_path: Path) -> None:
    experiment = etude.Experiment("target", directory=tmp_path)
    reached: list[int] = []

    def train(config: TrainingConfig) -> None:
        with etude.track(config=config) as run:
            counts = run.resume(extra=Updates())
            for update in run.steps("updates", to=config.value, save_every=1):
                reached.append(update)
                counts.count += 1
                run.save()
            assert counts.count == reached[-1]

    first = experiment.train(train, TrainingConfig())
    later = etude.Until(clock="updates", value=3)
    with pytest.raises(EtudeError, match="resume=True"):
        experiment.train(train, TrainingConfig(), until=later)
    resumed = experiment.train(train, TrainingConfig(), resume=True, until=later)
    assert reached == [1, 2, 3]
    assert resumed.state == "finished"
    assert resumed.address == first.address


def test_arena_reuses_tournament_matches_and_only_scores_the_requested_seat(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    env = etude.environment(__name__)
    benchmark = etude.Benchmark(
        name="already_played",
        environment=env,
        seatings=(etude.Seating(name="fixed", players=(ONE, ZERO), config=Rules(), games=1),),
    )
    with evaluating(benchmark, experiment="pairs", directory=tmp_path) as run:
        assert run.play(play).played == 1

    measured = MeasuredStorage(DirectoryStorage(tmp_path))
    experiment = etude.Experiment("pairs", directory=tmp_path)
    monkeypatch.setattr(experiment, "_storage", measured)
    arena = experiment.arena(play=play, measure=MEASURE, games=1)
    assert arena.score(ONE, vs=ZERO) == etude.MatchScore(
        value=1, interval=None, matches=1, played=0, reused=1
    )

    # A score inside a training attempt must write an independent eval run.
    def train(config: TrainingConfig) -> None:
        with etude.track(config=config):
            assert arena.score(ONE, vs=(ZERO, ONE)) == etude.MatchScore(
                value=0.5, interval=(0, 1), matches=2, played=1, reused=1
            )

    training = experiment.train(train, TrainingConfig(), seed=4)
    assert training.state == "finished"
    game_reports = set((tmp_path / "pairs" / "artifacts" / "agents").glob("game-*.json"))
    assert len(game_reports) == 1
    assert arena.score(ONE, vs=ONE) == etude.MatchScore(
        value=0, interval=None, matches=1, played=0, reused=1
    )
    assert set((tmp_path / "pairs" / "artifacts" / "agents").glob("game-*.json")) == game_reports
    assert measured.listed == [""]
    with experiment.db() as db:
        assert db.sql("select count(*) from schedule").fetchone() == (1,)
        assert db.sql("select count(*) from matches where newest = 1").fetchone() == (2,)
        assert db.sql("select count(*) from runs where tournament is null").fetchone() == (1,)


def test_arena_retains_and_retries_a_game_failure(tmp_path: Path) -> None:
    gate = tmp_path / "fail"
    gate.touch()
    config = Rules(fail_if_present=str(gate))

    experiment = etude.Experiment("broken", directory=tmp_path / "runs")
    arena = experiment.arena(play=play, config=config, measure=MEASURE, games=1)
    with pytest.raises(EtudeError, match="1 failed: .*deliberate game error"):
        arena.score(ONE, vs=ZERO)
    gate.unlink()

    reopened = etude.Experiment("broken", directory=experiment.directory)
    arena = reopened.arena(play=play, config=config, measure=MEASURE, games=1)
    with pytest.raises(EtudeError, match="1 failed: .*deliberate game error"):
        arena.score(ONE, vs=ZERO)
    assert arena.score(ONE, vs=ZERO, retry_failed=True).played == 1
    assert arena.score(ONE, vs=ZERO).reused == 1


def test_arena_refuses_a_notebook_cell_before_playing(tmp_path: Path) -> None:
    namespace: dict[str, object] = {"__name__": "__main__"}
    exec(compile("async def play(match, agents): pass", "<ipython-input-1>", "exec"), namespace)
    experiment = etude.Experiment("notebook", directory=tmp_path)
    with pytest.raises(LauncherError, match="defined at the top of an importable module") as raised:
        experiment.arena(play=cast(Play, namespace["play"]), measure=MEASURE, games=1)
    assert raised.value.fix is not None and "beside your notebook" in raised.value.fix
    assert list(tmp_path.iterdir()) == []
