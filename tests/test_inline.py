"""Local experiment recipes, explicit games, and reuse of delivered matches."""

import os
import runpy
import signal
import subprocess
import sys
from collections.abc import Callable, Sequence
from contextlib import suppress
from pathlib import Path
from typing import cast

import pytest
from pydantic import BaseModel

import etude
from etude.cli import main
from etude.errors import EtudeError, LauncherError
from etude.eval.game import Play
from etude.eval.tournament import evaluating
from etude.page import Pages
from etude.records import ArtifactRef, RunRecord
from etude.storage import DirectoryStorage
from etude.train.tracking import TrainingRun
from tests.run.storage import MeasuredStorage


class TrainingConfig(BaseModel, frozen=True):
    value: int = 2


class Updates(BaseModel):
    count: int = 0


class Rules(BaseModel, frozen=True):
    fail_if_present: str = ""
    retryable: bool = False


class InterruptRules(BaseModel, frozen=True):
    marker: Path


def one(inputs: list[object]) -> list[object]:
    return [1] * len(inputs)


def zero(inputs: list[object]) -> list[object]:
    return [0] * len(inputs)


async def play(match: etude.Match[Rules], agents: Sequence[etude.Forward]) -> etude.Tables:
    if match.config.fail_if_present and Path(match.config.fail_if_present).is_file():
        if match.config.retryable:
            raise etude.RetryRequested("deliberate game error")
        raise ValueError("deliberate game error")
    left, right = [int(str(await agent.one(None))) for agent in agents]
    return {"scores": [{"seat": 0, "won": left > right}, {"seat": 1, "won": right > left}]}


async def play_group(match: etude.Match[Rules], agents: Sequence[etude.Forward]) -> etude.Tables:
    return {"scores": [{"group": "all", "won": 1, "rounds": 4}]}


async def play_with_interrupt(
    match: etude.Match[InterruptRules], agents: Sequence[etude.Forward]
) -> etude.Tables:
    _interrupt_once(match.config.marker)
    return {"scores": [{"seat": 0, "won": int(str(await agents[0].one(None)))}]}


def _interrupt_once(marker: Path) -> None:
    if not marker.exists():
        marker.touch()
        parent = os.getppid()
        assert os.getpgrp() == parent, "run this fixture in an isolated process group"
        os.killpg(parent, signal.SIGINT)


def unused_loader(checkpoint: etude.CheckpointRef) -> etude.ModelForward:
    raise AssertionError("a code-only match has no checkpoints to load")


def load_value(checkpoint: etude.CheckpointRef) -> etude.ModelForward:
    value = int(checkpoint.path.read_text())

    def forward(inputs: list[object]) -> list[object]:
        return [value] * len(inputs)

    return forward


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
    assert experiment.train(next_stage, TrainingConfig(value=5), start=first.final) == second
    with pytest.raises(EtudeError, match="give start= with the original checkpoint"):
        experiment.train(next_stage, TrainingConfig(value=5))

    assert experiment.train(train, TrainingConfig(), seed=3).final == first.final
    assert called == [2]
    assert set(run.address for run in experiment.state().runs) == {
        "train/train@3",
        "train/next_stage@0",
    }
    with pytest.raises(EtudeError, match="run_name_taken"):
        experiment.train(train, TrainingConfig(value=8), seed=3)


def train_selfplay(config: TrainingConfig) -> None:
    with etude.track(config=config) as run:
        model = run.out / "value.txt"
        model.write_text(str(config.value))
        saved = run.checkpoint(model)
        assert saved is not None and saved.path == model
        arena = etude.Experiment(run.experiment).arena(
            play=play, agents=etude.Agents(load=load_value), games=2, measure=MEASURE
        )
        assert arena.score(saved, vs=ONE) == etude.MatchScore(
            value=1, interval=(1, 1), matches=2, played=2, reused=0
        )
        run.tag(saved, "best")


def test_checkpoints_are_promoted_in_training_and_reused_between_stages(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = tmp_path / "runs"
    experiment = etude.Experiment("promotion", directory=root)
    measured = MeasuredStorage(DirectoryStorage(root))
    monkeypatch.setattr(experiment, "_storage", measured)
    monkeypatch.setattr("etude.eval.resources.available_cpus", lambda: 2)
    arena = experiment.arena(
        play=play, agents=etude.Agents(load=load_value), games=2, measure=MEASURE
    )
    reused = etude.MatchScore(value=1, interval=(1, 1), matches=2, played=0, reused=2)

    first = experiment.train(train_selfplay, TrainingConfig(), job="stage1")
    assert first.final is not None and first.final.tags == ("best",)
    assert measured.listed == [""]
    assert arena.score(first.final, vs=ONE) == reused
    assert measured.listed == [""]

    second = experiment.train(train_selfplay, TrainingConfig(value=3), job="stage2")
    assert second.final is not None and second.final.tags == ("best",)
    assert measured.listed == ["", ""]
    assert arena.score(second.final, vs=ONE) == reused

    assert experiment.train(train_selfplay, TrainingConfig(value=3), job="stage2") == second
    assert arena.score(first.final, vs=ONE) == reused
    assert arena.score(second.final, vs=ONE) == reused
    assert measured.listed == ["", ""]

    page = Pages(root).build(None, experiment="promotion")
    assert {(c.run, c.tournament, c.played) for c in page.coverage} == {
        ("stage1@0", "", 2),
        ("stage2@0", "", 2),
    }


def test_a_short_eval_graduates_to_explicit_seating_and_reuses_matches(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    root = tmp_path / "runs"
    monkeypatch.setenv("ETUDE_TRACK_DIR", str(root))
    experiment = etude.Experiment("graduation", directory=root)

    def train(config: TrainingConfig) -> None:
        with etude.track(config=config) as run:
            model = run.out / "value.txt"
            model.write_text(str(config.value))
            run.checkpoint(model)

    experiment.train(train, TrainingConfig())
    file = tmp_path / "graduation.py"
    declarations = """\
from collections.abc import Sequence

import etude
from tests.test_inline import ONE, Rules, load_value

async def play(match: etude.Match[Rules], agents: Sequence[etude.Forward]) -> etude.Tables:
    value = int(str(await agents[0].one(None)))
    return {"scores": [{"seat": 0, "won": value == 2}]}

def eval_jobs(state: etude.ExperimentState) -> etude.EvalJob:
    agents = etude.Agents(load=load_value)
"""
    file.write_text(
        declarations
        + """\
    return etude.EvalJob(play=play, agents=agents, checkpoints=state.checkpoints,
                         vs=ONE, games=2, repo=None)
"""
    )
    assert main(["eval", str(file)]) == 0
    assert "2 played" in capsys.readouterr().out
    script_play = cast(Play, runpy.run_path(str(file), run_name="__main__")["play"])
    candidate = experiment.state().checkpoints[0]
    arena = experiment.arena(
        play=script_play, agents=etude.Agents(load=load_value), games=2, measure=MEASURE
    )
    assert arena.score(candidate, vs=ONE) == etude.MatchScore(
        value=1, interval=(1, 1), matches=2, played=0, reused=2
    )
    explicit = """\
    seating = etude.Seating(name="one", players=(etude.CheckpointSlot(), ONE), games={games}{config})
    benchmark = etude.Benchmark(name="graduation", environment=etude.environment(play),
                                seatings=(seating,))
    return etude.EvalJob(play=play, agents=agents, checkpoints=state.checkpoints,
                         tournament=benchmark, repo=None)
"""
    file.write_text(declarations + explicit.format(games=2, config=""))
    assert main(["eval", str(file)]) == 1
    assert "seating_conflict: seating 'one' differs in config" in capsys.readouterr().err

    file.write_text(declarations + explicit.format(games=2, config=", config=Rules()"))
    assert main(["eval", str(file)]) == 0
    assert "eval graduation: nothing to play" in capsys.readouterr().out

    file.write_text(declarations + explicit.format(games=3, config=", config=Rules()"))
    assert main(["eval", str(file)]) == 0
    assert "1 new, 0 running, 0 failed, 1 played" in capsys.readouterr().out


def test_curriculum_resumes_after_ctrl_c_and_starts_its_second_stage(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    examples = Path(__file__).resolve().parents[1] / "examples"
    monkeypatch.syspath_prepend(str(examples))
    monkeypatch.setenv("ETUDE_TRACK_DIR", str(tmp_path))
    monkeypatch.setattr("etude.eval.resources.available_cpus", lambda: 2)
    original_save = TrainingRun.save
    stage1_steps: list[float] = []

    def save(
        run: TrainingRun,
        export: Callable[[Path], None] | None = None,
        *,
        name: str | None = None,
    ) -> None:
        original_save(run, export, name=name)
        if run.name == "stage1@0":
            step = run.at("updates")
            stage1_steps.append(step)
            if step == 2:
                signal.raise_signal(signal.SIGINT)

    monkeypatch.setattr(TrainingRun, "save", save)
    script = str(examples / "curriculum.py")
    with pytest.raises(etude.Stopped, match="coin/stage1@0 stopped after saving; run the script"):
        runpy.run_path(script, run_name="__main__")
    (first,) = etude.Experiment("coin", directory=tmp_path).state().runs
    assert first.address == "coin/stage1@0" and first.state == "stopped"

    runpy.run_path(script, run_name="__main__")
    assert "played=64 reused=0" in capsys.readouterr().out
    stage1, stage2 = etude.Experiment("coin", directory=tmp_path).state().runs
    assert stage1.state == stage2.state == "finished"
    assert stage1.final is not None and stage2.final is not None
    assert stage1.final.at["updates"] == 20 and stage2.final.at["updates"] == 40
    assert stage1_steps == list(range(1, 21))


def test_experiment_resume_can_start_a_new_run_and_recover_a_failed_run(tmp_path: Path) -> None:
    experiment = etude.Experiment("failed", directory=tmp_path)
    failed = False

    def train(config: TrainingConfig) -> None:
        nonlocal failed
        with etude.track(config=config):
            if not failed:
                failed = True
                raise ValueError("recipe error")

    with pytest.raises(ValueError, match="recipe error"):
        experiment.train(train, TrainingConfig())
    assert experiment.state().run("train@0").state == "failed"
    with pytest.raises(
        EtudeError, match=r"failed/train@0 is recorded as failed\. .*resume=True to retry"
    ):
        experiment.train(train, TrainingConfig())
    assert experiment.train(train, TrainingConfig(), resume=True).state == "finished"
    assert experiment.train(train, TrainingConfig(), seed=1, resume=True).state == "finished"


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
    with pytest.raises(
        EtudeError, match=r"target/train@0 is recorded as finished\. .*resume=True to extend"
    ):
        experiment.train(train, TrainingConfig(), until=later)
    resumed = experiment.train(train, TrainingConfig(), resume=True, until=later)
    assert reached == [1, 2, 3]
    assert resumed.state == "finished"
    assert resumed.address == first.address


def test_experiment_refuses_a_run_without_a_stored_outcome(tmp_path: Path) -> None:
    experiment = etude.Experiment("unsealed", directory=tmp_path)

    def train(config: TrainingConfig) -> None:
        with etude.track(config=config):
            pass

    experiment.train(train, TrainingConfig())
    (tmp_path / "unsealed/train@0/outcome.json").unlink()
    with pytest.raises(
        EtudeError, match=r"unsealed/train@0 is recorded as running\. .*previous process has exited"
    ):
        experiment.train(train, TrainingConfig())
    assert experiment.train(train, TrainingConfig(), resume=True).state == "finished"


@pytest.mark.parametrize("mode", ["standalone", "during-training", "startup", "last-match"])
def test_ctrl_c_during_arena_score_recovers_on_an_unedited_rerun(tmp_path: Path, mode: str) -> None:
    script = tmp_path / "recipe.py"
    script.write_text(
        """
import sys
from multiprocessing import active_children
from pathlib import Path

import etude
from etude.eval import resources
from tests.test_inline import (
    InterruptRules, MEASURE, ONE, ZERO, TrainingConfig, _interrupt_once, play_with_interrupt
)


if __name__ == "__mp_main__" and sys.argv[2] == "startup":
    _interrupt_once(Path(sys.argv[1]) / "interrupt-sent")


def main() -> None:
    resources.available_cpus = lambda: 1
    root = Path(sys.argv[1])
    experiment = etude.Experiment("interrupted", directory=root)
    arena = experiment.arena(
        play=play_with_interrupt,
        config=InterruptRules(marker=root / "interrupt-sent"),
        games=1 if sys.argv[2] == "last-match" else 2,
        measure=MEASURE,
    )

    def score() -> None:
        result = arena.score(ONE, vs=ZERO)
        print(f"value={result.value} played={result.played} reused={result.reused}")

    def train(config: TrainingConfig) -> None:
        with etude.track(config=config):
            score()

    try:
        if sys.argv[2] == "during-training":
            experiment.train(train, TrainingConfig())
        else:
            score()
    except etude.Stopped:
        print("stopped")
    assert not active_children()


if __name__ == "__main__":
    main()
"""
    )
    root = tmp_path / "runs"
    experiment = etude.Experiment("interrupted", directory=root)

    interrupted = _run_isolated(script, str(root), mode)
    assert interrupted.returncode == 0 and "stopped" in interrupted.stdout, interrupted.stderr
    partial = experiment.state()
    (stopped,) = partial.eval_runs
    assert stopped.state == "stopped"
    if mode == "during-training":
        assert partial.run("train@0").state == "stopped"

    expected = {"startup": (2, 0), "last-match": (0, 1)}
    played, reused = expected.get(mode, (1, 1))
    resumed = _run_isolated(script, str(root), mode)
    assert resumed.returncode == 0, resumed.stderr
    assert f"value=1.0 played={played} reused={reused}" in resumed.stdout
    recovered = experiment.state()
    if mode == "during-training":
        assert recovered.run("train@0").state == "finished"
    assert sorted(run.state for run in recovered.eval_runs) == (
        ["finished", "stopped"] if played else ["stopped"]
    )


def _run_isolated(script: Path, *args: str) -> subprocess.CompletedProcess[str]:
    command = [sys.executable, str(script), *args]
    with subprocess.Popen(
        command,
        env=os.environ | {"PYTHONPATH": str(Path(__file__).resolve().parents[1])},
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        start_new_session=True,
    ) as process:
        try:
            stdout, stderr = process.communicate(timeout=20)
        except BaseException:
            with suppress(ProcessLookupError):
                os.killpg(process.pid, signal.SIGKILL)
            process.communicate()
            raise
    return subprocess.CompletedProcess(command, process.returncode, stdout, stderr)


@pytest.mark.parametrize("games", [1, 2])
def test_ctrl_c_during_cli_eval_seals_a_stop_and_reuses_matches(tmp_path: Path, games: int) -> None:
    root = tmp_path / "runs"
    recipe = tmp_path / "interrupt.py"
    recipe.write_text(f"""\
from multiprocessing import active_children
from pathlib import Path
import sys
import etude
from etude.cli import main
from etude.eval import resources
from tests.test_inline import InterruptRules, ONE, ZERO, play_with_interrupt

def eval_jobs(state):
    seating = etude.Seating(name="fixed", players=(ONE, ZERO), games={games},
                           config=InterruptRules(marker=Path({str(tmp_path / "interrupted")!r})))
    benchmark = etude.Benchmark(name="interrupt",
                                environment=etude.environment(play_with_interrupt),
                                seatings=(seating,))
    return etude.EvalJob(play=play_with_interrupt, tournament=benchmark, repo=None)

if __name__ == "__main__":
    resources.available_cpus = lambda: 1
    status = main(["eval", __file__, "--source", sys.argv[1]])
    assert not active_children()
    raise SystemExit(status)
""")
    root.mkdir()
    interrupted = _run_isolated(recipe, str(root))
    assert interrupted.returncode == 75, (interrupted.stdout, interrupted.stderr)
    experiment = etude.Experiment("interrupt", directory=root)
    (stopped,) = experiment.state().eval_runs
    assert stopped.state == "stopped"

    resumed = _run_isolated(recipe, str(root))
    assert resumed.returncode == 0, resumed.stderr
    assert ("1 played" if games == 2 else "nothing to play") in resumed.stdout
    experiment.state()
    with experiment.db() as db:
        assert db.sql("select count(*) from matches where state = 'done'").fetchone() == (games,)


@pytest.mark.parametrize("value", ["fair", b"fair"])
def test_arena_reports_a_string_opponent_as_one_bad_value(tmp_path: Path, value: object) -> None:
    arena = etude.Experiment("opponent", directory=tmp_path).arena(
        play=play, games=1, measure=MEASURE
    )
    with pytest.raises(LauncherError, match="'fair' is not a player"):
        arena.score(ONE, vs=cast(etude.Code, value))
    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize(
    "value",
    [
        etude.Until(clock="updates", value=1),
        ArtifactRef(uri="weights"),
    ],
)
def test_arena_refuses_etude_records_that_are_not_players(tmp_path: Path, value: object) -> None:
    arena = etude.Experiment("opponent", directory=tmp_path).arena(
        play=play, games=1, measure=MEASURE
    )
    with pytest.raises(LauncherError, match="cannot take a seat") as refused:
        arena.score(ONE, vs=cast(etude.Code, value))
    assert "run.checkpoints()" in (refused.value.fix or "")
    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize("versions", [[("a", 1), ("b", 1)], [("a", None), ("a", 1), ("a", 2)]])
def test_arena_checks_checkpoint_contents_before_reusing_a_match_key(
    tmp_path: Path, versions: list[tuple[str, int | None]]
) -> None:
    experiment = etude.Experiment("conflict", directory=tmp_path)
    opponents = [
        etude.CheckpointRef(
            address="weights",
            artifact=ArtifactRef(uri="weights", sha256=digit * 64, size_bytes=size),
        )
        for digit, size in versions
    ]
    with pytest.raises(EtudeError, match="checkpoint_key_conflict"):
        experiment.arena(play=play, games=1, measure=MEASURE).score(ONE, vs=opponents)
    assert not experiment.state().eval_runs


def test_arena_refuses_a_missing_code_forward_before_opening_a_run(tmp_path: Path) -> None:
    experiment = etude.Experiment("guarded", directory=tmp_path / "runs")
    arena = experiment.arena(
        play=play, agents=etude.Agents(load=unused_loader), games=1, measure=MEASURE
    )
    with pytest.raises(LauncherError, match="code player 'zero' needs fn= or Agents"):
        arena.score(ONE, vs=etude.Code(name="zero"))
    assert not experiment.directory.exists()
    assert arena.score(ONE, vs=ZERO).played == 1


def test_arena_names_available_score_tables_and_reuses_the_results(tmp_path: Path) -> None:
    experiment = etude.Experiment("typo", directory=tmp_path)
    arena = experiment.arena(play=play, games=1)
    with pytest.raises(
        EtudeError,
        match=r"match_score_table_not_found: missing 'scroes'\. Available tables are scores",
    ) as refused:
        arena.score(ONE, vs=ZERO, measure=etude.Score(table="scroes", value="won"))
    assert refused.value.status == 422
    assert arena.score(ONE, vs=ZERO, measure=MEASURE) == etude.MatchScore(
        value=1, interval=None, matches=1, played=0, reused=1
    )


@pytest.mark.parametrize(
    ("value", "per", "missing"),
    [("wno", None, "'wno'"), ("won", "rouds", "'rouds'"), ("wno", "rouds", "'wno', 'rouds'")],
)
def test_arena_names_available_score_columns_and_reuses_the_results(
    tmp_path: Path, value: str, per: str | None, missing: str
) -> None:
    arena = etude.Experiment("typo", directory=tmp_path).arena(play=play_group, games=1)
    with pytest.raises(
        EtudeError,
        match=rf"match_score_column_not_found: missing {missing} in 'scores'\. "
        "Available columns are group, rounds, seat, won",
    ) as refused:
        arena.score(ONE, vs=ZERO, measure=etude.Score(table="scores", value=value, per=per))
    assert refused.value.status == 422
    measure = etude.Score(table="scores", value="WON", per="rounds")
    assert arena.score(ONE, vs=ZERO, measure=measure) == etude.MatchScore(
        value=0.25, interval=None, matches=1, played=0, reused=1
    )


def test_arena_reuses_tournament_matches_and_only_scores_the_requested_seat(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    env = etude.environment(play)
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
    assert measured.listed == [""]

    # A score inside a training attempt must write an independent eval run.
    outputs = tmp_path / "results"
    outputs.mkdir()

    def train(config: TrainingConfig) -> None:
        with monkeypatch.context() as env:
            env.setenv("ETUDE_OUTPUT_DIR", str(outputs))
            env.setenv("ETUDE_ATTEMPT", "training-attempt")
            env.setenv("ETUDE_JOB", "training-job")
            env.setenv("ETUDE_START", "training-checkpoint")
            with etude.track(config=config) as run:
                declaration = run.files.root / "run.json"
                progress = outputs / "etude-result.json"
                stored = declaration.read_bytes(), progress.read_bytes()
                assert arena.score(ONE, vs=(ZERO, ONE)) == etude.MatchScore(
                    value=0.5, interval=(0, 1), matches=2, played=1, reused=1
                )
                assert (declaration.read_bytes(), progress.read_bytes()) == stored

    training = experiment.train(train, TrainingConfig(), seed=4)
    assert training.state == "finished"
    (eval_file,) = (tmp_path / "pairs").glob("arena-*/run.json")
    record = RunRecord.model_validate_json(eval_file.read_bytes())
    assert record.job is record.job_name is record.start is None
    assert record.seed is None
    game_reports = set((tmp_path / "pairs" / "artifacts" / "agents").glob("game-*.json"))
    assert len(game_reports) == 1
    assert arena.score(ONE, vs=ONE) == etude.MatchScore(
        value=0, interval=None, matches=1, played=0, reused=1
    )
    assert set((tmp_path / "pairs" / "artifacts" / "agents").glob("game-*.json")) == game_reports
    assert measured.listed == ["", ""]
    with experiment.db() as db:
        assert db.sql("select count(*) from schedule").fetchone() == (1,)
        assert db.sql("select count(*) from matches where newest = 1").fetchone() == (2,)
        assert db.sql("select count(*) from runs where tournament is null").fetchone() == (1,)


@pytest.mark.parametrize("retryable", [False, True])
def test_arena_retains_and_retries_a_game_failure(tmp_path: Path, retryable: bool) -> None:
    gate = tmp_path / "fail"
    gate.touch()
    config = Rules(fail_if_present=str(gate), retryable=retryable)

    experiment = etude.Experiment("broken", directory=tmp_path / "runs")
    arena = experiment.arena(play=play, config=config, measure=MEASURE, games=1)
    with pytest.raises(
        etude.RetryRequested if retryable else EtudeError, match="deliberate game error"
    ):
        arena.score(ONE, vs=ZERO)
    gate.unlink()

    reopened = etude.Experiment("broken", directory=experiment.directory)
    arena = reopened.arena(play=play, config=config, measure=MEASURE, games=1)
    if not retryable:
        with pytest.raises(EtudeError, match="1 failed: .*deliberate game error"):
            arena.score(ONE, vs=ZERO)
    assert arena.score(ONE, vs=ZERO, retry_failed=not retryable).played == 1
    assert arena.score(ONE, vs=ZERO).reused == 1


def test_arena_accepts_a_per_call_measure_for_group_rows(tmp_path: Path) -> None:
    experiment = etude.Experiment("groups", directory=tmp_path)
    arena = experiment.arena(play=play_group, games=2)
    with pytest.raises(ValueError, match="give measure="):
        arena.score(ONE, vs=ZERO)
    assert not list(tmp_path.iterdir())
    measure = etude.Score(table="scores", value="won", per="rounds")
    assert arena.score(ONE, vs=ZERO, measure=measure) == etude.MatchScore(
        value=0.25, interval=(0.25, 0.25), matches=2, played=2, reused=0
    )
    assert arena.score(ONE, vs=ZERO, measure=MEASURE).value == 1


def test_arena_refuses_a_notebook_cell_before_playing(tmp_path: Path) -> None:
    namespace: dict[str, object] = {"__name__": "__main__"}
    exec(compile("async def play(match, agents): pass", "<ipython-input-1>", "exec"), namespace)
    experiment = etude.Experiment("notebook", directory=tmp_path)
    with pytest.raises(LauncherError, match="defined at the top of an importable module") as raised:
        experiment.arena(play=cast(Play, namespace["play"]), measure=MEASURE, games=1)
    assert raised.value.fix is not None and "beside your notebook" in raised.value.fix
    assert list(tmp_path.iterdir()) == []
