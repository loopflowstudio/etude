"""Callable forwards preserve search behavior across shared checkpoint batches."""

import asyncio
import json
from collections.abc import Sequence
from pathlib import Path
from random import Random

import numpy as np
import pytest

from etude.errors import LauncherError
from etude.eval.agents import Forward
from etude.eval.batching import _Batches
from etude.eval.bus import ForwardOutcome
from etude.eval.forwards import Forwards
from etude.eval.records import Benchmark, CheckpointPlayer, Code, Match, Version, compose
from etude.eval.result import Tables
from etude.jobs import Agents, EvalJob, ExperimentState, _group_key, evaluation_group, hold_group
from tests.eval.arithmetic import checkpoint
from tests.eval.arithmetic import load as load_adder
from tests.eval.mirror import Mirror, Search, async_forward, build, load, play
from tests.eval.playing import identify_outcome, wait_for_games
from tests.test_eval_groups import group, job


@pytest.mark.parametrize("shared", [False, True])
def test_mirror_sends_all_branches_once_per_ply_and_builds_author_objects(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, shared: bool
) -> None:
    monkeypatch.setattr("etude.eval.resources.available_cpus", lambda: 3 if shared else 1)
    monkeypatch.setattr("etude.eval.resources.memory_bytes", lambda: 2 * 1024**3)
    monkeypatch.setattr(
        "etude.eval.resources._detect_accelerator",
        lambda: "cuda" if shared else "no accelerator detected",
    )
    if shared:
        wait_for_games(monkeypatch, processes=2)
    small = checkpoint("small")
    mirror = Mirror(over=small)
    greedy = mirror.model_copy(update={"choice": "greedy"})
    assert compose(mirror).key != compose(greedy).key
    assert compose(mirror).key != compose(mirror.model_copy(update={"temperature": 2.0})).key
    branches = mirror.worlds * mirror.actions
    games = 2 if shared else 1
    selected = job("mirror", Agents(load=load, build=build, max_batch=branches))
    selected = selected.model_copy(
        update={
            "play": play,
            "enter": (compose(mirror), compose(greedy)),
            "tournament": selected.recorded().tournament.model_copy(
                update={"config": {}, "configs": (), "games": games}
            ),
        }
    )
    assert hold_group(group(selected), directory=tmp_path)[0].played == games
    artifacts = tmp_path / "grouped/artifacts/agents"
    reports = [json.loads(path.read_text()) for path in artifacts.glob("game-*.json")]
    assert len(reports) == games
    assert all((report["bus"]["wire_bytes"] > 0) == shared for report in reports)
    if shared:
        batches = json.loads((artifacts / "batches.json").read_text())
    else:
        [report] = reports
        batches = json.loads((artifacts / f"batches-{report['pid']}.json").read_text())
        assert not (artifacts / "batches.json").exists()
    assert sum(batch["forward_calls"] for batch in batches) == games * 2 * 2 * mirror.depth
    assert {batch["rows"] for batch in batches} == {branches}
    assert sum(batch["loads"] for batch in batches) == 1


def test_mirror_trajectories_do_not_depend_on_other_inputs_in_the_batch() -> None:
    small = checkpoint("small")
    batches: _Batches[tuple[int, ForwardOutcome]] = _Batches(
        load, 32, 1024, encode=identify_outcome
    )
    answers: list[tuple[int, ForwardOutcome]] = []
    next_id = 0

    async def shared(inputs: list[object], *, rows: int | None = None) -> list[object]:
        nonlocal next_id
        next_id += 1
        batches.add(answers.append, next_id, small.checkpoint, [100], 1)
        next_id += 1
        batches.add(
            answers.append,
            next_id,
            small.checkpoint,
            inputs,
            len(inputs) if rows is None else rows,
        )
        batches.flush()
        first = answers.pop(0)
        assert first == (next_id - 1, ForwardOutcome(small.checkpoint.key, [101]))
        _, answer = answers.pop(0)
        assert isinstance(answer.result, list)
        return answer.result

    async def compare() -> None:
        for choice in ("greedy", "sample"):
            player = Mirror(over=small, choice=choice)
            local, remote = Search(player, async_forward), Search(player, shared)
            expected_random, actual_random = Random(73117), Random(73117)
            assert [await local.choose(expected_random) for _ in range(4)] == [
                await remote.choose(actual_random) for _ in range(4)
            ]

    asyncio.run(compare())


def test_code_players_build_author_objects_without_an_agent_process(
    tmp_path: Path, capfd: pytest.CaptureFixture[str]
) -> None:
    selected = job("code", None).model_copy(
        update={
            "play": play,
            "agents": Agents(build=build),
            "enter": (Code(name="one"), Code(name="two")),
        }
    )
    assert hold_group(group(selected), directory=tmp_path)[0].played == 1
    assert "agents: shared inference" not in capfd.readouterr().err
    assert not (tmp_path / "grouped/artifacts/agents/batches.json").exists()


def echo(inputs: list[object]) -> list[object]:
    return inputs


async def async_echo(inputs: list[object]) -> list[object]:
    return inputs


async def play_inline_code(match: Match, agents: Sequence[Forward]) -> Tables:
    first, second = agents
    pending = first.one(7)
    shaped = np.arange(4).reshape(2, 2)
    batched = second.batch(shaped)
    assert await pending == 7
    assert await batched is shaped
    assert await first.batch({"opaque": True}, rows=2) == {"opaque": True}
    with pytest.raises(ValueError, match="rows="):
        second.batch([1, 2])
    return {"scores": [{"seat": 0, "score": 7}]}


def test_inline_code_is_portable_and_plays_without_an_inference_bus(tmp_path: Path) -> None:
    inline = Code(name="one", fn=echo, config=None)
    with pytest.raises(LauncherError, match=r"Code\(fn=\) cannot take config"):
        Code(name="one", fn=echo, config={})
    stored = Code.model_validate_json(inline.model_dump_json())
    assert stored.fn is None
    assert inline == stored == Code(name="one") and inline.key == stored.key
    assert inline.version == Version()
    version = Version(commit="authored-commit")
    assert Code(name="one", fn=echo, version=version).version == version
    selected = job("inline", None).model_copy(
        update={
            "play": play_inline_code,
            "enter": (inline, Code(name="two", fn=async_echo)),
        }
    )
    assert hold_group(group(selected), directory=tmp_path)[0].played == 1
    assert not tuple((tmp_path / "grouped/artifacts/agents").glob("batches-*.json"))


def test_short_jobs_seat_checkpoints_and_keep_baselines_out_of_machine_grouping() -> None:
    ref = checkpoint("rival").checkpoint
    state = ExperimentState(experiment="coin")
    first, second = (
        EvalJob(
            play=play_inline_code,
            agents=Agents(load=load_adder),
            vs=(ref, Code(name=method.__name__, fn=method)),
            games=2,
        ).lower(state)
        for method in (echo, async_echo)
    )
    (a,) = evaluation_group(first).evaluations
    (b,) = evaluation_group(second).evaluations
    assert _group_key(first, a) == _group_key(second, b)
    assert tuple(a.code) == ("code:echo",)
    assert tuple(b.code) == ("code:async_echo",)
    tournament = a.definition
    assert isinstance(tournament, Benchmark)
    assert tournament.name == "coin"
    rival, baseline = tournament.seatings
    assert rival.players[1] == CheckpointPlayer(name="rival", checkpoint=ref)
    assert rival.games == baseline.games == 2


def test_warm_cpu_game_reuses_a_loaded_checkpoint_across_tournaments(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(
        "etude.eval.resources._detect_accelerator", lambda: "no accelerator detected"
    )
    monkeypatch.setattr("etude.eval.resources.available_cpus", lambda: 1)
    monkeypatch.setattr("etude.eval.resources.memory_bytes", lambda: 2 * 1024**3)
    small = checkpoint("small")
    players = (compose(Mirror(over=small)), compose(Mirror(over=small, choice="greedy")))
    declarations = [
        job(name, Agents(load=load, build=build)).model_copy(
            update={"play": play, "enter": players}
        )
        for name in ("first", "second")
    ]
    assert [result.played for result in hold_group(group(*declarations), directory=tmp_path)] == [
        1,
        1,
    ]
    artifacts = tmp_path / "grouped/artifacts/agents"
    [report] = [json.loads(path.read_text()) for path in artifacts.glob("game-*.json")]
    [batches] = artifacts.glob("batches-*.json")
    batch_rows = json.loads(batches.read_text())
    assert report["tournaments"] == ["first", "second"]
    assert report["matches"] == 2
    assert sum(batch["loads"] for batch in batch_rows) == 1
    assert sum(batch["forward_calls"] for batch in batch_rows) == 16
    assert report["bus"]["calls"] == 16
    assert report["bus"]["wire_bytes"] == 0


def test_a_checkpoint_larger_than_the_budget_loads_once_per_run() -> None:
    ref = checkpoint("large").checkpoint
    forwards = Forwards(load_adder, memory=1)
    outcomes = [forwards.answer(ref, [index]) for index in range(3)]
    assert [outcome.result for outcome in outcomes] == [[1], [2], [3]]
    assert forwards.loads == 1
