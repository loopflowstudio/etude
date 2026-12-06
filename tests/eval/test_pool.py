"""Check bucket routing and retained results through real eval processes."""

from __future__ import annotations

import atexit
import os
import signal
import subprocess
import sys
from collections import Counter, defaultdict
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path

import pytest
from pydantic import BaseModel, ValidationError

from etude.call import Function
from etude.checkpoints import CheckpointRef
from etude.errors import EtudeError, LauncherError, RetryRequested
from etude.eval import pool
from etude.eval.block import Block
from etude.eval.match import environment
from etude.eval.records import (
    Benchmark,
    CheckpointPlayer,
    Code,
    Config,
    Match,
    Seating,
    checkpoint_player,
)
from etude.eval.result import Emit, EvalResult, Result, Tables
from etude.eval.run import Playing, play_together
from etude.eval.schedule import Router, Scheduled, bucket_matches
from etude.eval.tournament import evaluating
from etude.hardware import Accelerator
from etude.jobs import EvalGroup, EvalJob, Evaluation, ExperimentState, evaluation_group, hold_group
from etude.reconciler.check import check_file
from etude.records import ArtifactRef
from etude.storage import DirectoryStorage
from tests.run.storage import MeasuredStorage

_WORLD = environment("routed")
_PLAY = Function(module=__name__, name="play_batch")
_BASELINE = Code(name="baseline")
_LOADED: set[str] = set()


def _checkpoint(name: str) -> CheckpointPlayer:
    return checkpoint_player(
        CheckpointRef(address=name, artifact=ArtifactRef(uri=f"/{name}", sha256="1" * 64))
    )


def _matches(groups: Sequence[tuple[Sequence[str], int]]) -> list[Match]:
    return [
        Match(players=(*(_checkpoint(key) for key in keys), _BASELINE), index=index)
        for keys, size in groups
        for index in range(size)
    ]


def _router(matches: Sequence[Match], workers: int, *, batched: bool) -> Router:
    return Router(
        bucket_matches((_PLAY, batched, _WORLD.identity, Scheduled(0, match)) for match in matches),
        workers,
    )


@dataclass
class _Routed:
    loads: int
    sizes: list[int]
    initially_idle: bool
    idled_while_owned: bool


def _route(router: Router, workers: int) -> _Routed:
    finish_times: dict[int, int] = {}
    held: dict[int, set[str]] = defaultdict(set)
    result = _Routed(0, [], False, False)
    now = 0
    while router.buckets or finish_times:
        for index in range(workers):
            if index in finish_times:
                continue
            if (batch := router.take(index)) is None:
                result.idled_while_owned |= bool(router.buckets)
                continue
            keys = batch.key.checkpoints
            result.loads += len(keys - held[index])
            held[index].update(keys)
            size = len(batch.matches)
            result.sizes.append(size)
            # Give the slots different speeds to exercise competing finish orders.
            finish_times[index] = now + size * 10 + index
        if now == 0:
            result.initially_idle = len(finish_times) < workers
        index = min(finish_times, key=finish_times.__getitem__)
        now = finish_times.pop(index)
        router.finish(index)
    return result


@pytest.mark.parametrize(
    ("sizes", "workers", "loads", "waves"),
    [
        ((2, 2, 2), 2, 3, [2, 2, 2]),
        ((32, 32, 32), 2, 3, [32, 32, 32]),
        ((64, 64, 64, 64), 4, 4, [64] * 4),
        ((128, 128, 128, 128), 2, 4, [64] * 8),
        ((180, 170), 2, 2, [42, 52, *([64] * 4)]),
        ((512,), 4, 4, [64] * 8),
        ((512, 512), 2, 2, [64] * 16),
    ],
)
def test_router_plans_checkpoint_ownership_and_waves(
    sizes: tuple[int, ...], workers: int, loads: int, waves: list[int]
) -> None:
    matches = _matches([((f"c{index}",), size) for index, size in enumerate(sizes)])
    routed = _route(_router(matches, workers, batched=True), workers)
    assert routed.loads == loads
    assert sorted(routed.sizes) == waves
    assert not routed.initially_idle


@pytest.mark.parametrize("batched", [False, True])
def test_router_never_steals_balanced_owned_buckets(batched: bool) -> None:
    matches = _matches([((f"c{index}",), 128) for index in range(4)])
    routed = _route(_router(matches, 2, batched=batched), 2)
    assert routed.loads == 4
    assert routed.sizes == ([64] * 8 if batched else [1] * 512)
    # An owned single-match bucket remains visible while a peer drains it.
    assert routed.idled_while_owned is not batched


def test_router_accounts_for_peers_when_selecting_checkpoint_sets() -> None:
    matches = _matches([(("c1", "c2"), 4), (("c1", "c3"), 4), (("c4", "c5"), 4)])
    routed = _route(_router(matches, 2, batched=True), 2)
    assert routed.loads == 5


def test_a_dominant_bucket_is_shared_without_starving_smaller_buckets() -> None:
    matches = _matches([(("large",), 10_000), (("a",), 10), (("b",), 10), (("c",), 10)])
    routed = _route(_router(matches, 4, batched=True), 4)
    assert routed.loads == 7
    assert Counter(routed.sizes) == {10: 3, 16: 1, 64: 156}
    assert not routed.initially_idle and not routed.idled_while_owned


def test_router_waits_for_owned_bucket_and_releases_it_after_a_crash() -> None:
    matches = _matches([(("a",), 2), (("b",), 2), (("c",), 2)])
    router = _router(matches, 2, batched=False)
    first, second = router.take(0), router.take(1)
    assert first is not None and first.key.checkpoints == {"a"}
    assert second is not None and second.key.checkpoints == {"b"}
    router.finish(0)
    for expected in ("a", "c", "c"):
        batch = router.take(0)
        assert batch is not None and batch.key.checkpoints == {expected}
        router.finish(0)
    assert router.take(0) is None
    router.release(1)
    resumed = router.take(0)
    assert resumed is not None and resumed.key.checkpoints == {"b"}
    assert router.pending == 0


@pytest.mark.parametrize("startup_failed", [False, True])
def test_router_warms_checkpoints_only_after_play_starts(startup_failed: bool) -> None:
    matches = _matches([(("a",), 1), (("b",), 1), (("a", "b"), 1)])
    router = _router(matches, 1, batched=True)
    first = router.take(0)
    assert first is not None and first.key.checkpoints == {"a"}
    router.finish(0, startup_failed=startup_failed)
    second = router.take(0)
    assert second is not None
    assert second.key.checkpoints == ({"b"} if startup_failed else {"a", "b"})


def test_same_match_key_in_two_tournaments_gets_separate_batches() -> None:
    a, b = _matches([(("a",), 2)])
    buckets = bucket_matches(
        (_PLAY, True, _WORLD.identity, Scheduled(index, match))
        for index, match in enumerate((a, a, b))
    )
    router = Router(buckets, 1)
    first = router.take(0)
    assert first is not None and [each.tournament for each in first.matches] == [0, 2]
    router.finish(0)
    second = router.take(0)
    assert second is not None and [each.tournament for each in second.matches] == [1]


def play_batch(matches: Sequence[Match[Config]], emit: Emit[Config]) -> None:
    for match in matches:
        player = match.players[0]
        assert isinstance(player, CheckpointPlayer) and match.index is not None
        key = player.checkpoint.key
        if key not in _LOADED:
            _LOADED.add(key)
            with Path(os.environ["EVAL_TEST_LOADS"]).open("a") as log:
                log.write(f"{key} {os.getpid()}\n")
        if key == "a" and match.index == 1:
            if os.environ.get("EVAL_TEST_CRASH") == "signal":
                os.kill(os.getpid(), signal.SIGKILL)
            if os.environ.get("EVAL_TEST_CRASH") == "zero":
                os._exit(0)
        emit(
            match.model_copy(),
            {"scores": [{"seat": 0, "workers": int(os.environ["ETUDE_EVAL_WORKERS"]), "score": 1}]},
        )


@pytest.mark.parametrize(("workers", "crash", "completed"), [(2, "zero", 3), (1, "signal", 1)])
def test_a_crash_preserves_emitted_matches_and_retries_only_unplayed_ones(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    workers: int,
    crash: str,
    completed: int,
) -> None:
    log = tmp_path / "loads.txt"
    monkeypatch.setenv("EVAL_TEST_LOADS", str(log))
    monkeypatch.setenv("EVAL_TEST_CRASH", crash)
    matches = _matches([(("a",), 3), (("b",), 2)])
    with evaluating(
        _WORLD, experiment="routed", matches=matches, run="panel", directory=tmp_path
    ) as run:
        with pytest.raises(RetryRequested, match=r"eval worker 0 crashed .*\(a\)"):
            run.play_batch(play_batch, workers=workers)
        # The failure seals the crashed worker's completed and remaining matches.
        recorded = run._stored()
        assert recorded[matches[0].key].state == "done"
        assert all(recorded[match.key].retry for match in matches[1:3])
    # Any later outcomes from the surviving worker seal at the end of the run.
    recorded = run._stored()
    assert len(recorded) == len(matches)
    assert sum(record.state == "done" for record in recorded.values()) == completed
    assert all(record.retry == (record.state == "failed") for record in recorded.values())

    monkeypatch.delenv("EVAL_TEST_CRASH")
    with evaluating(
        _WORLD, experiment="routed", matches=matches, run="panel", directory=tmp_path, resume=True
    ) as run:
        result = run.play_batch(play_batch, workers=workers)
        assert (result.played, result.skipped) == (len(matches) - completed, completed)
    assert {key for key, record in run._stored().items() if record.state == "done"} == {
        match.key for match in matches
    }


@pytest.mark.parametrize("explicit", [True, False])
def test_worker_overrides_are_honored_despite_a_small_memory_budget(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, explicit: bool
) -> None:
    log = tmp_path / "loads.txt"
    monkeypatch.setenv("EVAL_TEST_LOADS", str(log))
    monkeypatch.setenv("ETUDE_EVAL_WORKERS", "1" if explicit else "2")
    monkeypatch.setattr(pool, "memory_bytes", lambda: 4 * 1024**3)
    monkeypatch.setattr(pool, "available_cpus", lambda: 2)
    monkeypatch.setattr(pool, "detect_accelerator", lambda **kwargs: Accelerator("metal", ()))
    matches = _matches([(("a",), 2), (("b",), 2), (("c",), 2)])
    with evaluating(
        _WORLD, experiment="routed", matches=matches, run="panel", directory=tmp_path
    ) as run:
        assert run.play_batch(play_batch, workers=2 if explicit else None).played == 6
    loaded = [line.split() for line in log.read_text().splitlines()]
    assert Counter(key for key, _ in loaded) == {"a": 1, "b": 1, "c": 1}
    assert len({pid for _, pid in loaded}) == 2


def _play_with_budget(match: Match) -> Result:
    return Result(
        tables={"scores": [{"seat": 0, "score": 1}]},
        execution={
            key: int(os.environ[key])
            for key in (
                "ETUDE_EVAL_WORKERS",
                "ETUDE_EVAL_CPUS",
                "ETUDE_EVAL_HOST_MEMORY_MB",
                "OMP_NUM_THREADS",
            )
        },
    )


@pytest.mark.parametrize(
    ("vcpus", "ram", "workers", "override", "count", "cpus", "memory_mb"),
    [
        ("2", None, 4, None, 2, 1, 1638),
        (None, "0.75", None, "4", 2, 2, 307),
        ("3", "0.75", None, None, 2, 1, 307),
        ("bad", "nan", None, None, 4, 1, 819),
    ],
)
def test_eval_processes_stay_within_the_attempts_cpu_and_ram_share(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    vcpus: str | None,
    ram: str | None,
    workers: int | None,
    override: str | None,
    count: int,
    cpus: int,
    memory_mb: int,
) -> None:
    for name, value in (
        ("ETUDE_ALLOCATED_VCPUS", vcpus),
        ("ETUDE_ALLOCATED_RAM_GB", ram),
        ("ETUDE_EVAL_WORKERS", override),
    ):
        if value is None:
            monkeypatch.delenv(name, raising=False)
        else:
            monkeypatch.setenv(name, value)
    monkeypatch.setattr(pool, "available_cpus", lambda: 4)
    monkeypatch.setattr(pool, "memory_bytes", lambda: 4 * 1024**3)
    matches = _matches([((), 4)])
    with evaluating(_WORLD, experiment="routed", matches=matches, directory=tmp_path) as run:
        assert run.play(_play_with_budget, workers=workers).played == 4
    results = run._stored()
    assert set(results) == {match.key for match in matches}
    for result in results.values():
        assert result.execution == {
            "ETUDE_EVAL_WORKERS": count,
            "ETUDE_EVAL_CPUS": cpus,
            "ETUDE_EVAL_HOST_MEMORY_MB": memory_mb,
            "OMP_NUM_THREADS": cpus,
        }


class Deal(BaseModel):
    score: int = 7


def _play_rules(match: Match[Deal], *, bonus: int = 2) -> Tables:
    return {"scores": [{"seat": 0, "score": match.config.score + bonus}]}


@pytest.mark.parametrize(
    ("detected", "code_matches", "expected"),
    [
        (
            "nvidia-smi failed",
            2,
            [
                "etude: eval: 4 workers on cpu for checkpoint, code "
                "(default, nvidia-smi failed), 2 buckets, 4 matches"
            ],
        ),
        (
            "metal",
            1,
            [
                "etude: eval: 2 workers on metal for checkpoint (default), 1 bucket, 2 matches",
                "etude: eval: 1 worker on cpu for code (default), 1 bucket, 1 match",
            ],
        ),
    ],
)
def test_mixed_lanes_report_their_own_work(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    detected: str,
    code_matches: int,
    expected: list[str],
) -> None:
    monkeypatch.delenv("ETUDE_EVAL_WORKERS", raising=False)
    monkeypatch.setattr(pool, "available_cpus", lambda: 8)
    monkeypatch.setattr(pool, "memory_bytes", lambda: 32 * 1024**3)
    accelerator = Accelerator("metal", ()) if detected == "metal" else detected
    monkeypatch.setattr(pool, "detect_accelerator", lambda **kwargs: accelerator)
    function = Function(module=__name__, name="_play_rules")
    with (
        evaluating(
            _WORLD,
            experiment="routed",
            matches=_matches([(("a",), 2)]),
            directory=tmp_path,
            run="checkpoint",
        ) as checkpoint,
        evaluating(
            _WORLD,
            experiment="routed",
            matches=_matches([((), code_matches)]),
            directory=tmp_path,
            run="code",
        ) as code,
    ):
        results = play_together(
            (
                Playing(run=checkpoint, play=function, tournament="checkpoint", batch=False),
                Playing(run=code, play=function, tournament="code", batch=False),
            )
        )
        assert [result.played for result in results if isinstance(result, EvalResult)] == [
            2,
            code_matches,
        ]
    assert [
        line for line in capsys.readouterr().err.splitlines() if line.startswith("etude: eval:")
    ] == expected


def test_play_accepts_a_typed_match_and_optional_keyword(tmp_path: Path) -> None:
    matches = [Match(players=(_BASELINE,), config={"score": 3})]
    with evaluating(_WORLD, experiment="routed", matches=matches, directory=tmp_path) as run:
        assert run.play(_play_rules, workers=1).played == 1


def test_direct_play_preserves_the_package_of_a_module_entry_point(tmp_path: Path) -> None:
    package = tmp_path / "eval_package_cli"
    package.mkdir()
    (package / "__init__.py").touch()
    (package / "scoring.py").write_text("SCORE = 3\n")
    (package / "panel.py").write_text(
        """\
from pathlib import Path

from etude.eval.match import environment
from etude.eval.records import Code, Match
from etude.eval.result import Tables
from etude.eval.tournament import evaluating
from .scoring import SCORE


def play(match: Match) -> Tables:
    return {"scores": [{"seat": 0, "score": SCORE}]}


if __name__ == "__main__":
    with evaluating(
        environment("panel"),
        experiment="routed",
        matches=[Match(players=(Code(name="baseline"),))],
        directory=Path.cwd() / "runs",
    ) as run:
        print(run.play(play, workers=1).played)
"""
    )
    result = subprocess.run(
        [sys.executable, "-m", "eval_package_cli.panel"],
        cwd=tmp_path,
        capture_output=True,
        text=True,
        timeout=20,
    )
    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() == "1"


def test_direct_play_refuses_a_nested_function_before_recording_matches(tmp_path: Path) -> None:
    def nested(match: Match) -> Tables:
        return {"scores": [{"seat": 0, "score": match.games}]}

    with evaluating(
        _WORLD, experiment="routed", matches=_matches([((), 1)]), directory=tmp_path
    ) as run:
        with pytest.raises(LauncherError, match="top of an importable module") as refused:
            run.play(nested)
        assert (
            refused.value.fix == "move the function to the top level of an importable Python module"
        )
    assert not run._stored()


def _batched_rules(matches: Sequence[Match[Deal]], emit: Emit[Deal], *, slots: int = 64) -> None:
    for match in matches:
        emit(match, {"scores": [{"seat": 0, "score": match.config.score + slots}]})


def test_batch_accepts_a_typed_match_and_optional_keyword(tmp_path: Path) -> None:
    matches = [Match(players=(_BASELINE,), config={"score": 3})]
    with evaluating(
        _WORLD, experiment="routed", matches=matches, run="panel", directory=tmp_path
    ) as run:
        assert run.play_batch(_batched_rules, workers=1).played == 1


def _returns_early(matches: Sequence[Match[Config]], emit: Emit[Config]) -> None:
    emit(matches[-1], {"scores": [{"seat": 0, "score": 1}]})


def test_a_batch_returning_early_fails_only_missing_matches(tmp_path: Path) -> None:
    matches = _matches([(("a",), 2)])
    with evaluating(
        _WORLD, experiment="routed", matches=matches, run="panel", directory=tmp_path
    ) as run:
        with pytest.raises(EtudeError, match="1 matches un-emitted"):
            run.play_batch(_returns_early, workers=1)
        recorded = run._stored()
        assert recorded[matches[1].key].state == "done"
        assert recorded[matches[0].key].state == "failed"
        assert not recorded[matches[0].key].retry


def _fail_first_wave(matches: Sequence[Match], emit: Emit) -> None:
    if matches[0].index == 0:
        raise ValueError("bad first wave")
    for match in matches:
        emit(match, {"scores": [{"seat": 0, "score": 1}]})


def test_batch_error_in_an_owned_bucket_fails_at_most_one_wave(tmp_path: Path) -> None:
    matches = _matches([(("a",), 512)])
    with (
        pytest.raises(EtudeError, match="bad first wave"),
        evaluating(_WORLD, experiment="routed", matches=matches, directory=tmp_path) as run,
    ):
        run.play_batch(_fail_first_wave, workers=1)
    records = run._stored()
    assert len(records) == len(matches)
    failed = {key for key, record in records.items() if record.state == "failed"}
    assert len(failed) == 64
    assert failed == {match.key for match in matches[:64]}


def _emit_failed_matches(matches: Sequence[Match], emit: Emit) -> None:
    for match in matches:
        emit(match, ValueError("bad deal"))


def test_emitted_match_errors_share_one_uploaded_block(tmp_path: Path) -> None:
    matches = _matches([((), 20)])
    storage = MeasuredStorage(DirectoryStorage(tmp_path / "bucket"))
    with (
        pytest.raises(EtudeError, match="bad deal"),
        evaluating(
            _WORLD,
            experiment="routed",
            matches=matches,
            directory=tmp_path / "local",
            storages=[storage],
        ) as run,
    ):
        run.play_batch(_emit_failed_matches, workers=1)
    blocks = [key for key in storage.uploaded if key.endswith("/block.json")]
    assert len(blocks) == 1
    kept = Block.model_validate_json(storage.get(blocks[0]))
    assert {record.match.key for record in kept.matches if record.state == "failed"} == {
        match.key for match in matches
    }


def _tuple_deals(matches: tuple[Match[Deal], ...], emit: Emit[Deal]) -> None:
    assert isinstance(matches, tuple) and len({match.key for match in matches}) == len(matches)
    for match in matches:
        emit(match.model_copy(), {"scores": [{"seat": 0, "score": match.config.score}]})


def test_defaulted_configs_keep_distinct_tickets_and_calls(tmp_path: Path) -> None:
    matches = [Match(players=(_BASELINE,), config=config) for config in ({}, {"score": 7})]
    with evaluating(_WORLD, experiment="routed", matches=matches, directory=tmp_path) as run:
        assert run.play_batch(_tuple_deals, workers=1).played == 2
    (index,) = run.files.root.glob("blocks/*/block.json")
    kept = Block.model_validate_json(index.read_bytes())
    assert {record.match.key for record in kept.matches} == {match.key for match in matches}


def _refuse_first(matches: Sequence[Match[Config]], emit: Emit[Config]) -> None:
    for index, match in enumerate(matches):
        emit(match, {} if not index else {"scores": [{"seat": 0, "score": 1}]})


def test_terminal_refusal_stops_accepting_outcomes_already_in_flight(tmp_path: Path) -> None:
    matches = _matches([(("a",), 3)])
    with evaluating(_WORLD, experiment="routed", matches=matches, directory=tmp_path) as run:
        with pytest.raises(EtudeError, match="match_has_no_rows"):
            run.play_batch(_refuse_first, workers=1)
        records = run._stored()
        assert set(records) == {matches[0].key}
        assert records[matches[0].key].state == "failed"


def _request_stop(match: Match[Config]) -> dict[str, list[dict[str, int]]]:
    Path(os.environ["ETUDE_STOP_FILE"]).touch()
    return {"scores": [{"seat": 0, "score": 1}]}


def test_stop_drains_results_before_marking_unfinished_matches(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("ETUDE_STOP_FILE", str(tmp_path / "stop"))
    matches = _matches([((), 2)])
    with evaluating(_WORLD, experiment="routed", matches=matches, directory=tmp_path) as run:
        with pytest.raises(RetryRequested, match="evaluation stopped"):
            run.play(_request_stop, workers=1)
        recorded = run._stored()
        assert recorded[matches[0].key].state == "done"
        assert recorded[matches[1].key].retry


def test_stop_after_the_final_outcome_keeps_the_evaluation_finished(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("ETUDE_STOP_FILE", str(tmp_path / "stop"))
    matches = _matches([((), 1)])
    with evaluating(_WORLD, experiment="routed", matches=matches, directory=tmp_path) as run:
        assert run.play(_request_stop, workers=1).played == 1
    assert run._stored()[matches[0].key].state == "done"


def _request_stop_on_exit(match: Match[Config]) -> Tables:
    atexit.register(Path(os.environ["ETUDE_STOP_FILE"]).touch)
    return {"scores": [{"seat": 0, "score": 1}]}


def test_stop_in_checkpoint_lane_does_not_spawn_code_workers(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("ETUDE_STOP_FILE", str(tmp_path / "stop"))
    monkeypatch.setattr(pool, "detect_accelerator", lambda **kwargs: Accelerator("metal", ()))
    spawned: list[str] = []
    spawn = pool._spawn

    def record_spawn(
        lane: pool._Lane, index: int, scratch: Path, checkout: str | None
    ) -> pool._Child:
        child = spawn(lane, index, scratch, checkout)
        spawned.append(lane.device)
        return child

    monkeypatch.setattr(pool, "_spawn", record_spawn)
    (checkpoint_match,) = _matches([(("a",), 1)])
    (code_match,) = _matches([((), 1)])
    with (
        evaluating(
            _WORLD,
            experiment="routed",
            matches=[checkpoint_match],
            directory=tmp_path,
            run="checkpoint",
        ) as checkpoint,
        evaluating(
            _WORLD, experiment="routed", matches=[code_match], directory=tmp_path, run="code"
        ) as code,
    ):
        completed, stopped = play_together(
            (
                Playing(
                    run=checkpoint,
                    play=Function(module=__name__, name="_request_stop_on_exit"),
                    tournament="checkpoint",
                    batch=False,
                ),
                Playing(
                    run=code,
                    play=Function(module=__name__, name="_play_rules"),
                    tournament="code",
                    batch=False,
                ),
            ),
            workers=1,
        )
        assert isinstance(completed, EvalResult) and completed.played == 1
        assert isinstance(stopped, pool.Terminated)
        assert code._stored()[code_match.key].retry
    assert spawned == ["metal"]


def test_lowered_tournaments_share_a_pool_and_resume(tmp_path: Path) -> None:
    jobs = [
        EvalJob(
            tournament=Benchmark(
                name=f"panel-{score}",
                environment=_WORLD,
                seatings=(
                    Seating(
                        name="plain",
                        players=(_BASELINE, Code(name="other")),
                        config={"score": score},
                        games=2,
                    ),
                ),
            ),
            play_batch=_batched_rules,
            workers=1,
            repo=None,
        )
        for score in (3, 5)
    ]
    specs = tuple(
        evaluation_group(job.lower(ExperimentState(experiment="routed"))).evaluations[0]
        for job in jobs
    )
    group = EvalGroup(evaluations=specs)
    assert [result.played for result in hold_group(group, directory=tmp_path)] == [2, 2]
    assert [result.skipped for result in hold_group(group, directory=tmp_path)] == [2, 2]
    # A 0.5.0 queued job retains its matches while dropping the retired controls.
    snapshot = {**specs[0].model_dump(mode="json"), "agents": {"max_batch": 4}, "streaming": True}
    del snapshot["batch"], snapshot["workers"]
    restored = Evaluation.model_validate(snapshot)
    assert restored.matches == specs[0].matches and not restored.batch and restored.workers is None
    assert "batch" not in restored.model_dump() and "workers" not in restored.model_dump()
    with pytest.raises(ValidationError, match="must agree on workers"):
        EvalGroup(evaluations=(restored, specs[1]))


def test_released_async_play_is_refused_offline_with_its_new_signature(tmp_path: Path) -> None:
    file = tmp_path / "legacy_eval.py"
    file.write_text(
        """from etude.eval.match import environment
from etude.eval.records import Benchmark, Code, Match, Seating
from etude.eval.result import Tables
from etude.jobs import EvalJob, ExperimentState

async def play(match: Match, agents: list[object]) -> Tables:
    return {}

def eval_jobs(state: ExperimentState) -> EvalJob:
    panel = Benchmark(
        name="legacy",
        environment=environment("legacy"),
        seatings=(Seating(name="one", players=(Code(name="one"), Code(name="two")), games=1),),
    )
    return EvalJob(tournament=panel, play=play, max_hours=1)
"""
    )
    outcome = check_file(file)
    assert not outcome.ok
    assert outcome.issues[0].fix == "def play(match: Match[Rules]) -> Tables:"


def test_removed_agents_import_has_a_fix_in_offline_check(tmp_path: Path) -> None:
    file = tmp_path / "legacy_agents.py"
    file.write_text("from etude.jobs import Agents\n")
    outcome = check_file(file)
    assert not outcome.ok
    assert outcome.issues[0].fix is not None
    assert "def play(match: Match[Rules])" in outcome.issues[0].fix
    assert (
        "def play_batch(matches: Sequence[Match[Rules]], emit: Emit[Rules])"
        in outcome.issues[0].fix
    )
