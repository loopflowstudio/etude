"""Grouped evals share agents and preserve tournament delivery and admission."""

import asyncio
import json
import os
import signal
import socket
import subprocess
import sys
import tempfile
from collections import deque
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping, Sequence
from contextlib import nullcontext
from decimal import Decimal
from importlib import import_module
from multiprocessing import active_children, get_context
from multiprocessing.connection import Connection, wait
from pathlib import Path
from typing import NoReturn, cast

import duckdb
import pytest
from pydantic import ValidationError

from etude.call import Function
from etude.carriage import put_back, restore_set
from etude.checkpoints import CheckpointRef
from etude.controller.advance import advance
from etude.controller.experiment import Experiment, read_experiment
from etude.controller.smoke import Step, smoke_file
from etude.errors import EtudeError, LauncherError, RetryRequested
from etude.eval import resources as eval_resources
from etude.eval.agents import (
    AgentClient,
    Answer,
    CheckpointRequest,
    Forward,
    ForwardError,
    LoadFailure,
    ModelForward,
    decode_answer,
    decode_requests,
    encode_answer,
    encode_request,
    recv_frame,
    send_frame,
)
from etude.eval.batching import _Batches
from etude.eval.game import GameProcessSpec, GameReport, Grant, MatchStream, Outcome, Take
from etude.eval.loader import AgentLoader
from etude.eval.match import environment
from etude.eval.query import _kept_path, statsdb
from etude.eval.records import Code, Config, Match, RoundRobin, checkpoint_player
from etude.eval.resources import (
    Accelerator,
    Device,
    Inference,
    Resources,
    _detect_accelerator,
    available_cpus,
    memory_bytes,
    plan_execution,
    resources,
)
from etude.eval.result import Result, Tables
from etude.eval.run import Playing, Terminated, _GameProcess, _reserve_games
from etude.eval.tournament import evaluating, played
from etude.experiment import observe, state_of
from etude.jobs import (
    Agents,
    EvalGroup,
    EvalJob,
    Evaluation,
    ExperimentState,
    _group_key,
    evaluation_group,
    hold_group,
)
from etude.launch import client
from etude.launch.records import Pool, Standing, Status
from etude.page import build as build_page
from etude.records import (
    ArtifactRef,
    Record,
    RunCounters,
    RunOutcome,
    RunProgress,
    RunRecord,
    RunSubmission,
)
from etude.run import sync
from etude.spec import Job, RunRequest
from etude.storage import DirectoryStorage, default_root
from etude.train.read import read_all
from tests.eval.arithmetic import checkpoint, load, play
from tests.eval.thread_budget import load_checkpoint
from tests.launch.counting import Counting, job_text
from tests.launch.fake import bench
from tests.run.storage import MeasuredStorage
from tests.test_jobs import checkout
from tests.train.tracking import open_run


@pytest.fixture(autouse=True)
def shared_agents(monkeypatch: pytest.MonkeyPatch, request: pytest.FixtureRequest) -> None:
    """Exercise shared transport with bounded, injected hardware; CPU tests opt out."""
    shared = getattr(request, "param", True)
    monkeypatch.setattr(
        eval_resources,
        "_detect_accelerator",
        lambda: "cuda" if shared else "no accelerator detected",
    )
    monkeypatch.setattr(eval_resources, "available_cpus", lambda: 4)
    monkeypatch.setattr(eval_resources, "memory_bytes", lambda: 2 * 1024**3)


async def plain(match: Match, agents: list[object]) -> Tables:
    return {"scores": [{"seat": 0, "score": 7}]}


def tournament(name: str) -> RoundRobin:
    return RoundRobin(
        name=name, environment=environment("grouped"), configs=({"lane": name},), games=1
    )


def job(
    name: str,
    agents: Agents | None,
    playing: Callable[..., Awaitable[Tables]] | None = None,
) -> EvalJob:
    return EvalJob(
        tournament=tournament(name),
        enter=(checkpoint("left"), checkpoint("right")),
        play=playing or (plain if agents is None else play),
        agents=agents or Agents(),
        repo=None,
        max_hours=0.1,
        max_usd=Decimal(1),
    )


def group(*jobs: EvalJob) -> EvalGroup:
    return EvalGroup(
        evaluations=tuple(
            spec
            for job in jobs
            for spec in evaluation_group(
                job.lower(ExperimentState(experiment="grouped"))
            ).evaluations
        )
    )


def _game_reports(directory: Path) -> list[GameReport]:
    return [
        GameReport.model_validate_json(path.read_bytes()) for path in directory.glob("game-*.json")
    ]


def test_a_pass_groups_by_agents_and_keeps_group_limits(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    b = bench(tmp_path)
    b.scheduler.add_pool(Pool(name="waiting"))
    monkeypatch.setattr(client, "_client", lambda: b.scheduler)
    monkeypatch.setattr(client, "standing", b.scheduler.standing)
    agents = Agents(load=load)
    jobs = [job("one", agents), job("two", agents), job("plain", None)]

    def declare(state: ExperimentState) -> list[EvalJob]:
        return jobs

    decisions = advance(
        Experiment(name="grouped", eval=declare),
        source=DirectoryStorage(tmp_path / "source"),
        pool="waiting",
        mode="queue",
    )
    records = b.scheduler.runs()
    assert len(records) == 2
    assert decisions[0].launched == decisions[1].launched != decisions[2].launched
    assert sorted(r.launch.spec.require_hours() for r in records) == [0.1, 0.2]
    assert sorted(r.launch.spec.max_usd or Decimal(0) for r in records) == [Decimal(1), Decimal(2)]
    assert not (tmp_path / "events").exists()


@pytest.mark.parametrize("history", [False, True])
@pytest.mark.parametrize("budget", ["1", "2"])
def test_pending_group_queues_during_training_within_budget(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, history: bool, budget: str
) -> None:
    b = bench(tmp_path)
    monkeypatch.setenv("ETUDE_HOME", str(tmp_path))
    b.scheduler.add_pool(Pool(name="waiting"))
    b.scheduler.set_limit("grouped", Decimal(budget))
    monkeypatch.setattr(client, "_client", lambda: b.scheduler)
    monkeypatch.setattr(client, "standing", b.scheduler.standing)
    source = DirectoryStorage(tmp_path / "source")

    def declare(state: ExperimentState) -> list[EvalJob]:
        return [job("one", None), job("two", None)]

    if history:
        # A tiny recorded pace must not postpone new matches during training.
        for name in ("one", "two"):
            with evaluating(
                tournament(name),
                experiment="grouped",
                enter=(Code(name="earlier"), checkpoint("right")),
                directory=source.root,
            ) as active:
                for match in active.matches:
                    active.store(match, asyncio.run(plain(match, [])), seconds=0.01)
    definition = Experiment(name="grouped", eval=declare)
    measured = MeasuredStorage(source)
    counts = Counting(b.store, b.service)
    with open_run(experiment="grouped", run="train@0", directory=source.root):
        with counts.record():
            decisions = advance(
                definition,
                source=measured,
                pool="waiting",
                rent="l4",
                mode="queue",
            )
        assert (measured.listings, measured.requests) == (1, 10 if history else 2)
        assert all(measured.got.count(key) == 1 for key in measured.got)
        observed = counts.snapshot()
        assert observed.provider == observed.bucket == observed.ssh == observed.git == 0
        if budget == "1":
            assert all(
                d.state == "not queued" and d.reason == "limit $1.00: $0.00 committed; asks $2.00"
                for d in decisions
            )
            assert b.scheduler.runs() == ()
        else:
            assert all(d.new == 1 and d.state == "queued" for d in decisions)
            assert decisions[0].launched == decisions[1].launched
            assert len(b.scheduler.runs()) == 1
            again = advance(
                definition,
                source=source,
                pool="waiting",
                rent="l4",
                mode="queue",
            )
            assert all(d.new == 0 and d.running == 1 and d.launched is None for d in again)
            assert len(b.scheduler.runs()) == 1


@pytest.mark.parametrize("capacity", ["new", "free", "occupied", "unavailable"])
def test_pending_group_uses_existing_room_or_one_rental(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capacity: str
) -> None:
    b = bench(tmp_path, slots=2 if capacity == "free" else 1)
    monkeypatch.setattr(client, "_client", lambda: b.scheduler)
    monkeypatch.setattr(client, "standing", b.scheduler.standing)
    if capacity in {"free", "occupied"}:
        b.scheduler.launch(
            RunRequest(
                id="before", job=Job(command="true", repo=None, max_hours=1, max_usd=Decimal(1))
            ),
            rent="l4",
        )
        assert b.service.creates == 1

    def declare(state: ExperimentState) -> list[EvalJob]:
        return [job("one", None), job("two", None)]

    source = DirectoryStorage(tmp_path / "source")
    definition = Experiment(name="grouped", eval=declare)
    with open_run(experiment="grouped", run="training", directory=source.root):
        decisions = advance(
            definition,
            source=source,
            rent="l4",
            mode="queue" if capacity == "unavailable" else "launch",
        )
        assert decisions[0].launched == decisions[1].launched
        if capacity == "unavailable":
            assert b.service.creates == 0
            b.service.refuse = 1
            b.scheduler.tick()
            assert b.scheduler.read(str(decisions[0].launched)).phase == "queued"
        assert b.service.creates == (2 if capacity == "occupied" else 1)
        records = b.scheduler.runs()
        assert len([r for r in records if r.experiment == "grouped"]) == 1
        creates = b.service.creates
        again = advance(definition, source=source, rent="l4", mode="queue")
        assert all(d.new == 0 and d.running == 1 and d.launched is None for d in again)
        assert b.scheduler.runs() == records
        assert b.service.creates == creates


@pytest.mark.parametrize("transient", [False, True])
def test_group_admission_skips_deliveries_and_preserves_retry_rules(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, transient: bool
) -> None:
    b = bench(tmp_path)
    b.scheduler.add_pool(Pool(name="waiting"))
    monkeypatch.setattr(client, "_client", lambda: b.scheduler)
    monkeypatch.setattr(client, "standing", b.scheduler.standing)
    source = DirectoryStorage(tmp_path / "source")
    jobs = [
        job(name, None).model_copy(
            update={
                "enter": (
                    checkpoint("left"),
                    checkpoint("right"),
                    checkpoint("third"),
                )
            }
        )
        for name in ("one", "two")
    ]
    failed: set[str] = set()
    delivered: set[str] = set()
    for selected in jobs:
        # Retain a partial delivery, then resume the remaining match and fail it.
        with evaluating(
            selected.tournament,
            experiment="grouped",
            enter=selected.enter,
            directory=source.root,
        ) as active:
            *successes, last = active.matches
            for match in successes:
                active.store(match, asyncio.run(plain(match, [])), seconds=0.01)
                delivered.add(match.key)
            failed.add(last.key)
        with (
            pytest.raises(RetryRequested if transient else EtudeError),
            evaluating(
                selected.tournament,
                experiment="grouped",
                enter=selected.enter,
                directory=source.root,
                resume=True,
            ) as active,
        ):
            if transient:
                error = RetryRequested("fixture interrupted")
                active.fail_pending(error)
                raise error
            active.fail(last, ValueError("fixture ordinary failure"))

    def declare(state: ExperimentState) -> list[EvalJob]:
        return jobs

    definition = Experiment(name="grouped", eval=declare)
    decisions = advance(definition, source=source, pool="waiting", mode="queue")
    if not transient:
        assert all(d.new == 0 and d.failed == 1 for d in decisions)
        assert b.scheduler.runs() == ()
        decisions = advance(
            definition, source=source, pool="waiting", mode="queue", retry_failed=True
        )
    assert all(d.new == 1 and d.state == "queued" for d in decisions)
    (record,) = b.scheduler.runs()
    pending = {
        match.key
        for spec in evaluation_group(record.launch.spec).evaluations
        for match in spec.matches or ()
    }
    assert pending == failed
    assert pending.isdisjoint(delivered)


def test_retained_single_eval_records_are_read_and_finished_groups_stop_being_in_flight(
    tmp_path: Path,
) -> None:
    spec = evaluation_group(job("one", None)).evaluations[0]
    old = job("one", None).plain().model_copy(update={"config": spec.model_dump_json()})
    assert evaluation_group(old).evaluations == (spec,)
    assert EvalGroup.model_validate_json(spec.model_dump_json()).evaluations == (spec,)
    # The launched config names all member matches, independent of stored member names.
    source = DirectoryStorage(tmp_path)
    selected = played(
        spec.definition, experiment="grouped", enter=spec.tournament.entrants, storages=[source]
    ).new
    spec = spec.model_copy(update={"matches": tuple(selected)})
    grouped = old.model_copy(update={"config": EvalGroup(evaluations=(spec,)).model_dump_json()})
    status = Status(
        run="grouped/evals-test",
        phase="done",
        reason=None,
        outcome="succeeded",
        cause=None,
        until=None,
        clocks={},
        usd=Decimal(0),
        attempts=1,
        rental_ended=True,
    )
    retained = Standing(
        record=RunRecord(
            id=status.run,
            experiment="grouped",
            job="eval",
            submission=RunSubmission(spec=grouped, pool="local"),
        ),
        status=status,
    )
    state = state_of((), "grouped", retained=(retained,))
    assert not state.runs
    assert state.eval_runs[0].state == "finished"
    assert state.eval_runs[0].matches == tuple(m.key for m in selected)


def test_unknown_durations_rent_instead_of_stranding_new_tournaments(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    b = bench(tmp_path)
    b.scheduler.add_pool(Pool(name="waiting"))
    monkeypatch.setattr(client, "_client", lambda: b.scheduler)
    monkeypatch.setattr(client, "standing", b.scheduler.standing)
    source = DirectoryStorage(tmp_path / "source")

    def declare(state: ExperimentState) -> list[EvalJob]:
        return [job("new", None)]

    with open_run(experiment="grouped", run="training", directory=source.root):
        decisions = advance(
            Experiment(name="grouped", eval=declare), source=source, pool="waiting", mode="queue"
        )
        assert decisions[0].launched is not None
        assert len(b.scheduler.runs()) == 1


def test_an_execution_deadline_is_a_retryable_failure_not_a_success(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("ETUDE_DEADLINE", "2000-01-01T00:00:00+00:00")
    active = job("deadline", None)
    with pytest.raises(RetryRequested, match="execution deadline"):
        hold_group(group(active), directory=tmp_path)
    result = played(active.tournament, experiment="grouped", enter=active.enter, directory=tmp_path)
    assert len(result.new) == len(result.failed) == len(result.retry) == 1
    db = statsdb("grouped", tmp_path)
    try:
        assert db.sql("select state, retry from matches").fetchall() == [("failed", True)]
        assert db.sql("select state from runs").fetchall() == [("failed",)]
    finally:
        db.close()


def test_statsdb_rebuilds_the_last_released_schema_with_retry_flags(tmp_path: Path) -> None:
    hold_group(group(job("prior", None)), directory=tmp_path)
    statsdb("grouped", tmp_path).close()
    with duckdb.connect(_kept_path("grouped", DirectoryStorage(tmp_path))) as old:
        old.sql("drop index matches_identity")
        old.sql("alter table matches drop column retry")
        old.sql("update kept.statsdb set schema = 14")
    upgraded = statsdb("grouped", tmp_path)
    try:
        assert upgraded.sql("select state, retry from matches").fetchall() == [("done", False)]
        assert upgraded.sql("select schema from kept.statsdb").fetchone() == (16,)
    finally:
        upgraded.close()


def test_delivery_failure_preserves_local_results_and_fails_the_run_for_retry(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(eval_resources, "available_cpus", lambda: 1)
    first, second = job("first", None), job("second", None)
    with pytest.raises(RetryRequested, match="delivery failed"):
        hold_group(
            group(first, second),
            directory=tmp_path / "local",
            storages=[OfflineStorage(tmp_path / "offline")],
        )
    db = statsdb("grouped", tmp_path / "local")
    try:
        assert db.sql("select state from runs").fetchall() == [("failed",)] * 2
        assert db.sql("select state, retry from matches order by state").fetchall() == [
            ("done", False),
            ("failed", True),
        ]
    finally:
        db.close()


def test_a_wait_expiring_stops_and_reaps_games_with_retryable_failures(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def expired(handles: Sequence[object], timeout: float | None = None) -> list[object]:
        return []

    monkeypatch.setattr("etude.eval.run.wait", expired)
    monkeypatch.setenv("ETUDE_DEADLINE", "2099-01-01T00:00:00+00:00")
    active = job("expired-wait", None)
    with pytest.raises(RetryRequested, match="deadline reached"):
        hold_group(group(active), directory=tmp_path)
    result = played(active.tournament, experiment="grouped", enter=active.enter, directory=tmp_path)
    assert len(result.failed) == len(result.retry) == len(result.new) == 1


class OfflineStorage(DirectoryStorage):
    def put(self, key: str, data: bytes) -> None:
        raise OSError("fixture storage is offline")

    def put_file(self, key: str, path: Path) -> None:
        raise OSError("fixture storage is offline")


def test_two_tournaments_share_loaded_agents_and_resume_without_starting_them(
    tmp_path: Path, capfd: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr("etude.eval.resources.available_cpus", lambda: 4)
    monkeypatch.setattr("etude.eval.resources.memory_bytes", lambda: 2 * 1024**3)
    agents = Agents(load=load, max_batch=2)
    selected = group(job("ladder", agents), job("gauntlet", agents))
    assert [r.played for r in hold_group(selected, directory=tmp_path)] == [1, 1]
    batches = json.loads((tmp_path / "grouped/artifacts/agents/batches.json").read_text())
    assert sum(batch["rows"] for batch in batches) == 4
    assert sum(batch["loads"] for batch in batches) == 2
    assert all(
        all(
            batch[field] >= 0.0
            for field in (
                "queue_wait_seconds",
                "receive_seconds",
                "load_seconds",
                "forward_seconds",
                "encode_seconds",
                "send_seconds",
            )
        )
        for batch in batches
    )
    reports = _game_reports(tmp_path / "grouped/artifacts/agents")
    assert len(reports) == 2
    assert sum(r.matches for r in reports) == 2
    assert sum(r.requests for r in reports) == 4
    assert sum(r.answers for r in reports) == 4
    log = capfd.readouterr().err
    assert log.count("agents: shared inference") == 1
    assert log.count("agents: loaded") == 2
    assert "2 checkpoints loaded, 4 rows" in log
    assert [r.played for r in hold_group(selected, directory=tmp_path)] == [0, 0]
    assert "agents: shared inference" not in capfd.readouterr().err
    assert len(_game_reports(tmp_path / "grouped/artifacts/agents")) == 2
    db = statsdb("grouped", tmp_path)
    try:
        assert db.sql("select score from scores").fetchall() == [(2,)] * 4
    finally:
        db.close()


def raises_load(checkpoint: CheckpointRef) -> ModelForward:
    raise ValueError("fixture loading error")


def exits_load(checkpoint: CheckpointRef) -> ModelForward:
    os._exit(3)


@pytest.mark.parametrize("exit_process", [False, True])
def test_loading_failure_never_records_success_and_only_process_exit_retries(
    tmp_path: Path, exit_process: bool
) -> None:
    agents = Agents(load=exits_load if exit_process else raises_load)
    active = job("failure", agents)
    with pytest.raises(RetryRequested if exit_process else EtudeError):
        hold_group(group(active), directory=tmp_path)
    found = played(active.tournament, experiment="grouped", enter=active.enter, directory=tmp_path)
    assert len(found.failed) == 1 and not found.delivered
    assert len(found.retry) == len(found.new) == int(exit_process)
    db = statsdb("grouped", tmp_path)
    try:
        assert db.sql("select state from runs").fetchall() == [("failed",)]
        assert db.sql("select retry from matches").fetchall() == [(exit_process,)]
    finally:
        db.close()
    if exit_process:
        repaired = job("failure", Agents(load=load))
        assert hold_group(group(repaired), directory=tmp_path)[0].played == 1


def test_plain_games_use_the_pool_without_agents(
    tmp_path: Path, capfd: pytest.CaptureFixture[str]
) -> None:
    assert hold_group(group(job("plain", None)), directory=tmp_path)[0].played == 1
    assert "agents:" not in capfd.readouterr().err
    assert not (tmp_path / "grouped/artifacts/agents/batches.json").exists()


def test_play_arity_and_removed_workers_are_refused(tmp_path: Path) -> None:
    def sync_play(match: Match, agents: list[object]) -> Tables:
        return {}

    async def one_parameter(match: Match) -> Tables:
        return {}

    for agents in (None, Agents(load=load)):
        with pytest.raises(LauncherError, match="async def"):
            EvalJob(
                tournament=tournament("bad"),
                enter=(checkpoint("left"), checkpoint("right")),
                play=sync_play,  # type: ignore[arg-type]
                agents=agents or Agents(),
                repo=None,
                max_hours=0.1,
            )
        with pytest.raises(LauncherError, match="match and agents"):
            job("bad", agents, one_parameter)
    with evaluating(
        tournament("bad"),
        experiment="grouped",
        enter=(checkpoint("left"), checkpoint("right")),
        directory=tmp_path,
    ) as active:
        with pytest.raises(LauncherError, match="async def"):
            active.play(sync_play)  # type: ignore[arg-type]
    with pytest.raises(ValidationError, match="workers"):
        EvalJob.model_validate({**job("bad", None).model_dump(exclude_unset=True), "workers": 2})
    with pytest.raises(ValidationError, match="max_delay_seconds"):
        Agents.model_validate({"max_delay_seconds": 0.05})


@pytest.mark.parametrize(
    ("cpus", "pending", "agents", "memory_gb", "processes"),
    [
        (32, 64, True, None, 32),
        (16, 64, True, None, 16),
        (3, 20, True, None, 3),
        (2, 20, True, None, 2),
        (8, 20, False, None, 8),
        (8, 20, True, None, 4),
        (8, 20, True, 1.5, 2),
        (8, 1, True, None, 1),
        (1, 20, True, None, 1),
        (1, 20, False, None, 1),
        (8, 20, True, 2.0, 1),
    ],
)
def test_plan_execution_respects_cpu_pending_and_memory(
    monkeypatch: pytest.MonkeyPatch,
    cpus: int,
    pending: int,
    agents: bool,
    memory_gb: float | None,
    processes: int,
) -> None:
    monkeypatch.setattr(eval_resources, "_detect_accelerator", lambda: "no accelerator detected")
    monkeypatch.setattr("etude.eval.resources.available_cpus", lambda: cpus)
    monkeypatch.setattr(
        "etude.eval.resources.memory_bytes", lambda: 16 * 1024**3 if cpus >= 16 else 2 * 1024**3
    )
    loader = Agents(load=load, memory_gb=memory_gb).plain(None)
    plan = plan_execution(pending, loader, checkpoints=agents)
    reason = "no accelerator detected" if agents else "no checkpoints"
    assert (plan.processes, plan.threads, plan.inference) == (processes, 1, reason)


@pytest.mark.parametrize(
    ("pending", "memory_gb", "agents", "visible", "processes"),
    [
        (64, None, True, "0", 3),
        (3, None, True, "0", 3),
        (64, 15.5, True, "0", 2),
        (64, None, False, "0", 4),
        (64, None, True, "", 4),
        (64, None, True, "-1", 4),
    ],
)
def test_cuda_plan_bounds_processes_by_cores_pending_and_memory(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    pending: int,
    memory_gb: float | None,
    agents: bool,
    visible: str,
    processes: int,
) -> None:
    monkeypatch.setattr(eval_resources, "_detect_accelerator", _detect_accelerator)
    monkeypatch.setattr("etude.eval.resources.sys.platform", "linux")
    # Controlled hardware output, without importing or executing a model library.
    probe = tmp_path / "nvidia-smi"
    probe.write_text("#!/bin/sh\nprintf 'ran' > \"$0.ran\"\nprintf '0\\n'\n")
    probe.chmod(0o700)
    monkeypatch.setenv("PATH", str(tmp_path))
    monkeypatch.setenv("CUDA_VISIBLE_DEVICES", visible)
    monkeypatch.setattr("etude.eval.resources.available_cpus", lambda: 4)
    monkeypatch.setattr("etude.eval.resources.memory_bytes", lambda: 16 * 1024**3)
    loader = Agents(load=load, memory_gb=memory_gb).plain(None)
    plan = plan_execution(pending, loader, checkpoints=agents)
    expected_shared = agents and visible == "0"
    assert plan.processes == processes
    assert plan.threads == (max(1, 4 - processes) if expected_shared else 1)
    assert plan.shared is expected_shared
    assert (tmp_path / "nvidia-smi.ran").exists() is expected_shared
    if expected_shared:
        assert plan.inference == "cuda"
    elif agents:
        assert plan.inference == "CUDA_VISIBLE_DEVICES hides GPUs"
    else:
        assert plan.inference == "no checkpoints"


def test_a_failing_nvidia_driver_plays_direct(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(eval_resources, "_detect_accelerator", _detect_accelerator)
    monkeypatch.setattr("etude.eval.resources.sys.platform", "linux")
    probe = tmp_path / "nvidia-smi"
    probe.write_text("#!/bin/sh\necho 'driver/library version mismatch' >&2\nexit 9\n")
    probe.chmod(0o700)
    monkeypatch.setenv("PATH", str(tmp_path))
    monkeypatch.delenv("CUDA_VISIBLE_DEVICES", raising=False)
    monkeypatch.setattr("etude.eval.resources.available_cpus", lambda: 4)
    monkeypatch.setattr("etude.eval.resources.memory_bytes", lambda: 16 * 1024**3)
    plan = plan_execution(64, Agents(load=load).plain(None), checkpoints=True)
    assert (plan.inference, plan.processes) == ("nvidia-smi failed", 4)


@pytest.mark.parametrize(
    ("plat", "machine", "cpus", "memory_gb", "processes", "threads", "accelerator"),
    [
        ("darwin", "arm64", 8, None, 7, 1, "metal"),
        ("darwin", "arm64", 16, None, 15, 1, "metal"),
        ("darwin", "arm64", 1, None, 1, 1, "metal"),
        ("darwin", "arm64", 8, 15.5, 2, 6, "metal"),
        ("darwin", "x86_64", 8, None, 8, 1, None),
        ("linux", "arm64", 8, None, 8, 1, None),
    ],
)
def test_apple_silicon_plan_bounds_processes_by_cores_and_memory(
    monkeypatch: pytest.MonkeyPatch,
    plat: str,
    machine: str,
    cpus: int,
    memory_gb: float | None,
    processes: int,
    threads: int,
    accelerator: Accelerator | None,
) -> None:
    monkeypatch.setattr(eval_resources, "_detect_accelerator", _detect_accelerator)
    monkeypatch.setattr("etude.eval.resources.sys.platform", plat)
    monkeypatch.setattr("etude.eval.resources.platform.machine", lambda: machine)
    monkeypatch.delenv("CUDA_VISIBLE_DEVICES", raising=False)
    monkeypatch.setattr("etude.eval.resources.shutil.which", lambda _: None)
    monkeypatch.setattr("etude.eval.resources.available_cpus", lambda: cpus)
    monkeypatch.setattr("etude.eval.resources.memory_bytes", lambda: 16 * 1024**3)
    loader = Agents(load=load, memory_gb=memory_gb).plain(None)
    plan = plan_execution(64, loader, checkpoints=True)
    assert (plan.processes, plan.threads, plan.inference) == (
        processes,
        threads,
        accelerator or "no accelerator detected",
    )
    held = int(memory_gb * 1024**3) if memory_gb is not None else 8 * 1024**3
    assert plan.checkpoint_memory == held


@pytest.mark.parametrize(
    ("detected", "devices", "inference"),
    [
        ("metal", ("cuda",), "loader does not declare metal"),
        ("metal", ("metal",), "metal"),
        ("cuda", ("metal",), "loader does not declare cuda"),
        ("cuda", ("cuda",), "cuda"),
        ("no accelerator detected", ("cuda",), "no accelerator detected"),
        ("no accelerator detected", ("metal",), "no accelerator detected"),
    ],
)
def test_agent_devices_share_only_on_declared_accelerators(
    monkeypatch: pytest.MonkeyPatch,
    detected: Inference,
    devices: tuple[Device, ...],
    inference: Inference,
) -> None:
    monkeypatch.setattr(eval_resources, "_detect_accelerator", lambda: detected)
    loader = Agents(load=load, devices=devices).plain(None)
    assert plan_execution(1, loader, checkpoints=True).inference == inference


def test_probe_skipped_without_checkpoint_loading_or_accelerator(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def fail_probe() -> NoReturn:
        raise AssertionError("GPU probe should not run")

    monkeypatch.setattr(eval_resources, "_detect_accelerator", fail_probe)
    monkeypatch.setattr("etude.eval.resources.available_cpus", lambda: 8)
    monkeypatch.setattr("etude.eval.resources.memory_bytes", lambda: 16 * 1024**3)
    for loader, checkpoints, reason in (
        (AgentLoader(), True, "no loader"),
        (Agents(load=load).plain(None), False, "no checkpoints"),
    ):
        plan = plan_execution(8, loader, checkpoints=checkpoints)
        assert (plan.inference, plan.processes, plan.checkpoint_memory) == (
            reason,
            8,
            0,
        )
    loader = Agents(load=load, devices=("cpu",)).plain(None)
    cpu = plan_execution(8, loader, checkpoints=True)
    assert (cpu.inference, cpu.processes, cpu.threads) == ("cpu-only loader", 8, 1)


@pytest.mark.parametrize("cached", [False, True])
@pytest.mark.parametrize("failed", [False, True])
def test_temporary_files_work_after_game_scratch_is_removed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, cached: bool, failed: bool
) -> None:
    monkeypatch.setenv("TMPDIR", str(tmp_path))
    monkeypatch.setenv("ETUDE_SCRATCH_DIR", "parent scratch")
    monkeypatch.setenv("ETUDE_AGENTS_DIR", "parent artifacts")
    monkeypatch.setattr(tempfile, "tempdir", str(tmp_path) if cached else None)
    with pytest.raises(RuntimeError, match="game failed") if failed else nullcontext():
        with resources(tmp_path / "artifacts") as owned:
            scratch = owned.scratch
            with tempfile.TemporaryDirectory() as during:
                assert Path(during).parent == tmp_path
            assert os.environ["ETUDE_SCRATCH_DIR"] == "parent scratch"
            assert os.environ["ETUDE_AGENTS_DIR"] == "parent artifacts"
            if failed:
                raise RuntimeError("game failed")
    assert not scratch.exists()
    with tempfile.TemporaryDirectory() as after:
        assert Path(after).parent == tmp_path
        assert Path(after).is_dir()


@pytest.mark.parametrize(
    ("device", "cpus", "memory_gb", "expected_processes"),
    [
        ("cuda", 1, None, 1),
        ("cuda", 4, None, 3),
        ("cuda", 4, 1.75, 1),
        ("cuda", 8, None, 3),
        ("metal", 3, None, 2),
    ],
)
def test_group_execution_respects_declared_agent_memory(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capfd: pytest.CaptureFixture[str],
    cpus: int,
    memory_gb: float | None,
    expected_processes: int,
    device: Accelerator,
) -> None:
    monkeypatch.setattr(eval_resources, "_detect_accelerator", lambda: device)
    measurements = iter([cpus])
    monkeypatch.setattr("etude.eval.resources.available_cpus", lambda: next(measurements))
    monkeypatch.setattr("etude.eval.resources.memory_bytes", lambda: 2 * 1024**3)
    outstanding: list[int] = []

    def count_processes(
        handles: Sequence[Connection | int], timeout: float | None = None
    ) -> list[object]:
        # Each live game process contributes pipe + sentinel; agent contributes sentinel.
        outstanding.append((len(handles) - 1) // 2)
        return list(wait(handles, timeout=timeout))

    monkeypatch.setattr("etude.eval.run.wait", count_processes)
    agents = Agents(load=load_checkpoint, memory_gb=memory_gb)
    selected = group(*(job(name, agents) for name in ("one", "two", "three")))
    assert [result.played for result in hold_group(selected, directory=tmp_path)] == [1, 1, 1]
    assert max(outstanding) == expected_processes
    expected_threads = max(1, cpus - expected_processes)
    assert (
        f"shared inference for one, two, three ({device}); "
        f"{expected_processes} game {'process' if expected_processes == 1 else 'processes'}, "
        "play (up to 1 matches/process); "
        f"{expected_threads} inference {'thread' if expected_threads == 1 else 'threads'}"
        in capfd.readouterr().err
    )
    batches = json.loads((tmp_path / "grouped/artifacts/agents/batches.json").read_bytes())
    assert sum(batch["loads"] for batch in batches) == 2
    budgets = json.loads((tmp_path / "grouped/artifacts/agents/threads.json").read_text())
    assert set(budgets.values()) == {str(expected_threads)}
    for spec in selected.evaluations:
        found = played(
            spec.definition,
            experiment="grouped",
            enter=spec.tournament.entrants,
            directory=tmp_path,
        )
        assert len(found.delivered) == 1 and not found.new and not found.failed


def test_agent_device_declarations_validate_and_round_trip() -> None:
    loader = Agents(load=load).plain(None)
    for model, load_function in ((Agents, load), (AgentLoader, loader.load)):
        for invalid in ([], ["mps"], "cuda", None):
            with pytest.raises(ValidationError):
                model.model_validate({"load": load_function, "devices": invalid})
        with pytest.raises(ValidationError) as misspelled:
            model.model_validate({"load": load_function, "devices": ["mps"]})
        assert misspelled.value.error_count() == 1
        assert "'cuda', 'metal' or 'cpu'" in str(misspelled.value)
        refusal = LauncherError if model is Agents else ValidationError
        with pytest.raises(refusal, match="devices requires a checkpoint loader"):
            model.model_validate({"devices": ["cuda", "metal"]})
    for unused in ({"max_batch": 8}, {"memory_gb": 1.0}):
        with pytest.raises(LauncherError, match="requires a checkpoint loader") as refused:
            Agents.model_validate(unused)
        assert refused.value.fix == "Agents(load=load)"

    declaration = Agents(load=load, devices=("metal", "cpu", "cuda", "metal"))
    assert declaration.devices == ("cuda", "metal")
    record = declaration.plain(None)
    mixed = record.model_dump() | {"devices": ("cpu", "metal", "cuda")}
    assert AgentLoader.model_validate(mixed) == record
    assert AgentLoader.model_validate_json(record.model_dump_json()) == record

    released = loader.model_dump_json(exclude={"devices"})
    assert AgentLoader.model_validate_json(released).devices == ("cuda", "metal")
    empty = Agents().plain(None)
    assert AgentLoader.model_validate_json(empty.model_dump_json()) == empty


def test_agent_devices_control_grouping_and_execution(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capfd: pytest.CaptureFixture[str],
) -> None:
    state = ExperimentState(experiment="grouped")
    auto_job = job("auto", Agents(load=load))
    auto_peer = job("auto_peer", Agents(load=load, devices=("metal", "cpu", "cuda", "metal")))
    direct_job = job("direct", Agents(load=load, devices=("cpu",)))
    tuned = Agents(load=load, devices=("cpu",), memory_gb=1.0)
    tuned_job = job("tuned", tuned)
    tuned_peer = job("tuned_peer", tuned)
    metal_job = job("metal", Agents(load=load, devices=("metal",)))

    def group_key(item: EvalJob) -> str:
        lowered = item.lower(state)
        return _group_key(lowered, evaluation_group(lowered).evaluations[0])

    assert group_key(auto_job) == group_key(auto_peer)
    assert group_key(tuned_job) == group_key(tuned_peer)
    assert len({group_key(j) for j in (auto_job, direct_job, tuned_job, metal_job)}) == 4

    monkeypatch.setattr("etude.eval.resources.available_cpus", lambda: 2)
    monkeypatch.setattr("etude.eval.resources.memory_bytes", lambda: 16 * 1024**3)
    monkeypatch.setattr(eval_resources, "_detect_accelerator", lambda: "metal")
    with pytest.raises(EtudeError, match="incompatible_eval_agents"):
        hold_group(group(auto_job, direct_job), directory=tmp_path / "incompatible")
    direct_dir = tmp_path / "direct"
    assert [
        result.played for result in hold_group(group(tuned_job, tuned_peer), directory=direct_dir)
    ] == [1, 1]
    assert (
        "etude: agents: direct inference for tuned, tuned_peer (cpu-only loader); "
        "2 game processes, play (up to 1 matches/process); 1 inference thread each"
        in capfd.readouterr().err
    )
    assert not (direct_dir / "grouped/artifacts/agents/batches.json").exists()


def test_released_queued_evaluation_discards_workers_and_max_delay() -> None:
    spec = evaluation_group(job("old", None)).evaluations[0]
    text = {
        "tournament": spec.definition.model_dump(mode="json"),
        "experiment": spec.experiment,
        "play": spec.play.model_dump(mode="json"),
        "entrants": [player.model_dump(mode="json") for player in spec.tournament.entrants],
        "workers": 28,
        "agents": {"max_batch": 16, "max_delay_seconds": 0.005},
    }
    restored = EvalGroup.model_validate(text).evaluations[0]
    assert restored.definition == spec.definition
    assert restored.matches == spec.matches
    assert restored.agents.max_batch == 16
    # 0.4.7 Evaluation JSON carrying max_delay_seconds also decodes cleanly.
    v047 = {
        **spec.model_dump(mode="json"),
        "agents": {**spec.agents.model_dump(mode="json"), "max_delay_seconds": 0.005},
    }
    assert Evaluation.model_validate(v047) == spec


def echo(checkpoint: CheckpointRef) -> ModelForward:
    def forward(inputs: list[object]) -> list[object]:
        return inputs

    return forward


def test_batch_merges_rows_up_to_max_batch_and_runs_oversized_alone() -> None:
    first_game, first_agent = socket.socketpair()
    second_game, second_agent = socket.socketpair()
    player = checkpoint("one")
    batches = _Batches(echo, 4, 1024)
    with first_game, first_agent, second_game, second_agent:
        batches.add(first_agent, [CheckpointRequest(1, player.checkpoint, [("a", "b")], 2)])
        batches.add(
            second_agent,
            [
                CheckpointRequest(2, player.checkpoint, [("c", "d")], 2),
                CheckpointRequest(3, player.checkpoint, ["e"], 1),
            ],
        )
        first = batches.flush()
        assert decode_answer(recv_frame(first_game)) == Answer(
            1, player.checkpoint.key, [("a", "b")]
        )
        assert decode_answer(recv_frame(second_game)) == Answer(
            2, player.checkpoint.key, [("c", "d")]
        )
        assert [b.rows for b in first] == [4]
        assert [b.requests for b in first] == [2]
        assert batches.loads == 1
        second = batches.flush()
        assert decode_answer(recv_frame(second_game)) == Answer(3, player.checkpoint.key, ["e"])
        assert [b.rows for b in second] == [1]
        # A single pre-collated call above max_batch runs alone and reports real rows.
        batches.add(first_agent, [CheckpointRequest(4, player.checkpoint, ["big"], 6)])
        oversized = batches.flush()
        assert decode_answer(recv_frame(first_game)) == Answer(4, player.checkpoint.key, ["big"])
        assert [b.rows for b in oversized] == [6]


def test_oversized_game_request_uses_bounded_forwards_and_one_ordered_reply() -> None:
    game, agent = socket.socketpair()
    player = checkpoint("one")
    batches = _Batches(echo, 2, 1024)
    inputs: list[object] = [1, 2, 3, 4, 5]
    with game, agent:
        batches.add(
            agent,
            [CheckpointRequest(1, player.checkpoint, inputs, len(inputs))],
            receive_seconds=0.2,
        )
        observed = batches.flush(queue_wait_seconds=0.3)
        assert decode_answer(recv_frame(game)) == Answer(1, player.checkpoint.key, inputs)
        assert not wait([game], timeout=0)
        assert [(batch.rows, batch.forward_calls) for batch in observed] == [
            (2, 1),
            (2, 1),
            (1, 1),
        ]
        assert [
            (batch.requests, batch.receive_seconds, batch.queue_wait_seconds) for batch in observed
        ] == [(1, 0.2, 0.3), (0, 0.0, 0.0), (0, 0.0, 0.0)]
        assert all(batch.encode_seconds == batch.send_seconds == 0.0 for batch in observed[1:])
        assert batches.loads == 1


def test_lru_charges_checkpoint_bytes_and_keeps_players_with_waiting_inputs() -> None:
    players = [
        checkpoint_player(
            CheckpointRef(
                address=f"{name}/checkpoints/model",
                artifact=ArtifactRef(uri=f"file:///unused/{name}", sha256="0" * 64, size_bytes=1),
            )
        )
        for name in ("a", "b", "c")
    ]
    a, b, c = players
    batches = _Batches(echo, 1, 2)
    parent, child = socket.socketpair()
    try:
        for index, player in enumerate((a, b), start=1):
            batches.add(child, [CheckpointRequest(index, player.checkpoint, [player.name], 1)])
            batches.flush()
            assert decode_answer(recv_frame(parent)) == Answer(
                index, player.checkpoint.key, [player.name]
            )
        # While a still has waiting rows in pending, loading c evicts b instead of a.
        batches.add(child, [CheckpointRequest(3, c.checkpoint, ["c"], 1)])
        batches.add(child, [CheckpointRequest(4, a.checkpoint, ["a"], 1)])
        batches.flush()
        assert decode_answer(recv_frame(parent)) == Answer(3, c.checkpoint.key, ["c"])
        assert decode_answer(recv_frame(parent)) == Answer(4, a.checkpoint.key, ["a"])
        assert batches.loads == 3
        batches.add(child, [CheckpointRequest(5, b.checkpoint, ["b"], 1)])
        batches.flush()
        assert decode_answer(recv_frame(parent)) == Answer(5, b.checkpoint.key, ["b"])
        assert batches.loads == 4  # b was evicted to make room for c.
    finally:
        parent.close()
        child.close()


def wrong_answers(checkpoint: CheckpointRef) -> ModelForward:
    def forward(inputs: list[object]) -> list[object]:
        return []

    return forward


def unpicklable_answers(checkpoint: CheckpointRef) -> ModelForward:
    def forward(inputs: list[object]) -> list[object]:
        return [lambda: None for _ in inputs]

    return forward


@pytest.mark.parametrize("loader", [wrong_answers, unpicklable_answers])
def test_bad_batch_answers_fail_all_asking_tournaments(
    tmp_path: Path, loader: Callable[[CheckpointRef], ModelForward]
) -> None:
    agents = Agents(load=loader)
    selected = group(job("one", agents), job("two", agents))
    with pytest.raises(EtudeError, match="match_failed"):
        hold_group(selected, directory=tmp_path)
    reports = _game_reports(tmp_path / "grouped/artifacts/agents")
    assert len(reports) == 2
    assert [r.requests for r in reports] == [1, 1]
    assert [r.answers for r in reports] == [1, 1]
    db = statsdb("grouped", tmp_path)
    try:
        assert db.sql("select state, retry from matches").fetchall() == [("failed", False)] * 2
        assert db.sql("select state from runs").fetchall() == [("failed",)] * 2
    finally:
        db.close()


def restore_unreadable_value() -> NoReturn:
    raise ModuleNotFoundError("fixture value is unavailable")


class UnreadableValue:
    def __reduce__(self) -> tuple[Callable[[], NoReturn], tuple[()]]:
        return restore_unreadable_value, ()


class UnencodableValue:
    def __reduce__(self) -> NoReturn:
        raise RetryRequested("fixture value cannot be encoded")


def wire_failures(checkpoint: CheckpointRef) -> ModelForward:
    def forward(inputs: list[object]) -> list[object]:
        return [
            UnencodableValue()
            if row == "encode_output"
            else UnreadableValue()
            if row == "decode_output"
            else row
            for row in inputs
        ]

    return forward


async def sends_bad_payload(match: Match[Config], agents: Sequence[Forward]) -> Tables:
    stage = match.config["lane"]
    value: object = stage
    if stage == "encode_input":
        value = UnencodableValue()
    elif stage == "decode_input":
        value = UnreadableValue()
    bad, good = await asyncio.gather(agents[0]([value]), agents[1]([7]), return_exceptions=True)
    assert good == [7]
    assert await agents[0]([8]) == [8]
    assert isinstance(bad, ForwardError)
    assert bad.checkpoint == match.players[0].name
    raise bad


@pytest.mark.parametrize(
    ("stage", "operation", "answers"),
    [
        ("encode_input", "encode inputs", 2),
        ("decode_input", "decode inputs", 3),
        ("encode_output", "encode outputs", 3),
        ("decode_output", "decode outputs", 3),
    ],
)
def test_bad_wire_payload_fails_only_its_request(
    tmp_path: Path, stage: str, operation: str, answers: int
) -> None:
    agents = Agents(load=wire_failures)
    selected = group(job(stage, agents, sends_bad_payload), job("healthy", agents))
    broken, healthy = [spec.address.split("/")[-1] for spec in selected.evaluations]
    with pytest.raises(EtudeError, match=f"could not {operation}"):
        hold_group(selected, directory=tmp_path)
    reports = {r.tournament: r for r in _game_reports(tmp_path / "grouped/artifacts/agents")}
    assert (reports[stage].requests, reports[stage].answers) == (2, answers)
    db = statsdb("grouped", tmp_path)
    try:
        assert set(db.sql("select run, state, retry from matches").fetchall()) == {
            (broken, "failed", False),
            (healthy, "done", False),
        }
        assert db.sql("select distinct run from scores").fetchall() == [(healthy,)]
    finally:
        db.close()


def test_unencodable_output_preserves_the_other_reply_in_a_merged_forward() -> None:
    checkpoint_ref = checkpoint("one").checkpoint
    batches = _Batches(wire_failures, 2, 1024)
    game, agent = socket.socketpair()
    with game, agent:
        batches.add(
            agent,
            [
                CheckpointRequest(1, checkpoint_ref, ["encode_output"], 1),
                CheckpointRequest(2, checkpoint_ref, [7], 1),
            ],
        )
        [batch] = batches.flush()
        assert (batch.rows, batch.requests, batch.forward_calls) == (2, 2, 1)
        bad = decode_answer(recv_frame(game))
        assert (bad.id, bad.checkpoint) == (1, checkpoint_ref.key)
        assert isinstance(bad.result, ForwardError)
        assert bad.result.checkpoint == checkpoint_ref.key
        assert decode_answer(recv_frame(game)) == Answer(2, checkpoint_ref.key, [7])


@pytest.mark.parametrize("truncated", [False, True])
def test_agent_disconnection_retries_unanswered_requests(truncated: bool) -> None:
    async def exchange() -> None:
        checkpoint_ref = checkpoint("one").checkpoint
        game, peer = socket.socketpair()
        with game, peer:
            reader, writer = await asyncio.open_connection(sock=game)
            client = AgentClient(reader, writer)
            try:
                futures = client.send_batch([(checkpoint_ref, [1], 1), (checkpoint_ref, [2], 1)])
                if truncated:
                    header, body = encode_answer(Answer(1, checkpoint_ref.key, [1]))
                    send_frame(peer, header, body[:-1])
                peer.shutdown(socket.SHUT_WR)
                async with asyncio.timeout(5):
                    answers = await asyncio.gather(*futures, return_exceptions=True)
                assert all(isinstance(answer, RetryRequested) for answer in answers)
            finally:
                await client.close()
                await writer.wait_closed()

    asyncio.run(exchange())


def test_launched_group_delivers_members_then_the_next_pass_plays_nothing(
    tmp_path: Path, command_python: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = checkout(
        tmp_path / "repo",
        {
            "launched_agents.py": f"""
from etude.jobs import Agents, EvalJob, ExperimentState
from etude.eval.records import Code, RoundRobin, checkpoint_player
from etude.eval.match import environment
from etude.spec import Runtime
from tests.eval.arithmetic import load
from tests.eval.arithmetic import checkpoint
from tests.eval.arithmetic import play

def eval_jobs(state: ExperimentState) -> list[EvalJob]:
    agents = Agents(load=load, devices=("cpu",))
    return [EvalJob(tournament=RoundRobin(name=name, environment=environment("agents"),
                   configs=({{"lane": name}},), games=1),
                   enter=(checkpoint("left"), checkpoint("right")), play=play, agents=agents,
                   repo=None, runtime=Runtime(python={command_python!r}), max_hours=0.05)
            for name in ("one", "two")]
"""
        },
    )
    scheduler = client.default()
    monkeypatch.setattr(client, "_client", lambda: scheduler)
    monkeypatch.setattr(client, "standing", scheduler.standing)
    source = DirectoryStorage(default_root())
    definition = read_experiment(repo / "launched_agents.py")
    try:
        decisions = advance(definition, source=source, pool="local", mode="launch")
        assert decisions[0].launched == decisions[1].launched
        (status,) = scheduler.wait(str(decisions[0].launched), every=0.05, timeout=30)
        assert status.outcome == "succeeded", job_text(scheduler.logs(refresh=True, run=status.run))
        assert len([key for key in source.keys("") if key.endswith("tournament.json")]) == 2
        assert any("/artifacts/agents/game-" in key for key in source.keys(""))
        assert not any(key.endswith("/batches.json") for key in source.keys(""))
        log = job_text(scheduler.logs(refresh=True, run=status.run))
        assert log.count("agents: shared inference") == log.count("agents: stopped") == 0
        again = advance(definition, source=source, pool="local", mode="launch")
        assert all(d.new == 0 and d.launched is None for d in again)
        assert len(scheduler.runs(done=True)) == 1
    finally:
        for active in scheduler.runs():
            scheduler.cancel(active.id)
        scheduler.wait(every=0.05, timeout=30)


def test_game_imports_only_play_module_with_one_send_and_receive_per_decision(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    (tmp_path / "light_agent_game.py").write_text("""
import sys
from collections.abc import Sequence
from etude.eval.agents import Forward
from etude.eval.records import Match
from etude.eval.result import Tables

async def play(match: Match, agents: Sequence[Forward]) -> Tables:
    assert "tests.eval.arithmetic" not in sys.modules
    assert "etude.eval.batching" not in sys.modules
    assert await agents[0]([]) == []
    return {"scores": [{"seat": 0, "score": int(str((await agents[0]([1]))[0]))}]}
""")
    monkeypatch.syspath_prepend(str(tmp_path))
    selected = job("light", Agents(load=load), import_module("light_agent_game").play)
    (result,) = hold_group(group(selected), directory=tmp_path)
    assert result.played == 1
    artifacts = tmp_path / "grouped/artifacts/agents"
    [report] = _game_reports(artifacts)
    assert report.requests == report.answers == 1
    assert report.imports.count == 1


def test_eval_only_smoke_starts_one_agent_process(
    tmp_path: Path, capfd: pytest.CaptureFixture[str]
) -> None:
    steps: tuple[Step, ...] = ("eval",)
    result = smoke_file(Path("examples/agents.py"), steps=steps, source=DirectoryStorage(tmp_path))
    assert len(result.rest) == 2
    assert all(step.outcome == "passed" for step in result.rest)
    log = capfd.readouterr().err
    assert log.count("agents: shared inference") == log.count("agents: stopped") == 1
    assert "3 game processes" in log


async def stop_parent(match: Match, agents: Sequence[Forward]) -> Tables:
    await agents[0]([1])
    os.kill(os.getppid(), signal.SIGTERM)
    return {"scores": [{"seat": 0, "score": 1}]}


def test_sigterm_reaps_agents_and_games_and_records_retry(tmp_path: Path) -> None:
    before = {p.pid for p in active_children()}
    active = job("stop", Agents(load=load)).model_copy(update={"play": stop_parent})
    with pytest.raises(Terminated):
        hold_group(group(active), directory=tmp_path)
    assert {p.pid for p in active_children()} <= before
    found = played(active.tournament, experiment="grouped", enter=active.enter, directory=tmp_path)
    assert len(found.new) == len(found.retry) == len(found.failed) == 1
    assert isinstance(
        json.loads((tmp_path / "grouped/artifacts/agents/batches.json").read_text()), list
    )


def terminate_on_second_forward(checkpoint: CheckpointRef) -> ModelForward:
    def forward(inputs: list[object]) -> list[object]:
        if inputs == [1]:
            os.kill(os.getpid(), signal.SIGTERM)
        return inputs

    return forward


def test_agent_sigterm_keeps_completed_batches_in_valid_json(tmp_path: Path) -> None:
    panel = [Match(players=(checkpoint("one"),), config={"rounds": 2})]
    with (
        pytest.raises(RetryRequested, match="agent process"),
        evaluating(
            environment("signal"),
            experiment="signal",
            matches=panel,
            run="term",
            directory=tmp_path,
        ) as active,
    ):
        active.play(multi_round_play, agents=Agents(load=terminate_on_second_forward))
    batches = json.loads((tmp_path / "signal/term/artifacts/agents/batches.json").read_text())
    assert [batch["rows"] for batch in batches] == [1]


def test_a_failed_load_is_not_attempted_again_in_the_run() -> None:
    batches = _Batches(raises_load, 1, 10)
    parent, child = socket.socketpair()
    try:
        player = checkpoint("one")
        batches.add(child, [CheckpointRequest(1, player.checkpoint, [1], 1)])
        batches.flush()
        first = decode_answer(recv_frame(parent))
        assert isinstance(first.result, LoadFailure)
        assert "fixture loading error" in str(first.result.error)
        # If loading is attempted a second time this function would now succeed.
        batches.forwards.load = echo
        batches.add(child, [CheckpointRequest(2, player.checkpoint, [2], 1)])
        batches.flush()
        second = decode_answer(recv_frame(parent))
        assert isinstance(second.result, LoadFailure)
        assert str(second.result.error) == str(first.result.error)
        assert batches.loads == 0
    finally:
        parent.close()
        child.close()


@pytest.mark.parametrize("version", [1, 2])
def test_container_limits_include_ancestor_cpu_and_leaf_memory(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, version: int
) -> None:
    root = tmp_path / "cgroup"
    membership = tmp_path / "membership"
    if version == 2:
        (root / "tenant").mkdir(parents=True)
        (root / "tenant/cpu.max").write_text("max 100000")
        (root / "cpu.max").write_text("200000 100000")
        (root / "tenant/memory.max").write_text(str(1024**3))
        (root / "memory.max").write_text(str(2 * 1024**3))
        membership.write_text("0::/tenant\n")
    else:
        (root / "cpu/tenant").mkdir(parents=True)
        (root / "memory/tenant").mkdir(parents=True)
        (root / "cpu/cpu.cfs_quota_us").write_text("200000")
        (root / "cpu/cpu.cfs_period_us").write_text("100000")
        (root / "memory/tenant/memory.limit_in_bytes").write_text(str(1024**3))
        (root / "memory/memory.limit_in_bytes").write_text(str(2 * 1024**3))
        membership.write_text("2:cpu,cpuacct:/tenant\n3:memory:/tenant\n")

    def fixture_path(value: str) -> Path:
        return (
            root
            if value == "/sys/fs/cgroup"
            else membership
            if value == "/proc/self/cgroup"
            else Path(value)
        )

    def affinity(pid: int) -> set[int]:
        return set(range(32))

    monkeypatch.setattr("etude.eval.resources.Path", fixture_path)
    monkeypatch.setattr(os, "sched_getaffinity", affinity, raising=False)
    assert available_cpus() == 2
    assert memory_bytes() == 1024**3


async def fails_game(match: Match, agents: Sequence[Forward]) -> Tables:
    raise ValueError("fixture game error")


async def mixed_outcomes(match: Match[Config], agents: list[object]) -> Tables:
    if match.config["outcome"] == "failed":
        raise ValueError("fixture game error")
    if match.config["outcome"] == "retry":
        raise RetryRequested("fixture transient error")
    return await plain(match, list(agents))


@pytest.mark.parametrize("retry", [False, True])
def test_a_game_failure_retains_in_flight_outcomes_and_resume_skips_successes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, retry: bool
) -> None:
    monkeypatch.setattr("etude.eval.resources.available_cpus", lambda: 3)
    monkeypatch.setattr("etude.eval.resources.memory_bytes", lambda: 2 * 1024**3)
    # Keep acceptance order deterministic: failure, success, then another failure.
    monkeypatch.setattr("etude.eval.tournament.ordered", lambda matches: iter(matches))
    pipes_seen: list[object] = []

    def all_pipes(
        handles: Sequence[Connection | int], timeout: float | None = None
    ) -> list[object]:
        # Wait until every active pipe has a message so all 3 processes advance in lockstep.
        pipes: list[Connection] = [h for h in handles if isinstance(h, Connection)]
        if len(pipes) == 3 and len(pipes_seen) < 2:
            pipes_seen.append(len(pipes))
            ready: list[object] = []
            while len(ready) < len(pipes):
                for item in wait([p for p in pipes if p not in ready], timeout=timeout):
                    ready.append(item)
            return ready
        return list(wait(handles, timeout=timeout))

    monkeypatch.setattr("etude.eval.run.wait", all_pipes)
    matches = [
        Match(players=(checkpoint("one"),), config={"outcome": outcome, "index": seed}, games=1)
        for seed, outcome in enumerate(("failed", "done", "retry" if retry else "failed", "done"))
    ]
    world = environment("grouped")
    with pytest.raises(RetryRequested if retry else EtudeError):
        with evaluating(
            world, experiment="grouped", matches=matches, run="mixed", directory=tmp_path
        ) as active:
            active.play(mixed_outcomes)
    db = statsdb("grouped", tmp_path)
    try:
        records = dict(
            (key, (state, again))
            for key, state, again in db.sql("select match, state, retry from matches").fetchall()
        )
        assert records == {
            matches[0].key: ("failed", False),
            matches[1].key: ("done", False),
            matches[2].key: ("failed", retry),
            matches[3].key: ("failed", True) if retry else ("done", False),
        }
        assert db.sql("select count(*) from scores").fetchone() == (1 if retry else 2,)
        assert db.sql("select state from runs").fetchall() == [("failed",)]
    finally:
        db.close()
    with evaluating(
        world,
        experiment="grouped",
        matches=matches,
        run="mixed",
        directory=tmp_path,
        resume=True,
    ) as active:
        repaired = active.play(plain)
    assert (repaired.played, repaired.skipped) == ((3, 1) if retry else (2, 2))


def test_a_game_failure_does_not_stop_other_tournaments(tmp_path: Path) -> None:
    agents = Agents(load=load)
    bad = job("bad", agents).model_copy(update={"play": fails_game})
    with pytest.raises(EtudeError, match="match_failed"):
        hold_group(group(bad, job("good", agents)), directory=tmp_path)
    db = statsdb("grouped", tmp_path)
    try:
        assert db.sql("select count(*) from scores").fetchone() == (2,)
        assert sorted(row[0] for row in db.sql("select state from runs").fetchall()) == [
            "failed",
            "finished",
        ]
    finally:
        db.close()


@pytest.mark.parametrize("library", ["torch", "mlx"])
@pytest.mark.parametrize("with_agents", [False, True])
def test_heavy_import_warning_is_once_and_only_for_games_with_agents(
    tmp_path: Path, library: str, with_agents: bool
) -> None:
    (tmp_path / f"{library}.py").write_text("# Controlled framework fixture.\n")
    (tmp_path / "heavy_fixture_game.py").write_text(
        f"import {library}\nfrom collections.abc import Sequence\nfrom etude.eval.records import Match\n"
        "from etude.eval.agents import Forward\nfrom etude.eval.result import Tables\n"
        "async def play(match: Match" + ", agents: Sequence[Forward]" + ") -> Tables:\n"
        "    return {'scores': [{'seat': 0, 'score': 1}]}\n"
    )
    program = """
import sys
sys.path.insert(0, sys.argv[1])
from heavy_fixture_game import play
from etude.eval.match import environment
from etude.eval.records import Code, RoundRobin, checkpoint_player
from etude.jobs import Agents, EvalGroup, EvalJob, evaluation_group, hold_group, ExperimentState
from tests.eval.arithmetic import load
from tests.eval.arithmetic import checkpoint
import etude.eval.resources
etude.eval.resources._detect_accelerator = lambda: "cuda"
agents = Agents(load=load) if sys.argv[2] == "True" else Agents()
jobs = [EvalJob(tournament=RoundRobin(name=name, environment=environment("heavy"), configs=({},), games=1),
               enter=(checkpoint("one"), checkpoint("two")), play=play,
               agents=agents or Agents(), repo=None, max_hours=0.1) for name in ("first", "second")]
hold_group(EvalGroup(evaluations=tuple(evaluation_group(job.lower(ExperimentState(experiment="heavy"))).evaluations[0] for job in jobs)),
           directory=sys.argv[1])
"""
    result = subprocess.run(
        [sys.executable, "-c", program, str(tmp_path), str(with_agents)],
        capture_output=True,
        text=True,
        check=False,
        timeout=15,
    )
    assert result.returncode == 0, result.stderr
    assert result.stderr.count(f"game module heavy_fixture_game: imported {library}") == int(
        with_agents
    )
    if with_agents:
        assert "move the import to load's module" in result.stderr
    reports = [
        GameReport.model_validate_json(path.read_bytes())
        for path in (tmp_path / "heavy/artifacts/agents").glob("game-*.json")
    ]
    assert reports
    for report in reports:
        assert report.imports.file == tmp_path / "heavy_fixture_game.py"
        assert report.imports.line == 1


def build_loader_fixture(player: object, leaves: Mapping[str, Forward]) -> object:
    return player if isinstance(player, Code) else next(iter(leaves.values()))


@pytest.mark.parametrize(
    ("shared_agents", "mode"),
    [(False, "error"), (True, "error"), (True, "retry"), (True, "exit")],
    indirect=["shared_agents"],
)
def test_loader_import_failure_preserves_pending_matches(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    mode: str,
    request: pytest.FixtureRequest,
) -> None:
    outputs = tmp_path / "outputs"
    outputs.mkdir()
    monkeypatch.setenv("ETUDE_OUTPUT_DIR", str(outputs))
    monkeypatch.setenv("ETUDE_FIXTURE_TOKEN", "synthetic-fixture-credential")
    shared = request.node.callspec.params["shared_agents"]
    module = f"bad_agent_import_fixture_{shared}_{mode}"
    failure = {
        "error": "raise RuntimeError('fixture loader import: ' + os.environ['ETUDE_FIXTURE_TOKEN'])",
        "retry": "raise RetryRequested('fixture loader import')",
        "exit": "os._exit(3)",
    }[mode]
    (tmp_path / f"{module}.py").write_text(
        "import os\n"
        "from multiprocessing import parent_process\n"
        "from etude.checkpoints import CheckpointRef\n"
        "from etude.errors import RetryRequested\n"
        "from etude.eval.agents import ModelForward\n"
        "if parent_process() is not None:\n"
        f"    {failure}\n"
        "def load(checkpoint: CheckpointRef) -> ModelForward:\n"
        "    raise AssertionError('the agent should fail before loading')\n"
    )
    monkeypatch.syspath_prepend(str(tmp_path))
    agents = Agents(load=import_module(module).load, build=build_loader_fixture)
    selected = job("startup", agents)
    jobs = [selected]
    if mode == "error":
        jobs.append(
            EvalJob(
                tournament=tournament("code-only"),
                enter=(Code(name="one"), Code(name="two")),
                play=plain,
                agents=agents,
                max_hours=0.1,
            )
        )
    retry = mode != "error"
    with pytest.raises(
        RetryRequested if retry else EtudeError,
        match="during startup" if mode == "exit" else "fixture loader import",
    ) as caught:
        hold_group(group(*jobs), directory=tmp_path)
    if not retry:
        assert isinstance(caught.value, EtudeError)
        assert caught.value.code == "eval_startup_failed"
        assert "fixture loader import: [redacted]" in str(caught.value)
        if shared:
            assert str(caught.value.__cause__).startswith("RuntimeError: fixture loader import")
    assert json.loads((outputs / "etude-result.json").read_text())["tally"]["failed"] == int(retry)
    found = played(
        selected.tournament, experiment="grouped", enter=selected.enter, directory=tmp_path
    )
    assert len(found.new) == 1
    assert len(found.retry) == len(found.failed) == int(retry)
    if mode == "error":
        sibling = jobs[1]
        kept = played(
            sibling.tournament, experiment="grouped", enter=sibling.enter, directory=tmp_path
        )
        assert len(kept.delivered) == 1 and not kept.failed
    assert hold_group(group(job("startup", Agents(load=load))), directory=tmp_path)[0].played == 1


@pytest.mark.parametrize(
    ("streaming", "during_import"),
    [(False, True), (True, True), (True, False)],
    ids=["play-import", "play-many-import", "play-many-setup"],
)
def test_game_startup_failure_fails_its_tournament_and_leaves_siblings_running(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, streaming: bool, during_import: bool
) -> None:
    monkeypatch.setattr(eval_resources, "available_cpus", lambda: 1)
    monkeypatch.setenv("ETUDE_FAIL_FIXTURE_GAME_STARTUP", "1")
    callback = "play_many" if streaming else "play"
    module = f"bad_game_startup_fixture_{callback}_{during_import}"
    reject = (
        "if parent_process() is not None and os.getenv('ETUDE_FAIL_FIXTURE_GAME_STARTUP'):\n"
        "    raise RuntimeError('fixture game startup failed')\n"
    )
    parameters = "matches" if streaming else "match, agents"
    (tmp_path / f"{module}.py").write_text(
        "import os\n"
        "from multiprocessing import parent_process\n"
        + (reject if during_import else "")
        + f"async def {callback}({parameters}):\n"
        + ("" if during_import else "".join(f"    {line}\n" for line in reject.splitlines()))
        + (
            "    while taken := await matches.take(1):\n"
            "        for match, _ in taken:\n"
            "            yield match, {'scores': [{'seat': 0, 'score': 7}]}\n"
            if streaming
            else "    return {'scores': [{'seat': 0, 'score': 7}]}\n"
        )
    )
    monkeypatch.syspath_prepend(str(tmp_path))
    game = getattr(import_module(module), callback)
    selected = group(
        EvalJob(
            tournament=tournament("broken"),
            enter=(Code(name="one"), Code(name="two")),
            play_many=game if streaming else None,
            play=None if streaming else game,
            max_hours=0.1,
        ),
        job("healthy", None),
    )
    broken, healthy = [spec.address.split("/")[-1] for spec in selected.evaluations]
    with pytest.raises(EtudeError, match="fixture game startup failed") as caught:
        hold_group(selected, directory=tmp_path)
    assert caught.value.code == "eval_startup_failed"
    db = statsdb("grouped", tmp_path)
    try:
        assert set(db.sql("select run, state from runs").fetchall()) == {
            (broken, "failed"),
            (healthy, "finished"),
        }
        assert db.sql("select run, state, retry from matches").fetchall() == [
            (healthy, "done", False)
        ]
        assert db.sql("select distinct run from scores").fetchall() == [(healthy,)]
    finally:
        db.close()

    monkeypatch.delenv("ETUDE_FAIL_FIXTURE_GAME_STARTUP")
    repaired, sibling = hold_group(selected, directory=tmp_path)
    assert (repaired.played, repaired.skipped) == (1, 0)
    assert (sibling.played, sibling.skipped) == (0, 1)


async def catches_agent_error(match: Match, agents: Sequence[Forward]) -> Tables:
    try:
        await agents[0]([1])
    except ForwardError as error:
        assert error.checkpoint == match.players[0].name
    return {"scores": [{"seat": 0, "score": 99}]}


class RaisingForward:
    def __init__(self, error: Exception) -> None:
        self.error = error

    def __call__(self, inputs: list[object]) -> list[object]:
        raise self.error


def raises_forward(checkpoint: CheckpointRef) -> ModelForward:
    return RaisingForward(ValueError("fixture acting error"))


def retry_forward(checkpoint: CheckpointRef) -> ModelForward:
    return RaisingForward(RetryRequested("fixture transient forward error"))


async def interrupted_after_forward_error(
    match: Match[Config], agents: Sequence[Forward]
) -> Tables:
    try:
        await agents[0]([1])
    except ForwardError:
        if match.config["lane"] == "cancel":
            raise asyncio.CancelledError from None
        # Expire only this child's deadline, before its next await.
        os.environ["ETUDE_DEADLINE"] = "2000-01-01T00:00:00+00:00"
    else:
        raise AssertionError("fixture forward should fail")
    return await play(match, agents)


@pytest.mark.parametrize("shared_agents", [False, True], indirect=True)
@pytest.mark.parametrize(
    ("lane", "error"),
    [
        ("deadline", "agent response exceeded the evaluation deadline"),
        ("cancel", "game task was cancelled"),
    ],
)
def test_interruption_after_caught_forward_error_is_retryable(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, lane: str, error: str
) -> None:
    monkeypatch.setattr(eval_resources, "available_cpus", lambda: 1)
    selected = job(lane, Agents(load=raises_forward)).model_copy(
        update={"play": interrupted_after_forward_error}
    )
    with pytest.raises(RetryRequested, match=error):
        hold_group(group(selected), directory=tmp_path)
    db = statsdb("grouped", tmp_path)
    try:
        assert db.sql("select state, retry from matches").fetchall() == [("failed", True)]
    finally:
        db.close()


def retry_load(checkpoint: CheckpointRef) -> ModelForward:
    raise RetryRequested("fixture transient loading error")


async def catches_inference_retry(match: Match[Config], agents: Sequence[object]) -> Tables:
    deadline = os.environ.get("ETUDE_DEADLINE")
    if match.config.get("expire"):
        os.environ["ETUDE_DEADLINE"] = "2000-01-01T00:00:00+00:00"
    try:
        await cast(Forward, agents[0])([1])
    except Exception as error:
        assert isinstance(error, RetryRequested)
    else:
        raise AssertionError("fixture forward should request retry")
    finally:
        if deadline is None:
            os.environ.pop("ETUDE_DEADLINE", None)
        else:
            os.environ["ETUDE_DEADLINE"] = deadline
    return await plain(match, list(agents))


async def stream_catching_inference_retry(
    matches: MatchStream[Config],
) -> AsyncIterator[tuple[Match, Tables]]:
    while taken := await matches.take(1):
        match, agents = taken[0]
        tables = await catches_inference_retry(match, agents)
        if match.config.get("yield"):
            yield match, tables


@pytest.mark.parametrize("shared_agents", [False, True], indirect=True)
@pytest.mark.parametrize("mode", ["play", "outcome", "done"])
@pytest.mark.parametrize(
    ("loader", "error"),
    [(echo, "agent response exceeded"), (retry_forward, "fixture transient forward error")],
)
def test_caught_inference_retry_prevents_fallback_outcomes(
    tmp_path: Path,
    mode: str,
    loader: Callable[[CheckpointRef], ModelForward],
    error: str,
) -> None:
    panel = [
        Match(
            players=(checkpoint("one"),),
            config={"expire": loader is echo, "yield": mode == "outcome"},
        )
    ]
    with (
        pytest.raises(RetryRequested, match=error),
        evaluating(
            environment("inference-retry"),
            experiment="inference-retry",
            matches=panel,
            run="caught",
            directory=tmp_path,
        ) as active,
    ):
        if mode == "play":
            active.play(catches_inference_retry, agents=Agents(load=loader))
        else:
            active.play_many(stream_catching_inference_retry, agents=Agents(load=loader))
    with statsdb("inference-retry", tmp_path) as db:
        assert db.sql("select state, retry from matches").fetchall() == [("failed", True)]
        assert "scores" not in {row[0] for row in db.sql("show tables").fetchall()}


def disconnect_after_request(
    address: str,
    load: Function,
    checkout: str | None,
    max_batch: int,
    memory: int,
    threads: int,
    control: Connection,
    resources: Resources,
) -> None:
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as listener:
        listener.bind(address)
        listener.listen(1)
        control.send(None)
        peer, _ = listener.accept()
        with peer:
            recv_frame(peer)
        # Keep the process alive so the game must report the lost connection.
        control.recv()


def test_caught_agent_disconnect_prevents_fallback_outcomes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr("etude.eval.agents._run", disconnect_after_request)
    with pytest.raises(RetryRequested, match="agent process exited before answering"):
        hold_group(
            group(job("disconnected", Agents(load=echo), catches_inference_retry)),
            directory=tmp_path,
        )
    with statsdb("grouped", tmp_path) as db:
        assert db.sql("select state, retry from matches").fetchall() == [("failed", True)]
        assert "scores" not in {row[0] for row in db.sql("show tables").fetchall()}


@pytest.mark.parametrize(
    ("loader", "retry"),
    [
        (raises_load, False),
        (raises_forward, False),
        (wrong_answers, False),
        (retry_load, True),
        (retry_forward, True),
    ],
)
@pytest.mark.parametrize("shared_agents", [False, True], indirect=True)
def test_caught_agent_errors_fail_matches_without_publishing_returned_rows(
    tmp_path: Path, loader: Callable[[CheckpointRef], ModelForward], retry: bool
) -> None:
    agents = Agents(load=loader)
    jobs = [
        job(name, agents).model_copy(update={"play": catches_agent_error})
        for name in ("one", "two")
    ]
    with pytest.raises(RetryRequested if retry else EtudeError):
        hold_group(group(*jobs), directory=tmp_path)
    for active in jobs:
        found = played(
            active.tournament, experiment="grouped", enter=active.enter, directory=tmp_path
        )
        assert len(found.failed) == 1 and not found.delivered
        assert len(found.retry) == int(retry)
    db = statsdb("grouped", tmp_path)
    try:
        assert db.sql("select state from runs").fetchall() == [("failed",)] * 2
        assert db.sql("select state, retry from matches").fetchall() == [("failed", retry)] * 2
        assert "scores" not in {row[0] for row in db.sql("show tables").fetchall()}
    finally:
        db.close()


def selective_load(checkpoint: CheckpointRef) -> ModelForward:
    if str(checkpoint.key) == "broken":
        raise ValueError("fixture broken player")
    return load(checkpoint)


def selective_retry_load(checkpoint: CheckpointRef) -> ModelForward:
    if str(checkpoint.key) == "broken":
        raise RetryRequested("fixture player unavailable")
    return load(checkpoint)


async def asks_or_returns(match: Match[dict[str, str]], agents: Sequence[Forward]) -> Tables:
    # The second tournament never asks for an agent, even when it seats the broken player.
    if match.config["lane"] == "two":
        return await plain(match, list(agents))
    try:
        return await play(match, agents)
    except Exception:
        return await plain(match, list(agents))


@pytest.mark.parametrize("retry", [False, True])
@pytest.mark.parametrize("in_flight", [False, True])
@pytest.mark.parametrize("shared_agents", [False, True], indirect=True)
def test_loader_failure_reaches_undispatched_matches_across_tournaments(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, retry: bool, in_flight: bool
) -> None:
    monkeypatch.setattr("etude.eval.resources.available_cpus", lambda: 4 if in_flight else 1)
    monkeypatch.setattr("etude.eval.resources.memory_bytes", lambda: 2 * 1024**3)
    agents = Agents(
        load=selective_retry_load if retry else selective_load, max_batch=4 if in_flight else 1
    )
    jobs = [
        job(name, agents).model_copy(
            update={
                "enter": (checkpoint("broken"), checkpoint("left"), checkpoint("right")),
                "play": catches_agent_error if in_flight else asks_or_returns,
            }
        )
        for name in ("one", "two")
    ]
    selected = group(*jobs)
    # Attempt the broken leaf before a no-forward game can deliver success.
    # The separate earlier-delivery test pins the opposite ordering.
    selected = selected.model_copy(
        update={
            "evaluations": tuple(
                spec.model_copy(
                    update={
                        "matches": tuple(
                            sorted(
                                spec.matches,
                                key=lambda match: (
                                    {p.name for p in match.players} != {"broken", "right"}
                                ),
                            )
                        )
                    }
                )
                for spec in selected.evaluations
            )
        }
    )
    with pytest.raises(RetryRequested if retry else EtudeError):
        hold_group(selected, directory=tmp_path)
    for active in jobs:
        found = played(
            active.tournament, experiment="grouped", enter=active.enter, directory=tmp_path
        )
        if retry:
            # A healthy match can finish before a peer's retry reaches the parent.
            assert len(found.failed) + len(found.delivered) == 3
            assert len(found.retry) == len(found.new) == len(found.failed) >= 2
            assert all(
                all(p.name != "broken" for p in delivery.match.players)
                for delivery in found.delivered
            )
        else:
            assert len(found.failed) == 2
            assert len(found.delivered) == 1
            assert not found.retry and not found.new
            assert all(any(p.name == "broken" for p in m.players) for m in found.failed)
    db = statsdb("grouped", tmp_path)
    try:
        assert db.sql("select state from runs").fetchall() == [("failed",)] * 2
        failures = db.sql("select retry, error from matches where state = 'failed'").fetchall()
        assert len(failures) >= 4
        assert all(flag == retry and "fixture" in error for flag, error in failures)
        assert db.sql("select count(*) from matches where state = 'done'").fetchone() == (
            6 - len(failures),
        )
    finally:
        db.close()


async def returns_before_loading(match: Match, agents: Sequence[Forward]) -> Tables:
    if any(player.name == "left" for player in match.players):
        return await plain(match, list(agents))
    return await play(match, agents)


@pytest.mark.parametrize("shared_agents", [False, True], indirect=True)
def test_loader_failure_preserves_previously_delivered_matches(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr("etude.eval.resources.available_cpus", lambda: 1)
    monkeypatch.setattr("etude.eval.resources.memory_bytes", lambda: 2 * 1024**3)
    agents = Agents(load=selective_load, max_batch=1)
    active = job("one", agents).model_copy(
        update={
            "enter": (checkpoint("broken"), checkpoint("left"), checkpoint("right")),
            "play": returns_before_loading,
        }
    )
    selected = group(active)
    matches = played(
        active.tournament, experiment="grouped", enter=active.enter, directory=tmp_path
    ).new
    # Deliver the broken player's match with left before attempting its load with right.
    first = next(m for m in matches if {p.name for p in m.players} == {"broken", "left"})
    spec = selected.evaluations[0].model_copy(
        update={"matches": (first, *(m for m in matches if m != first))}
    )
    selected = EvalGroup(evaluations=(spec,))
    with pytest.raises(EtudeError):
        hold_group(selected, directory=tmp_path)
    found = played(active.tournament, experiment="grouped", enter=active.enter, directory=tmp_path)
    assert len(found.failed) == 1
    assert len(found.delivered) == 2
    assert not found.new
    db = statsdb("grouped", tmp_path)
    try:
        assert db.sql("select state from runs").fetchall() == [("failed",)]
        assert db.sql("select count(distinct match) from scores").fetchone() == (2,)
    finally:
        db.close()


class WireValue:
    serializations = 0

    def __init__(self, value: int) -> None:
        self.value = value

    def __reduce__(self) -> tuple[type[str], tuple[str]]:
        type(self).serializations += 1
        return str, (str(self.value),)


def wire_agent(checkpoint: CheckpointRef) -> ModelForward:
    def forward(inputs: list[object]) -> list[object]:
        return [WireValue(int(str(row))) for row in inputs]

    return forward


def test_protocol_counts_one_serialization_each_way_and_batches_shared_checkpoint() -> None:
    # Small real sockets retain the wire bytes; no load or clock threshold.
    cp = checkpoint("wire")
    batches = _Batches(wire_agent, 2, 1024)
    first, first_peer = socket.socketpair()
    second, second_peer = socket.socketpair()
    peers = [(first, first_peer), (second, second_peer)]
    WireValue.serializations = 0
    observations = []
    with first, first_peer, second, second_peer:
        for turn in range(2):
            for client, peer in peers:
                request = CheckpointRequest(turn, cp.checkpoint, [WireValue(turn)], 1)
                send_frame(client, *encode_request(request))
                (decoded,) = decode_requests(recv_frame(peer))
                assert isinstance(decoded, CheckpointRequest)
                batches.add(peer, [decoded])
            observations.extend(batches.flush())
            for client, _ in peers:
                assert decode_answer(recv_frame(client)) == Answer(
                    turn, cp.checkpoint.key, [str(turn)]
                )
        assert WireValue.serializations == 8  # Four decisions, one encoding each way.
        assert [batch.rows for batch in observations] == [2, 2]
        assert [batch.requests for batch in observations] == [2, 2]
        assert [batch.forward_calls for batch in observations] == [1, 1]
        assert [batch.loads for batch in observations] == [1, 0]
        assert batches.loads == 1


def test_agentless_game_reports_have_no_inference_wait(tmp_path: Path) -> None:
    selected = group(job("plain", None))
    assert [r.played for r in hold_group(selected, directory=tmp_path)] == [1]
    [report] = _game_reports(tmp_path / "grouped/artifacts/agents")
    assert report.matches == 1
    assert report.wall_seconds >= 0.0
    assert report.requests == report.answers == 0
    assert report.round_trip_seconds == report.transport_seconds == 0.0
    assert [r.played for r in hold_group(selected, directory=tmp_path)] == [0]
    assert len(_game_reports(tmp_path / "grouped/artifacts/agents")) == 1


def test_standalone_play_retains_game_report_without_a_group(tmp_path: Path) -> None:
    match = Match(players=(checkpoint("left"),), games=1)
    bucket = MeasuredStorage(DirectoryStorage(tmp_path / "bucket"))
    with evaluating(
        environment("grouped"),
        experiment="grouped",
        matches=(match,),
        run="standalone",
        directory=tmp_path,
        storages=(bucket,),
    ) as active:
        assert active.play(plain).played == 1
    [report] = _game_reports(tmp_path / "grouped/standalone/artifacts/agents")
    assert report.matches == 1
    assert report.wall_seconds >= 0.0
    assert bucket.uploads == 6
    assert len([key for key in bucket.keys("") if "/game-" in key]) == 1


async def multi_round_play(match: Match[Config], agents: Sequence[Forward]) -> Tables:
    rounds = int(str(match.config["rounds"]))
    total = 0
    for step in range(rounds):
        [value] = await agents[0]([step])
        total += int(str(value))
    return {"scores": [{"seat": 0, "score": total}]}


@pytest.mark.parametrize("shared_agents", [False, True], indirect=True)
def test_inference_budgets_follow_started_processes(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    request: pytest.FixtureRequest,
    capfd: pytest.CaptureFixture[str],
) -> None:
    shared = request.node.callspec.params["shared_agents"]
    monkeypatch.setattr(eval_resources, "available_cpus", lambda: 8 if shared else 2)
    monkeypatch.setattr(eval_resources, "memory_bytes", lambda: 4 * 1024**3)
    player = checkpoint("one")
    if not shared:
        # Charge a 512 MiB checkpoint without allocating memory or reading any bytes.
        saved = player.checkpoint
        player = checkpoint_player(
            saved.model_copy(
                update={"artifact": saved.artifact.model_copy(update={"size_bytes": 512 * 1024**2})}
            )
        )
    panel = [Match(players=(player,), config={"rounds": 2}, index=i) for i in range(6)]
    with evaluating(
        environment("budget"), experiment="budget", matches=panel, run="small", directory=tmp_path
    ) as active:
        loader = load_checkpoint if shared else echo
        assert active.play(multi_round_play, agents=Agents(load=loader, max_batch=24)).played == 6
    artifacts = tmp_path / "budget/small/artifacts/agents"
    reports = _game_reports(artifacts)
    assert sum(report.matches for report in reports) == 6
    log = capfd.readouterr().err
    if shared:
        assert len(reports) == 6
        assert "6 game processes, play (up to 1 matches/process)" in log
        assert "2 inference threads" in log
        assert set(json.loads((artifacts / "threads.json").read_text()).values()) == {"2"}
    else:
        assert len(reports) == 2
        assert "2 game processes, play (up to 3 matches/process)" in log
        assert [r.local_loads for r in reports] == [int(r.matches > 0) for r in reports]


def test_direct_play_reserves_all_32_cores_with_eight_matches_each(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(eval_resources, "available_cpus", lambda: 32)
    monkeypatch.setattr(eval_resources, "memory_bytes", lambda: 16 * 1024**3)
    panel = [Match(players=(checkpoint("one"),), index=i) for i in range(256)]
    with evaluating(
        environment("sizing"), experiment="sizing", matches=panel, run="cpu", directory=tmp_path
    ) as active:
        loader = Agents(load=load, devices=("cpu",)).plain(None)
        playing = Playing(active, Function(module=__name__, name=play.__name__), "cpu", loader)
        plan = plan_execution(len(panel), loader, checkpoints=True)
        slots = _reserve_games([playing], plan, [])
    assert [slot.target_matches for slot in slots] == [8] * 32


@pytest.mark.parametrize("accelerator", ["cuda", "metal"])
@pytest.mark.parametrize(
    ("cpus", "matches", "max_batch", "target"), [(13, 32, 256, 3), (13, 32, 2, 2), (64, 256, 32, 5)]
)
def test_shared_play_gives_each_core_its_checkpoint_match_share(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    accelerator: Accelerator,
    cpus: int,
    matches: int,
    max_batch: int,
    target: int,
) -> None:
    monkeypatch.setattr(eval_resources, "_detect_accelerator", lambda: accelerator)
    monkeypatch.setattr(eval_resources, "available_cpus", lambda: cpus)
    monkeypatch.setattr(eval_resources, "memory_bytes", lambda: 32 * 1024**3)
    panel = [Match(players=(checkpoint("one"),), index=i) for i in range(matches)]
    with evaluating(
        environment("sizing"), experiment="sizing", matches=panel, run="shared", directory=tmp_path
    ) as active:
        loader = Agents(load=load, max_batch=max_batch).plain(None)
        playing = Playing(active, Function(module=__name__, name=play.__name__), "shared", loader)
        plan = plan_execution(len(panel), loader, checkpoints=True)
        slots = _reserve_games([playing], plan, [])
    assert [slot.target_matches for slot in slots] == [target] * (cpus - 1)


def test_code_only_play_in_a_shared_group_uses_one_match_and_no_agent_socket(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capfd: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setattr(eval_resources, "available_cpus", lambda: 3)
    module = "code_only_shared_group_fixture"
    (tmp_path / f"{module}.py").write_text(
        "from multiprocessing import parent_process\n"
        "from typing import NoReturn\n"
        "from etude.eval.agents import AgentClient\n"
        "from etude.eval.records import Match\n"
        "from etude.eval.result import Tables\n"
        "async def reject_connection(address: str) -> NoReturn:\n"
        "    raise AssertionError('code-only game tried to connect to the shared agent')\n"
        "if parent_process() is not None:\n"
        "    AgentClient.connect = reject_connection\n"
        "async def play(match: Match, agents: list[object]) -> Tables:\n"
        "    return {'scores': [{'seat': 0, 'score': 7}]}\n"
    )
    monkeypatch.syspath_prepend(str(tmp_path))
    agents = Agents(load=load, build=build_loader_fixture)
    code_only = EvalJob(
        tournament=RoundRobin(
            name="code-only",
            environment=environment("grouped"),
            configs=tuple({"index": index} for index in range(3)),
            games=1,
        ),
        enter=(Code(name="one"), Code(name="two")),
        play=import_module(module).play,
        agents=agents,
        repo=None,
        max_hours=0.1,
    )
    results = hold_group(group(code_only, job("models", agents)), directory=tmp_path)
    assert [result.played for result in results] == [3, 1]
    log = capfd.readouterr().err
    assert "2 game processes, play (up to 1 matches/process)" in log
    reports = _game_reports(tmp_path / "grouped/artifacts/agents")
    assert sum(report.requests for report in reports if report.tournament == "models") == 2


async def revisits_first_checkpoint(match: Match, agents: Sequence[Forward]) -> Tables:
    for forward in (agents[0], agents[1], agents[0]):
        await forward([1])
    return {"scores": [{"seat": 0, "score": 1}]}


def test_direct_checkpoint_cache_budget_excludes_code_only_processes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(eval_resources, "available_cpus", lambda: 4)
    agents = Agents(load=echo, build=build_loader_fixture, devices=("cpu",))
    configs: tuple[Config, ...] = ({"round": 0}, {"round": 1})
    code = EvalJob(
        tournament=tournament("code").model_copy(update={"configs": configs}),
        enter=(Code(name="one"), Code(name="two")),
        play=plain,
        agents=agents,
        repo=None,
        max_hours=0.1,
    )
    models = job("models", agents, revisits_first_checkpoint)
    # Each owner can keep two 256 MiB checkpoints when it gets half the 1 GiB
    # budget. Charge their sizes without allocating the advertised bytes.
    refs = [checkpoint(name).checkpoint for name in ("left", "right")]
    models = models.model_copy(
        update={
            "tournament": models.tournament.model_copy(update={"configs": configs}),
            "enter": tuple(
                checkpoint_player(
                    ref.model_copy(
                        update={
                            "artifact": ref.artifact.model_copy(
                                update={"size_bytes": 256 * 1024**2}
                            )
                        }
                    )
                )
                for ref in refs
            ),
        }
    )
    assert [result.played for result in hold_group(group(code, models), directory=tmp_path)] == [
        2,
        2,
    ]
    reports = _game_reports(tmp_path / "grouped/artifacts/agents")
    assert sum(report.local_forward_calls for report in reports) == 6
    assert all(report.local_loads == 2 for report in reports if report.local_forward_calls)


def test_direct_play_batches_eight_rows_per_process(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(eval_resources, "available_cpus", lambda: 2)
    agents = Agents(load=load, devices=("cpu",))
    selected = group(
        *(
            EvalJob(
                tournament=RoundRobin(
                    name=name,
                    environment=environment("grouped"),
                    configs=tuple({"rounds": 1, "slot": slot} for slot in range(8)),
                    games=1,
                ),
                enter=(checkpoint("left"), checkpoint("right")),
                play=multi_round_play,
                agents=agents,
                repo=None,
                max_hours=0.1,
            )
            for name in ("first", "second")
        )
    )
    assert [result.played for result in hold_group(selected, directory=tmp_path)] == [8, 8]
    reports = _game_reports(tmp_path / "grouped/artifacts/agents")
    assert [(r.matches, r.local_rows, r.local_forward_calls) for r in reports] == [(8, 8, 1)] * 2


@pytest.mark.parametrize("shared_agents", [False, True], indirect=True)
def test_barrier_batches_games_into_one_message_per_process_per_round(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, request: pytest.FixtureRequest
) -> None:
    monkeypatch.setattr("etude.eval.resources.memory_bytes", lambda: 2 * 1024**3)
    cp = checkpoint("one")
    lengths = (2, 2, 3, 3, 4, 4)
    matches = [
        Match(players=(cp,), config={"rounds": rounds, "slot": index}, games=1)
        for index, rounds in enumerate(lengths)
    ]
    shared = bool(request.node.callspec.params["shared_agents"])
    # Cap to 1 game process so all 6 games run on one event loop.
    monkeypatch.setattr("etude.eval.resources.available_cpus", lambda: 2 if shared else 1)
    with evaluating(
        environment("barrier"),
        experiment="barrier",
        matches=matches,
        run="unequal",
        directory=tmp_path,
    ) as active:
        result = active.play(multi_round_play, agents=Agents(load=load, max_batch=6))
    assert result.played == 6
    artifacts = tmp_path / "barrier/unequal/artifacts/agents"
    [report] = _game_reports(artifacts)
    assert report.matches == 6
    if shared:
        # 4 decision rounds -> exactly 4 socket messages for all 6 games (not 18).
        assert report.requests == report.answers == 4
        batches = json.loads((artifacts / "batches.json").read_text())
        assert [batch["rows"] for batch in batches] == [6, 6, 4, 2]
        assert [batch["requests"] for batch in batches] == [1, 1, 1, 1]
    else:
        assert report.local_forward_calls == 4
        assert report.local_rows == sum(lengths)
        assert report.local_loads == 1


def test_barrier_batches_across_multiple_processes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Binding a four-match tournament to each process makes the count independent of startup order.
    monkeypatch.setattr(eval_resources, "available_cpus", lambda: 3)
    agents = Agents(load=load, max_batch=8)
    jobs = [
        EvalJob(
            tournament=RoundRobin(
                name=name,
                environment=environment("barrier"),
                configs=tuple({"rounds": 3, "slot": slot} for slot in range(4)),
                games=1,
            ),
            enter=(checkpoint("left"), checkpoint("right")),
            play=multi_round_play,
            agents=agents,
            repo=None,
            max_hours=0.1,
        )
        for name in ("first", "second")
    ]
    assert [result.played for result in hold_group(group(*jobs), directory=tmp_path)] == [4, 4]
    artifacts = tmp_path / "grouped/artifacts/agents"
    reports = _game_reports(artifacts)
    assert [(r.matches, r.requests, r.answers) for r in reports] == [(4, 3, 3)] * 2
    batches = json.loads((artifacts / "batches.json").read_text())
    assert sum(batch["rows"] for batch in batches) == 24
    assert all(batch["rows"] <= 8 for batch in batches)


class VectorRules(Record):
    turns: int = 1
    error: str = ""


def load_vector(checkpoint: CheckpointRef) -> ModelForward:
    def forward(inputs: list[object]) -> list[object]:
        return [
            [int(str(row)) + 1 for row in batch]
            if isinstance(batch, tuple)
            else int(str(batch)) + 1
            for batch in inputs
        ]

    return forward


async def oversized_rows(match: Match, agents: Sequence[Forward]) -> Tables:
    assert await agents[0]([1, 2, 3, 4, 5]) == [1, 2, 3, 4, 5]
    return {"scores": [{"seat": 0, "score": 7}]}


def test_direct_forward_splits_oversized_rows_into_ordered_pieces(tmp_path: Path) -> None:
    with evaluating(
        environment("vector"),
        experiment="vector",
        matches=[Match(players=(checkpoint("one"),))],
        run="direct",
        directory=tmp_path,
    ) as active:
        assert (
            active.play(
                oversized_rows, agents=Agents(load=echo, devices=("cpu",), max_batch=2)
            ).played
            == 1
        )
    [report] = _game_reports(tmp_path / "vector/direct/artifacts/agents")
    assert (report.local_forward_calls, report.local_rows, report.local_loads) == (3, 5, 1)


async def vector_slots(
    matches: MatchStream[VectorRules],
) -> AsyncIterator[tuple[Match[VectorRules], Result | Exception]]:
    active: list[tuple[Match[VectorRules], Forward, int]] = []
    while True:
        for match, agents in await matches.take(min(matches.target_matches, 2) - len(active)):
            forward = cast(Forward, agents[0])
            active.append((match, forward, match.config.turns))
        if not active:
            return
        forward = active[0][1]
        assert all(agent is forward for _, agent, _ in active)
        [outputs] = await forward([tuple(left for _, _, left in active)], rows=len(active))
        assert isinstance(outputs, list)
        ready = active
        active = []
        for (match, agent, left), score in zip(ready, outputs, strict=True):
            if left > 1:
                active.append((match, agent, left - 1))
            elif match.config.error == "retry":
                yield match, RetryRequested("fixture slot retry")
            elif match.config.error:
                yield match, ValueError("fixture slot failure")
            else:
                yield (
                    match.model_copy(),
                    Result(tables={"vector_scores": [{"seat": 0, "score": score}]}),
                )


@pytest.mark.parametrize(("size", "share"), [(32, 3), (128, 11)])
def test_play_many_grants_spread_wide_slots_across_12_processes(
    tmp_path: Path, size: int, share: int
) -> None:
    matches = [Match(players=(Code(name="one"),), index=index) for index in range(size)]
    with evaluating(
        environment("vector"), experiment="vector", matches=matches, run="slots", directory=tmp_path
    ) as active:
        playing = Playing(
            run=active,
            play=Function(module=__name__, name=vector_slots.__name__),
            tournament="slots",
            agent_loader=AgentLoader(),
            streaming=True,
        )
        grants: list[tuple[Match, ...]] = []
        for process in range(12):
            peers = [len(grant) for grant in grants] + [0] * (11 - process)
            grant = playing.grant(64, peers)
            grants.append(grant)
            if process == 0:
                assert not playing.grant(64 - len(grant), peers, held=len(grant))
        assert [len(grant) for grant in grants] == [share] * 8 + [share - 1] * 4
        assert [match for grant in grants for match in grant] == matches
        assert playing.grant(64, peers, held=len(grant)) == ()


def test_play_many_refills_four_slots_and_caps_an_empty_peers_tail_grant(tmp_path: Path) -> None:
    panel = [Match(players=(Code(name="one"),), index=i) for i in range(300)]
    with evaluating(
        environment("vector"), experiment="vector", matches=panel, run="slots", directory=tmp_path
    ) as active:
        playing = Playing(
            run=active,
            play=Function(module=__name__, name=vector_slots.__name__),
            tournament="slots",
            agent_loader=AgentLoader(),
            streaming=True,
        )
        for started in range(12):
            peers = [16] * started + [0] * (11 - started)
            grant = playing.grant(16, peers)
            assert grant == tuple(panel[started * 16 : (started + 1) * 16])

        # One process repeatedly finishes four of its sixteen matches while its peers play.
        for next_match in range(192, 268, 4):
            refill = playing.grant(4, [16] * 11, held=12)
            assert refill == tuple(panel[next_match : next_match + 4])

        # The same process empties all its slots with 32 pending and eleven peers still playing.
        grant = playing.grant(64, [16] * 11)
        assert grant == tuple(panel[268:286])
        assert list(playing.pending) == panel[286:]


async def records_target_matches(matches: MatchStream) -> AsyncIterator[tuple[Match, Tables]]:
    while taken := await matches.take(matches.target_matches):
        for match, _ in taken:
            yield match, {"scores": [{"seat": 0, "score": matches.target_matches}]}


async def wide_slots(matches: MatchStream) -> AsyncIterator[tuple[Match, Tables]]:
    held: deque[Match] = deque()
    while True:
        held.extend(match for match, _ in await matches.take(64 - len(held)))
        if not held:
            return
        held.extend(match for match, _ in await matches.take(64 - len(held)))
        yield held.popleft(), {"scores": [{"seat": 0, "score": len(held) + 1}]}


def test_play_many_keeps_taking_after_empty_refills_at_the_checkpoint_match_limit(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(eval_resources, "available_cpus", lambda: 1)
    panel = [Match(players=(checkpoint("one"),), index=i) for i in range(5)]
    with evaluating(
        environment("vector"), experiment="vector", matches=panel, run="slots", directory=tmp_path
    ) as active:
        agents = Agents(load=load_vector, devices=("cpu",), max_batch=2)
        assert active.play_many(wide_slots, agents=agents).played == 5
    db = statsdb("vector", tmp_path)
    try:
        assert db.sql(
            "select score, count(*) from scores group by score order by score"
        ).fetchall() == [
            (1, 1),
            (2, 4),
        ]
    finally:
        db.close()


@pytest.mark.parametrize(("cpus", "max_batch"), [(3, None), (1, 2)], ids=["share", "batch-cap"])
def test_play_many_targets_its_initial_share_bounded_by_batch_size(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capfd: pytest.CaptureFixture[str],
    cpus: int,
    max_batch: int | None,
) -> None:
    monkeypatch.setattr(eval_resources, "available_cpus", lambda: cpus)
    player = Code(name="one") if max_batch is None else checkpoint("one")
    agents = (
        None
        if max_batch is None
        else Agents(load=load_vector, devices=("cpu",), max_batch=max_batch)
    )
    panel = [Match(players=(player,), index=i) for i in range(5)]
    with evaluating(
        environment("vector"), experiment="vector", matches=panel, run="slots", directory=tmp_path
    ) as active:
        assert active.play_many(records_target_matches, agents=agents).played == 5
    assert "play_many (initial target_matches=2)" in capfd.readouterr().err
    db = statsdb("vector", tmp_path)
    try:
        assert db.sql("select score, count(*) from scores group by score").fetchall() == [(2, 5)]
    finally:
        db.close()


def test_replacement_stream_targets_its_share_while_a_peer_holds_matches(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(eval_resources, "available_cpus", lambda: 2)
    panel = [Match(players=(Code(name="one"),), index=i) for i in range(14)]
    with evaluating(
        environment("vector"), experiment="vector", matches=panel, run="slots", directory=tmp_path
    ) as active:
        playing = Playing(
            run=active,
            play=Function(module=__name__, name=records_target_matches.__name__),
            tournament="slots",
            agent_loader=AgentLoader(),
            streaming=True,
        )
        plan = plan_execution(len(panel) + 1, playing.agent_loader, checkpoints=False)
        # A sibling tournament has finished, freeing a slot while this process holds six matches.
        held = playing.grant(6, [0])
        context = get_context("spawn")
        parent, child = context.Pipe()
        process = context.Process()
        try:
            survivor = _GameProcess(playing, process, parent, {m.key: m for m in held})
            [replacement] = _reserve_games([playing], plan, [survivor])
            assert list(playing.pending) == panel[6:]
            granted = playing.grant(14, [len(held)])
            assert replacement.target_matches == len(granted) == 7
            assert list(playing.pending) == panel[13:]
        finally:
            parent.close()
            child.close()
            process.close()


async def counts_tail_requests(matches: MatchStream) -> AsyncIterator[tuple[Match, Tables]]:
    requests = 0
    request = matches._request

    async def count_request(count: int) -> Grant:
        nonlocal requests
        requests += 1
        return await request(count)

    matches._request = count_request  # type: ignore[method-assign]  # Count real pipe requests.
    taken = await matches.take(3)
    assert len(taken) == 3
    initial = requests
    for match, _ in taken:
        assert not await matches.take(1)
        yield match, {"scores": [{"seat": 0, "score": requests - initial}]}


def test_play_many_tail_needs_no_take_messages(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(eval_resources, "available_cpus", lambda: 1)
    panel = [Match(players=(Code(name="one"),), index=i) for i in range(3)]
    with evaluating(
        environment("tail"), experiment="tail", matches=panel, run="tail", directory=tmp_path
    ) as active:
        assert active.play_many(counts_tail_requests).played == 3
    db = statsdb("tail", tmp_path)
    try:
        assert db.sql("select score, count(*) from scores group by score").fetchall() == [(0, 3)]
    finally:
        db.close()


def exits_after_take(pipe: Connection, resources: Resources, game: GameProcessSpec) -> None:
    pipe.send(Take(1))
    first = pipe.recv()
    assert isinstance(first, Grant)
    [completed] = first.matches
    pipe.send(Outcome(completed.key, {"scores": [{"seat": 0, "score": 1}]}, 0.0))
    # Close the read half before sending Take so the reply fails even if the
    # parent handles the queued message before the child has exited.
    with socket.socket(fileno=os.dup(pipe.fileno())) as endpoint:
        endpoint.shutdown(socket.SHUT_RD)
    pipe.send(Take(1))
    pipe.close()
    os._exit(1)


def test_game_exiting_after_take_retries_unfinished_matches(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(eval_resources, "available_cpus", lambda: 1)
    monkeypatch.setattr("etude.eval.run.run_game_process", exits_after_take)
    panel = [Match(players=(Code(name="one"),), index=i) for i in range(3)]
    with (
        pytest.raises(RetryRequested, match="before receiving its match grant"),
        evaluating(
            environment("crash"), experiment="crash", matches=panel, run="crash", directory=tmp_path
        ) as active,
    ):
        active.play(plain)
    db = statsdb("crash", tmp_path)
    try:
        assert db.sql("select match from scores").fetchall() == [(panel[0].key,)]
        assert set(
            db.sql("select match, retry from matches where state = 'failed'").fetchall()
        ) == {(match.key, True) for match in panel[1:]}
    finally:
        db.close()


def retry_one_checkpoint(checkpoint: CheckpointRef) -> ModelForward:
    if checkpoint.key == "transient":
        return retry_load(checkpoint)
    return echo(checkpoint)


async def retry_while_holding_two_checkpoints(
    matches: MatchStream,
) -> AsyncIterator[tuple[Match, Tables]]:
    taken = await matches.take(2)
    assert [match.players[0].name for match, _ in taken] == ["transient", "healthy"]
    for match, agents in taken:
        try:
            await cast(Forward, agents[0])([1])
        except RetryRequested as error:
            raise RetryRequested(f"stream received load retry: {error}") from error
        yield match, {"scores": [{"seat": 0, "score": 1}]}


@pytest.mark.parametrize("shared_agents", [False, True], indirect=True)
def test_retryable_load_retries_held_matches_for_other_checkpoints(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(eval_resources, "available_cpus", lambda: 1)
    panel = [
        Match(players=(checkpoint(name),), index=i)
        for i, name in enumerate(("transient", "healthy", "healthy"))
    ]
    with (
        pytest.raises(RetryRequested, match="stream received load retry: .*transient loading"),
        evaluating(
            environment("load-retry"),
            experiment="load-retry",
            matches=panel,
            run="load-retry",
            directory=tmp_path,
        ) as active,
    ):
        active.play_many(
            retry_while_holding_two_checkpoints, agents=Agents(load=retry_one_checkpoint)
        )
    db = statsdb("load-retry", tmp_path)
    try:
        assert set(db.sql("select match, state, retry from matches").fetchall()) == {
            (match.key, "failed", True) for match in panel
        }
    finally:
        db.close()


@pytest.mark.parametrize("retry", [False, True])
def test_play_many_backfills_after_an_author_error_and_stops_on_retry(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, retry: bool
) -> None:
    monkeypatch.setattr("etude.eval.resources.available_cpus", lambda: 2)
    monkeypatch.setattr("etude.eval.resources.memory_bytes", lambda: 2 * 1024**3)
    cp = checkpoint("one")
    # Empty configs acquire the typed defaults inside the process. Retention
    # must still use the scheduled keys, and a failed first slot must backfill.
    configs: tuple[Config, ...] = (
        {"error": "retry" if retry else "fail"},
        {"turns": 4},
        {},
        {},
        {},
    )
    matches = [
        Match(players=(cp,), config=config, index=index) for index, config in enumerate(configs)
    ]
    with (
        pytest.raises(RetryRequested if retry else EtudeError, match="fixture slot"),
        evaluating(
            environment("vector"),
            experiment="vector",
            matches=matches,
            run="slots",
            directory=tmp_path,
        ) as active,
    ):
        active.play_many(vector_slots, agents=Agents(load=load_vector, max_batch=2))
    if not retry:
        artifacts = tmp_path / "vector/slots/artifacts/agents"
        batches = json.loads((artifacts / "batches.json").read_text())
        assert [batch["rows"] for batch in batches] == [2, 2, 2, 2]
    db = statsdb("vector", tmp_path)
    try:
        failures = db.sql("select match, retry from matches where state = 'failed'").fetchall()
        if retry:
            assert set(failures) == {(match.key, True) for match in matches}
            assert "vector_scores" not in {name for (name,) in db.sql("show tables").fetchall()}
        else:
            assert failures == [(matches[0].key, False)]
            assert set(db.sql("select match, score from vector_scores").fetchall()) == {
                (match.key, 2) for match in matches[1:]
            }
    finally:
        db.close()


@pytest.mark.parametrize("accelerator", ["cuda", "metal"])
def test_play_many_shares_one_agent_process_with_play(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capfd: pytest.CaptureFixture[str],
    accelerator: Accelerator,
) -> None:
    monkeypatch.setattr(eval_resources, "_detect_accelerator", lambda: accelerator)
    monkeypatch.setattr("etude.eval.resources.available_cpus", lambda: 4)
    monkeypatch.setattr("etude.eval.resources.memory_bytes", lambda: 2 * 1024**3)
    agents = Agents(load=load_vector, max_batch=3)
    jobs = [
        EvalJob(
            tournament=RoundRobin(
                name=name,
                environment=environment("grouped"),
                config=VectorRules(),
                games=1,
                base_seed=seed,
            ),
            enter=(checkpoint("left"), checkpoint("right")),
            play_many=vector_slots,
            agents=agents,
            repo=None,
            max_hours=0.1,
        )
        for seed, name in enumerate(("first", "second"), start=1)
    ]
    selected = group(*jobs, job("ordinary", agents))
    assert [spec.streaming for spec in selected.evaluations] == [True, True, False]
    results = hold_group(selected, directory=tmp_path)
    assert [result.played for result in results] == [1, 1, 1]
    log = capfd.readouterr().err
    assert log.count("agents: shared inference") == 1
    assert f"shared inference for first, second, ordinary ({accelerator})" in log
    artifacts = tmp_path / "grouped/artifacts/agents"
    reports = _game_reports(artifacts)
    assert sorted((report.tournament, report.matches) for report in reports if report.matches) == [
        ("first", 1),
        ("ordinary", 1),
        ("second", 1),
    ]
    batches = json.loads((artifacts / "batches.json").read_text())
    assert sum(batch["rows"] for batch in batches) == 4
    assert max(batch["rows"] for batch in batches) <= 3
    assert sum(batch["requests"] for batch in batches) == 4
    db = statsdb("grouped", tmp_path)
    try:
        assert db.sql("select count(*) from vector_scores").fetchone() == (2,)
        assert db.sql("select count(*) from scores").fetchone() == (2,)
    finally:
        db.close()


async def invalid_stream(matches: MatchStream[Config]) -> AsyncIterator[tuple[Match, Tables]]:
    taken = await matches.take(2)
    match, agents = taken[0]
    outcome = match.config["outcome"]
    if outcome == "abandoned":
        return
    if outcome == "unknown":
        unknown = match.model_copy(update={"index": 1000})
        yield unknown, await plain(match, list(agents))
    if outcome == "escaped":
        raise ValueError("fixture escaped the generator")
    if outcome in ("early", "teardown"):
        for match, agents in taken:
            yield match, await plain(match, list(agents))
        if outcome == "teardown":
            raise RuntimeError("fixture teardown")
        return
    result = await plain(match, list(agents))
    yield match, result
    yield match.model_copy(), result


@pytest.mark.parametrize(
    ("outcome", "detail", "failed"),
    [
        ("duplicate", "unknown, ambiguous or already-yielded match", 1),
        ("unknown", "unknown, ambiguous or already-yielded match", 2),
        ("abandoned", "without yielding its held matches", 2),
        ("escaped", "fixture escaped the generator", 2),
        ("early", "returned before taking all pending matches", 0),
        ("teardown", "fixture teardown", 0),
    ],
)
def test_play_many_retains_held_matches_on_a_broken_stream(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, outcome: str, detail: str, failed: int
) -> None:
    monkeypatch.setattr("etude.eval.resources.available_cpus", lambda: 1)
    matches = [
        Match(players=(Code(name="one"),), config={"outcome": outcome}, index=index)
        for index in range(3)
    ]
    with (
        pytest.raises(EtudeError, match=detail) as caught,
        evaluating(
            environment("vector"),
            experiment="vector",
            matches=matches,
            run="broken",
            directory=tmp_path,
        ) as active,
    ):
        active.play_many(invalid_stream)
    assert caught.value.code == ("match_failed" if failed else "eval_stream_failed")
    [report] = _game_reports(tmp_path / "vector/broken/artifacts/agents")
    assert report.matches == 2 - failed
    db = statsdb("vector", tmp_path)
    try:
        records = db.sql("select match, state, error from matches").fetchall()
        assert {key for key, _, _ in records} == {match.key for match in matches[:2]}
        errors = [error for _, state, error in records if state == "failed"]
        assert len(errors) == failed
        assert all(detail in error for error in errors)
    finally:
        db.close()


def test_play_many_refuses_a_copy_with_an_ambiguous_authored_key(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(eval_resources, "available_cpus", lambda: 1)
    player = checkpoint("one")
    panel = [Match(players=(player,), config=config) for config in ({}, {"turns": 1})]
    assert panel[0].key != panel[1].key  # Both acquire the same defaults in VectorRules.
    with (
        pytest.raises(EtudeError, match="ambiguous"),
        evaluating(
            environment("vector"),
            experiment="vector",
            matches=panel,
            run="ambiguous",
            directory=tmp_path,
        ) as active,
    ):
        active.play_many(vector_slots, agents=Agents(load=load_vector))
    db = statsdb("vector", tmp_path)
    try:
        assert set(db.sql("select match, state from matches").fetchall()) == {
            (match.key, "failed") for match in panel
        }
    finally:
        db.close()


async def checked_result(match: Match[Config], agents: Sequence[object]) -> Tables:
    outcome = match.config["outcome"]
    if outcome == "author":
        raise ValueError("fixture author error")
    if outcome == "retry":
        raise RetryRequested("fixture driver retry")
    if outcome == "schema":
        return {}
    if outcome == "return":
        return cast(Tables, ["invalid return"])
    if outcome == "return-exception":
        return cast(Tables, ValueError("returned exception"))
    return await plain(match, list(agents))


async def checked_pair(
    matches: MatchStream[Config],
) -> AsyncIterator[tuple[Match, Tables | Exception]]:
    while taken := await matches.take(2):
        for match, agents in taken:
            yield match, await checked_result(match, agents)


@pytest.mark.parametrize(
    ("streaming", "invalid", "kind"),
    [
        (False, "return", "list"),
        (True, "return", "list"),
        (False, "return-exception", "ValueError"),
    ],
)
def test_invalid_outcome_fails_one_match_stops_grants_and_retains_held_matches(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, streaming: bool, invalid: str, kind: str
) -> None:
    monkeypatch.setattr(eval_resources, "available_cpus", lambda: 1)
    panel = [
        Match(players=(checkpoint("one"),), config={"outcome": outcome}, index=i)
        for i, outcome in enumerate((invalid, "in-flight", "pending"))
    ]
    with (
        pytest.raises(EtudeError, match=f"game outcomes must be tables or a Result, got {kind}"),
        evaluating(
            environment("invalid_return"),
            experiment="invalid_return",
            matches=panel,
            run="policy",
            directory=tmp_path,
        ) as active,
    ):
        agents = Agents(load=echo, devices=("cpu",), max_batch=2)
        if streaming:
            active.play_many(checked_pair, agents=agents)
        else:
            active.play(checked_result, agents=agents)
    db = statsdb("invalid_return", tmp_path)
    try:
        assert set(db.sql("select match, state, retry from matches").fetchall()) == {
            (panel[0].key, "failed", False),
            (panel[1].key, "done", False),
        }
        assert set(db.sql("select match from scores").fetchall()) == {
            (panel[1].key,),
        }
    finally:
        db.close()
    reports = _game_reports(tmp_path / "invalid_return/policy/artifacts/agents")
    assert [report.matches for report in reports] == [2]


async def checked_stream(
    matches: MatchStream[Config],
) -> AsyncIterator[tuple[Match, Tables | Exception]]:
    while taken := await matches.take(1):
        match, agents = taken[0]
        if match.config["outcome"] == "author":
            yield match, ValueError("fixture author error")
        else:
            yield match, await checked_result(match, agents)


@pytest.mark.parametrize("streaming", [False, True])
@pytest.mark.parametrize("terminal", ["schema", "retry"])
def test_failure_policy_keeps_author_errors_local_and_stops_on_terminal_failure(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, streaming: bool, terminal: str
) -> None:
    monkeypatch.setattr(eval_resources, "available_cpus", lambda: 1)
    panel = [
        Match(players=(Code(name="one"),), config={"outcome": outcome}, index=i)
        for i, outcome in enumerate(("author", "done", terminal, "pending"))
    ]
    with (
        pytest.raises(
            RetryRequested if terminal == "retry" else EtudeError,
            match="fixture driver retry" if terminal == "retry" else "match_has_no_rows",
        ),
        evaluating(
            environment("vector"),
            experiment="vector",
            matches=panel,
            run="policy",
            directory=tmp_path,
        ) as active,
    ):
        if streaming:
            active.play_many(checked_stream)
        else:
            active.play(checked_result)
    db = statsdb("vector", tmp_path)
    try:
        got = {
            key: (state, retry)
            for key, state, retry in db.sql("select match, state, retry from matches").fetchall()
        }
        expected = {
            panel[0].key: ("failed", False),
            panel[1].key: ("done", False),
            panel[2].key: ("failed", terminal == "retry"),
        }
        if terminal == "retry":
            expected[panel[3].key] = ("failed", True)
        assert got == expected
    finally:
        db.close()


async def catches_stream_load(
    matches: MatchStream[Config],
) -> AsyncIterator[tuple[Match, Tables | Exception]]:
    while taken := await matches.take(1):
        match, agents = taken[0]
        mode = match.config["outcome"]
        if mode == "pruned":
            raise AssertionError("a failed checkpoint was granted again")
        forward = cast(Forward, agents[0])
        try:
            await forward([1])
        except ForwardError:
            if mode == "escape":
                raise
            if mode == "wrapped":
                yield match, ValueError("author wrapped a load error")
                continue
        yield match, await plain(match, list(agents))


@pytest.mark.parametrize("shared_agents", [False, True], indirect=True)
@pytest.mark.parametrize("mode", ["fallback", "wrapped", "escape"])
def test_streaming_load_failure_blocks_fallback_rows_and_future_grants(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, mode: str
) -> None:
    monkeypatch.setattr(eval_resources, "available_cpus", lambda: 1)
    broken = checkpoint("broken")
    panel = [
        Match(players=(broken,), config={"outcome": mode}, index=0),
        Match(players=(broken,), config={"outcome": "pruned"}, index=1),
        Match(players=(checkpoint("healthy"),), config={"outcome": "healthy"}, index=2),
    ]
    with (
        pytest.raises(EtudeError, match="fixture broken player") as caught,
        evaluating(
            environment("vector"),
            experiment="vector",
            matches=panel,
            run="load",
            directory=tmp_path,
        ) as active,
    ):
        active.play_many(catches_stream_load, agents=Agents(load=selective_load))
    assert caught.value.code == "match_failed"
    db = statsdb("vector", tmp_path)
    try:
        failures = db.sql("select match, error from matches where state = 'failed'").fetchall()
        assert {key for key, _ in failures} == {match.key for match in panel[:2]}
        assert all("fixture broken player" in error for _, error in failures)
        assert db.sql("select match from scores").fetchall() == [(panel[2].key,)]
    finally:
        db.close()


def test_play_many_requires_one_async_generator_with_a_match_source(tmp_path: Path) -> None:
    async def wrong_source(match: Match) -> AsyncIterator[tuple[Match, Tables]]:
        yield match, {}

    with pytest.raises(LauncherError, match="either async def play or async def play_many"):
        EvalJob(
            tournament=tournament("both"),
            enter=(checkpoint("left"), checkpoint("right")),
            play=plain,
            play_many=vector_slots,
            max_hours=0.1,
        )
    with pytest.raises(LauncherError, match="either async def play or async def play_many"):
        EvalJob(
            tournament=tournament("neither"),
            enter=(checkpoint("left"), checkpoint("right")),
            max_hours=0.1,
        )
    with evaluating(
        environment("vector"), experiment="vector", matches=[], run="signature", directory=tmp_path
    ) as active:
        with pytest.raises(LauncherError, match="async def generator"):
            active.play_many(plain)  # type: ignore[arg-type]
        with pytest.raises(LauncherError, match=r"MatchStream\[YourConfig\]") as error:
            active.play_many(wrong_source)
        assert error.value.fix == (
            "async def play_many(matches: MatchStream[Rules]) -> AsyncIterator[tuple[Match, Tables]]:"
        )


def test_launched_group_recovers_both_tournaments_with_their_scores(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    first = job("ladder", None)
    second = job("gauntlet", None)
    ladder, gauntlet = group(first, second).evaluations
    # An explicit member name can even match the assigned launch name.
    address = "grouped/evals-test"
    selected = EvalGroup(evaluations=(ladder.model_copy(update={"run": address}), gauntlet))
    outputs = tmp_path / "outputs"
    outputs.mkdir()
    monkeypatch.setenv("ETUDE_OUTPUT_DIR", str(outputs))
    monkeypatch.setenv("ETUDE_RUN_ADDRESS", address)
    monkeypatch.setenv("ETUDE_RUN", "evals-test")
    monkeypatch.setenv("ETUDE_ATTEMPT", "first")
    source = tmp_path / "first"
    root = source / address
    monkeypatch.setenv("ETUDE_OUT", str(root / "out"))
    broken = gauntlet.model_copy(
        update={"play": Function(module=__name__, name=fails_game.__name__)}
    )
    with pytest.raises(EtudeError, match="match_failed"):
        hold_group(EvalGroup(evaluations=(selected.evaluations[0], broken)), directory=source)
    (failed,) = observe(source, "grouped").eval_runs
    assert (failed.address, failed.state) == (address, "failed")
    next_host = tmp_path / "replacement"
    put_back(next_host / address, restore_set(root))
    source, root = next_host, next_host / address
    monkeypatch.setenv("ETUDE_OUT", str(root / "out"))
    monkeypatch.setenv("ETUDE_ATTEMPT", "replacement")
    outputs = tmp_path / "replacement-outputs"
    outputs.mkdir()
    monkeypatch.setenv("ETUDE_OUTPUT_DIR", str(outputs))
    assert [r.played for r in hold_group(selected, directory=source)] == [0, 1]
    declaration = RunRecord.model_validate_json((root / "run.json").read_bytes())
    assert declaration.members == (address, gauntlet.address)
    progress = RunProgress.model_validate_json((outputs / "etude-result.json").read_bytes())
    assert progress.tally and progress.tally.done == progress.tally.total == 2
    (writer,) = progress.writers
    assert (writer.run, writer.attempt) == (address, "replacement")
    assert (
        RunOutcome.model_validate_json((root / "outcome.json").read_bytes()).writer == writer.writer
    )

    copied = DirectoryStorage(tmp_path / "archive" / "copy")
    assert sync(source, storages=[copied]) == {}
    assert all(key.startswith(address + "/") for key in copied.keys(""))
    (recovered,) = observe(tmp_path / "archive", "grouped").eval_runs
    assert (recovered.address, recovered.state, recovered.status) == (address, "finished", None)
    report = build_page(tmp_path / "archive", None, experiment="grouped")
    assert {name for selection in report.drawn for name in selection.tournaments} == {
        "ladder",
        "gauntlet",
    }
    db = statsdb("grouped", tmp_path / "archive")
    try:
        assert db.sql("select run, score from scores order by run").fetchall() == [
            (run, 7) for run in sorted(("evals-test", gauntlet.address.split("/")[-1]))
        ]
    finally:
        db.close()
    next_host = tmp_path / "next"
    restored = next_host / address
    put_back(restored, restore_set(copied.root / address))
    monkeypatch.setenv("ETUDE_ATTEMPT", "second")
    monkeypatch.setenv("ETUDE_OUT", str(restored / "out"))
    assert [r.skipped for r in hold_group(selected, directory=next_host)] == [1, 1]


def test_legacy_group_ownership_requires_the_retained_address_and_member_folder(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    definition = job("ladder", None)
    selected = group(definition)
    (spec,) = selected.evaluations
    spec = spec.model_copy(update={"run": "original"})
    source = DirectoryStorage(tmp_path / "source")
    addresses = ("grouped/first", "grouped/retry")
    member = RunRecord(id=spec.address, experiment="grouped", kind="evaluation")
    for prefix in ("", *(f"copy/{address}/" for address in addresses)):
        source.put(prefix + spec.address + "/run.json", member.model_dump_json().encode())
        source.put(
            prefix + spec.address + "/outcome.json",
            RunOutcome(state="finished", counters=RunCounters()).model_dump_json().encode(),
        )
    submitted = definition.lower(ExperimentState(experiment="grouped")).model_copy(
        update={"config": EvalGroup(evaluations=(spec,)).model_dump_json()}
    )
    backend = bench(tmp_path / "launcher")
    backend.scheduler.queue(
        [RunRequest(id=address, job=submitted) for address in addresses], rent="l4"
    )
    monkeypatch.setattr(client, "standing", backend.scheduler.standing)
    copied = DirectoryStorage(tmp_path / "copy")
    assert sync(source.root, storages=[copied]) == {}
    rows = {s.address: s for s in observe(copied, "grouped").eval_runs}
    assert set(rows) == {*addresses, spec.address}
    for address in addresses:
        row = rows[address]
        assert row.state == "queued" and row.last_write and row.status
        assert row.matches == tuple(match.key for match in spec.matches)
    assert rows[spec.address].state == "finished" and rows[spec.address].status is None
    detached = state_of(read_all(copied), "grouped", retained=())
    assert [(r.address, r.state) for r in detached.eval_runs] == [(spec.address, "finished")]
    # A declaration is authoritative even if old launcher evidence names a
    # different tournament at the same physical location.
    parent = "copy/" + addresses[0] + "/run.json"
    copied.put(
        parent,
        RunRecord(
            id=addresses[0], experiment="grouped", kind="evaluation", members=("grouped/different",)
        )
        .model_dump_json()
        .encode(),
    )
    os.utime(copied.root / parent, (1000, 1000))
    updated = {s.address: s for s in observe(copied, "grouped").eval_runs}
    written = updated[addresses[0]].last_write
    assert written and written.timestamp() == 1000
    backend.store.close()
