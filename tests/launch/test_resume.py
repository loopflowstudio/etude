"""Explicit resumes keep one run and spend the remaining cumulative allowances."""

import sys
from decimal import Decimal
from pathlib import Path

import pytest

from etude.cli import main
from etude.errors import LauncherError
from etude.jobs import TrainingJob
from etude.launch.client import standing, wait
from etude.spec import RunRequest, Runtime, Until
from etude.train.read import read
from tests.launch.counting import Counting, query_plan
from tests.launch.fake import bench, submit
from tests.launch.tasks import Command, train_command
from tests.launch.test_scheduler import job
from tests.launch.test_source import git
from tests.served import operating, served


def test_resume_retains_allocations_and_uses_only_remaining_hours(tmp_path: Path) -> None:
    b = bench()
    spec = job(until=Until(clock="steps", value=10), config='{"lr": 0.1}')
    (identity,) = submit(b.scheduler, RunRequest(job=spec, seed=7), rent="l4", place=True)
    b.run(601)
    first = b.scheduler.attempts(identity)[0]
    assert first.outcome == "succeeded"
    original_job = b.scheduler._store.run(identity).job
    changed = spec.model_copy(update={"until": Until(clock="steps", value=20)})
    request = RunRequest(job=changed, seed=7, id=identity, resume=True)
    assert submit(b.scheduler, request, rent="l4", place=True)[0] == identity
    second = b.scheduler.attempts(identity)[1]
    assert second.number == 2 and second.limit_seconds == 3000
    assert b.scheduler._store.run(identity).job == original_job
    assert b.scheduler.attempts(identity)[0] == first
    b.run(601)
    seen = b.scheduler.read(identity)
    assert (seen.outcome, seen.attempts, seen.clocks) == ("succeeded", 2, {"steps": 20})
    assert seen.usd > Decimal("0.19")


@pytest.mark.parametrize("change", ["target", "seed", "config", "attempts", "hours", "dollars"])
def test_refused_resume_preserves_finished_run_and_has_no_external_effects(
    tmp_path: Path, change: str
) -> None:
    b = bench()
    spec = job(until=Until(clock="steps", value=10), config='{"lr": 0.1}')
    (identity,) = submit(b.scheduler, RunRequest(job=spec, seed=7), rent="l4", place=True)
    b.run(601)
    prior = b.scheduler._store.run(identity)
    attempts = b.scheduler.attempts(identity)
    changed = spec.model_copy(update={"until": Until(clock="steps", value=20)})
    changes: dict[str, dict[str, object]] = {
        "target": {"until": spec.until},
        "config": {"config": '{"lr": 0.2}'},
        "seed": {},
        "attempts": {"max_attempts": 1},
        "hours": {"max_hours": 600 / 3600},
        "dollars": {"max_usd": Decimal("0.01")},
    }
    request = RunRequest(
        job=changed.model_copy(update=changes[change]),
        seed=8 if change == "seed" else 7,
        id=identity,
        resume=True,
    )
    counts = Counting(b.store, b.service)
    with counts.record(), pytest.raises(LauncherError) as error:
        submit(b.scheduler, request, rent="l4", place=True)
    observed = counts.snapshot()
    assert (observed.provider, observed.bucket, observed.ssh, observed.git) == (0, 0, 0, 0)
    if change == "config":
        assert "lr was" in str(error.value)
    assert b.scheduler._store.run(identity) == prior
    assert b.scheduler.attempts(identity) == attempts
    assert b.scheduler.read(identity).outcome == "succeeded"


def test_resume_refuses_a_live_allocation(tmp_path: Path) -> None:
    b = bench()
    spec = job()
    (identity,) = submit(b.scheduler, spec, rent="l4", place=True)
    with pytest.raises(LauncherError, match="allocated attempt"):
        submit(
            b.scheduler,
            RunRequest(job=spec, id=identity, seed=0, resume=True),
            rent="l4",
            place=True,
        )
    assert len(b.scheduler.attempts(identity)) == 1


def test_cancelled_capacity_refusals_leave_the_full_attempt_budget_for_resume(
    tmp_path: Path,
) -> None:
    b = bench()
    spec = job(max_attempts=1)
    b.service.refuse = 2
    (identity,) = submit(b.scheduler, spec, rent="l4")
    b.scheduler.tick()
    b.run(60)
    assert b.service.creates == 2
    assert b.scheduler.cancel(identity).outcome == "cancelled"
    b.run(60)
    assert b.service.creates == 2
    assert not b.store.waiting("l4")

    submit(b.scheduler, RunRequest(job=spec, id=identity, seed=0, resume=True), rent="l4")
    b.scheduler.tick()
    assert b.service.creates == 3
    assert b.scheduler.attempts(identity)[-1].number == 3
    b.run(601)
    status = b.scheduler.read(identity)
    assert (status.outcome, status.attempts) == ("succeeded", 1)


def test_resumed_failure_can_stop_and_retry_without_replaying_old_failures(tmp_path: Path) -> None:
    b = bench()
    b.service.outcome = lambda work: "failed"
    spec = job(max_attempts=4, until=Until(clock="steps", value=10))
    (identity,) = submit(b.scheduler, spec, rent="l4", place=True)
    b.run(601)
    b.service.outcome = lambda work: (
        "stopped" if work.attempt == b.scheduler.attempts(identity)[1].id else "succeeded"
    )
    submit(b.scheduler, RunRequest(job=spec, id=identity, seed=0, resume=True), rent="l4")
    b.scheduler.tick()
    b.run(601)
    b.run(601)
    assert [a.outcome for a in b.scheduler.attempts(identity)] == ["failed", "stopped", "succeeded"]
    assert b.scheduler.read(identity).outcome == "succeeded"


def test_cli_resume_runs_current_source_over_the_same_saved_state(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    command_python: str,
) -> None:
    monkeypatch.setattr("tests.launch.tasks.RUNTIME", Runtime(python=command_python))
    repo = tmp_path / "repo"
    origin = tmp_path / "origin"
    repo.mkdir()
    origin.mkdir()
    git(origin, "init", "--bare")
    git(repo, "init")
    git(repo, "config", "user.name", "Fixture")
    git(repo, "config", "user.email", "fixture@example.test")
    git(repo, "remote", "add", "origin", str(origin))
    recipe = """import json, os
from pathlib import Path
from pydantic import BaseModel
from etude.records import Clock
from etude.train.tracking import track
class State(BaseModel):
    steps: int = 0
with track(clocks=[Clock(name='steps', kind='step', meaning='training steps')], config=json.loads(Path(os.environ['ETUDE_CONFIG']).read_text())) as run:
    state = run.resume(extra=State())
    for step in run.steps("steps", to=2, save_every=1):
        assert state.steps == step - 1
        state.steps = step
        run.log({"revision": 1}, steps=step)
        run.save()
"""
    (repo / "train.py").write_text(recipe)
    file = repo / "job.py"
    file.write_text(
        "from etude.jobs import TrainingJob\nfrom tests.launch.tasks import Command, RUNTIME, train_command\n"
        "from pathlib import Path\n"
        "def training_jobs():\n"
        f"    return TrainingJob(name='base', train=train_command, runtime=RUNTIME, config=Command(command={sys.executable!r} + ' train.py', text='{{\"rate\": 0.1}}'), repo=str(Path(__file__).parent), max_hours=0.1, seeds=(7,))\n"
    )
    git(repo, "add", ".")
    git(repo, "commit", "-m", "First recipe")
    first_commit = git(repo, "rev-parse", "HEAD")
    identity = "job/base@7"
    with served(tmp_path, monkeypatch) as live:
        assert main(["launch", str(file)]) == 0
        (first,) = wait(identity, every=0.05, timeout=30)
        assert first.outcome == "succeeded", live.scheduler.logs(run=identity)
        assert (first.attempts, first.clocks.get("steps")) == (1, 2)
        assert main(["launch", str(file), "--resume"]) == 1
        assert "later target" in capsys.readouterr().err
        (repo / "train.py").write_text(recipe.replace('"revision": 1', '"revision": 2'))
        git(repo, "commit", "-am", "Revised recipe")
        next_commit = git(repo, "rev-parse", "HEAD")
        assert main(["launch", str(file), "--resume", "--until", "steps=4"]) == 0
        (resumed,) = wait(identity, every=0.05, timeout=30)
        assert resumed.outcome == "succeeded", live.scheduler.logs(run=identity)
        assert (resumed.attempts, resumed.clocks.get("steps")) == (2, 4)
        (stored,) = standing("job")
        assert (stored.record.id, stored.record.seed) == (identity, 7)
    data = read(tmp_path / "machine" / "track", "job", identity)
    assert [attempt.commit for attempt in data.writers] == [first_commit, next_commit]
    points = data.points("revision", "steps")
    assert points.x.tolist() == [1, 2, 3, 4]
    assert points.y.tolist() == [1, 1, 2, 2]


def test_resume_keeps_its_previous_attempt_while_queued_for_capacity(tmp_path: Path) -> None:
    b = bench()
    spec = job(until=Until(clock="steps", value=10))
    (identity,) = submit(b.scheduler, spec, rent="l4", place=True)
    b.run(601)
    prior = b.scheduler._store.run(identity)
    b.scheduler.set_ondemand_max("l4", 0)
    request = RunRequest(
        job=spec.model_copy(update={"until": Until(clock="steps", value=20)}),
        id=identity,
        seed=0,
        resume=True,
    )
    assert submit(b.scheduler, request, rent="l4", place=True) == (identity,)
    assert b.store.run(identity).uid == prior.uid
    assert b.scheduler.read(identity).phase == "queued"
    (previous,) = b.scheduler.attempts(identity)
    assert previous.outcome == "succeeded"


def test_resumed_waiting_query_indexes_supply_and_allocation_number(tmp_path: Path) -> None:
    b = bench()
    b.service.outcome = lambda work: "failed"
    spec = job()
    (identity,) = submit(b.scheduler, spec, rent="l4", place=True)
    b.run(601)
    submit(b.scheduler, RunRequest(job=spec, id=identity, seed=0, resume=True), rent="l4")
    assert [run.id for run in b.store.waiting("l4")] == [identity]
    plan = "\n".join(query_plan(b.store, lambda: b.store.waiting("l4")))
    assert "launcher_runs_by_pool" in plan, plan
    assert "launcher_runs_by_rent" in plan, plan
    assert "Index Cond: ((run = r.id) AND (number > r.resume_after))" in plan, plan


def test_resume_can_replace_unallocated_queued_work(tmp_path: Path) -> None:
    b = bench()
    spec = job(command="first recipe")
    (identity,) = submit(b.scheduler, spec, rent="l4")
    request = RunRequest(
        job=spec.model_copy(update={"command": "fixed recipe"}), id=identity, seed=0, resume=True
    )
    assert submit(b.scheduler, request, rent="l4")[0] == identity
    b.scheduler.tick()
    b.run(601)
    assert b.scheduler.read(identity).outcome == "succeeded"
    assert b.scheduler._store.run(identity).launch.spec.command == "fixed recipe"
    assert len(b.scheduler.attempts(identity)) == 1


def test_cli_selects_the_stored_job_and_seed_from_hand_built_requests(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    b = bench()
    spec = TrainingJob(
        name="recipe",
        train=train_command,
        config=Command(command="train"),
        repo=None,
        max_hours=1,
        max_usd=Decimal(5),
        experiment="job",
        until=Until(clock="steps", value=10),
    ).plain()
    (identity,) = submit(b.scheduler, RunRequest(job=spec, seed=7), rent="l4", place=True)
    b.run(601)
    file = tmp_path / "job.py"
    file.write_text(
        "from etude.jobs import TrainingJob\nfrom tests.launch.tasks import Command, train_command\n"
        "from etude.spec import RunRequest, Until\n"
        "def training_jobs():\n"
        "    job = TrainingJob(name='recipe', train=train_command, config=Command(command='train'), repo=None, max_hours=1, max_usd=5, experiment='job', until=Until(clock='steps', value=10))\n"
        f"    return [RunRequest(job=job, seed=7, id={identity!r}), RunRequest(job=job, seed=8)]\n"
    )
    with operating(b.url, monkeypatch):
        argv = ["launch", str(file), "--seed", "7", "--resume", "--rent", "l4"]
        assert main([*argv, "--until", "steps=20", "--source", str(tmp_path / "track")]) == 0
        b.scheduler.tick()
        b.run(601)
        (stored,) = standing("job")
        assert (stored.record.id, stored.record.seed) == (identity, 7)
        assert stored.status.clocks == {"steps": 20}


def test_run_names_are_scoped_before_source_or_capacity_effects(tmp_path: Path) -> None:
    b = bench()
    first = RunRequest(job=job(experiment="one"), seed=7, id="baseline-seed-7")
    second = RunRequest(job=job(experiment="two"), seed=7, id="baseline-seed-7")
    assert submit(b.scheduler, first, rent="l4")[0] == "one/baseline-seed-7"
    assert submit(b.scheduler, second, rent="l4")[0] == "two/baseline-seed-7"
    assert [(item.experiment, item.id) for item in b.scheduler.runs()] == [
        ("one", "one/baseline-seed-7"),
        ("two", "two/baseline-seed-7"),
    ]
    counts = Counting(b.store, b.service)
    with counts.record(), pytest.raises(LauncherError, match="already admitted"):
        submit(b.scheduler, first, rent="l4", place=True)
    seen = counts.snapshot()
    assert (seen.provider, seen.bucket, seen.ssh, seen.git) == (0, 0, 0, 0)
    assert not b.scheduler.attempts("one/baseline-seed-7")
    plan = query_plan(b.store, lambda: b.store.identify_run("one/baseline-seed-7"))
    assert any("using launcher_runs_pkey" in step for step in plan), plan
