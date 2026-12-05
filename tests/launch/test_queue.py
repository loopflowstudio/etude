"""Launch records work without capacity and the provisioner places it later."""

from __future__ import annotations

from decimal import Decimal
from pathlib import Path

import pytest

from etude.cli import main
from etude.launch.client import launch, wait
from etude.launch.records import Offer, Pool
from etude.reconciler.declarations import read_training_jobs
from etude.records import Clock
from etude.spec import Job, RunRequest, Until
from etude.storage import DirectoryStorage
from etude.train.records import ParentRun
from tests.experiments import authored
from tests.launch.fake import bench, set_ceiling, submit
from tests.served import operating, served
from tests.train.tracking import open_run


def job() -> Job:
    return Job(command="train", max_hours=1, max_usd=Decimal(1))


def test_queue_needs_no_capacity(tmp_path: Path) -> None:
    b = bench(max_machines=0)
    b.scheduler.add_pool(Pool(name="empty"))
    (one,) = submit(b.scheduler, job(), "empty")
    b.scheduler.tick()
    ids = submit(b.scheduler, job().runs(1, 2), rent="l4")
    b.scheduler.tick()
    assert all(b.scheduler.read(id).phase == "queued" for id in (one, *ids))
    assert b.service.creates == 0


def test_rented_machine_takes_queued_runs_and_never_replaces_it(tmp_path: Path) -> None:
    b = bench(max_machines=1)
    machine = b.scheduler.rent("l4", hours=3)
    ids = submit(b.scheduler, job().runs(1, 2), rent="l4")
    b.scheduler.tick()
    assert b.scheduler.read(ids[0]).machine == machine
    assert b.scheduler.read(ids[1]).phase == "queued"
    b.run(601)
    b.run(601)
    assert all(b.scheduler.read(id).outcome == "succeeded" for id in ids)
    assert {a.machine for id in ids for a in b.scheduler.attempts(id)} == {machine}
    assert b.service.creates == 1
    assert b.store.machine(machine).deleted_at is None
    b.scheduler.terminate(machine)


def test_queue_retry_replaces_lost_capacity(tmp_path: Path) -> None:
    b = bench()
    b.scheduler.rent("l4", hours=2)
    (run,) = submit(b.scheduler, job(), rent="l4")
    b.scheduler.tick()
    b.service.kill(b.scheduler.attempts(run)[0].session)  # before code starts
    b.run(1)
    b.run(1)
    assert b.scheduler.read(run).phase == "running"
    assert b.scheduler.attempts(run)[0].cause == "machine_lost_before_start"
    assert b.service.creates == 2


def test_queue_uses_an_added_machine(tmp_path: Path) -> None:
    b = bench()
    b.join("owned")
    (run,) = submit(b.scheduler, job(), "owned", rent="l4")
    b.scheduler.tick()
    assert b.scheduler.read(run).machine == "owned"
    b.run(601)
    assert b.scheduler.read(run).outcome == "succeeded"
    assert b.service.creates == 0


@pytest.mark.parametrize("several", [False, True])
def test_cli_launch_records_the_choice(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    several: bool,
) -> None:
    b = bench()
    with operating(b.url, monkeypatch):
        path = tmp_path / "job.py"
        path.write_text(
            r"""from etude.jobs import TrainingJob
from tests.launch.tasks import Command, RUNTIME, train_command
from etude.spec import Job, RunRequest
def training_jobs(): return TrainingJob(train=train_command, runtime=RUNTIME, config=Command(command="train"), max_hours=1, max_usd=1, name="base", repo=None)"""
            + (".runs(1, 2)" if several else "")
        )
        assert (
            main(
                [
                    "launch",
                    str(path),
                    "--rent",
                    "l4",
                    "--source",
                    str(tmp_path / "track"),
                ]
            )
            == 0
        )
        ids = [
            line.split()[0]
            for line in [
                line
                for line in capsys.readouterr().out.splitlines()
                if ": state from " not in line and not line.startswith("server:")
            ]
        ]
        assert len(ids) == (2 if several else 1)
        assert all(b.scheduler._store.run(id).launch.autorun for id in ids)
        assert b.service.creates == 0
        b.scheduler.tick()
        assert b.service.creates == (2 if several else 1)


def test_public_launch_runs_on_the_default_pool(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    with served(tmp_path, monkeypatch):
        (one,) = launch(
            Job(command="echo queued", experiment="demo", max_hours=0.01, max_usd=Decimal(1))
        )
        assert wait(one, every=0.05, timeout=30)[0].outcome == "succeeded"
        ids = launch(
            Job(command="true", experiment="demo", max_hours=0.01, max_usd=Decimal(1)).runs(1, 2)
        )
        assert all(s.outcome == "succeeded" for s in wait(*ids, every=0.05, timeout=30))


def test_tick_moves_an_older_queue_retry(tmp_path: Path) -> None:
    b = bench()
    b.service.refuse = 1
    (earlier,) = submit(b.scheduler, job(), rent="l4")
    b.scheduler.tick()
    assert b.scheduler.read(earlier).phase == "queued"
    (queued,) = submit(b.scheduler, job(), rent="l4")
    b.scheduler.tick()
    assert b.service.creates == 1
    b.clock.advance(60)
    b.scheduler.tick()
    assert b.service.creates == 3
    assert b.scheduler.read(queued).phase == "setting_up"


def test_launch_checks_only_first_parallel_runs_and_queue_drains(tmp_path: Path) -> None:
    b = bench(max_machines=1)
    ids = submit(b.scheduler, job().runs(*range(6)), rent="l4", place=True)
    assert all(s.outcome == "succeeded" for s in b.scheduler.wait(*ids, every=601))
    assert b.service.creates == 1


def test_launch_cannot_count_one_machine_twice(tmp_path: Path) -> None:
    b = bench(max_machines=1)
    ids = submit(b.scheduler, job().runs(1, 2), rent="l4", place=True)
    assert b.scheduler.read(ids[0]).machine is not None
    assert b.scheduler.read(ids[1]).phase == "queued"
    assert b.service.creates == 1


@pytest.mark.parametrize("named_source", [False, True], ids=["path", "named-bucket"])
def test_cli_continue_waits_without_capacity(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    named_source: bool,
) -> None:
    b = bench()
    with operating(b.url, monkeypatch):
        (parent,) = submit(
            b.scheduler,
            Job(
                command="train",
                experiment="capacity",
                max_hours=1,
                max_usd=Decimal(1),
                until=Until.parse("steps=3"),
            ),
            rent="l4",
            place=True,
        )
        b.run(601)
        # What the parent's job recorded, as tracking keeps it in its runs directory.
        weights = tmp_path / "weights.pt"
        weights.write_bytes(b"weights")
        parent_name = parent.rsplit("/", 1)[-1]
        tracked = open_run(
            experiment="capacity",
            clocks=[Clock(name="steps", kind="step", meaning="steps")],
            run=parent_name,
            uid=b.scheduler._store.run(parent).uid,
            directory=tmp_path,
        )
        tracked.checkpoint(weights, steps=3)
        tracked.finish()
        b.scheduler.set_ondemand_max("l4", 0)
        source = str(tmp_path)
        if named_source:
            monkeypatch.setenv("ETUDE_HOME", str(tmp_path))
            monkeypatch.chdir(tmp_path)
            stores = {("s3://bucket/prefix", "us-west-2"): DirectoryStorage(tmp_path)}
            monkeypatch.setattr(
                "etude.storage.storage_from_uri", lambda uri, *, region=None: stores[uri, region]
            )
            source = "test"
        argv = ["continue", "--run", parent, "--until", "steps=7", "--source", source]
        set_ceiling(b.scheduler, "capacity", Decimal(1))
        assert main(argv) == 1
        assert "limited to $1.00" in capsys.readouterr().err
        assert [run.id for run in b.store.runs()] == [parent]
        set_ceiling(b.scheduler, "capacity", Decimal(2))
        assert main(argv) == 0
        output = capsys.readouterr().out
        child = output.split()[0]
        record = b.scheduler._store.run(child)
        (given,) = record.launch.spec.environment
        handed = ParentRun.model_validate_json(given.value)
        assert handed.checkpoint is not None
        assert (handed.parent.source_id, authored(handed.checkpoint.at)) == (
            parent_name,
            {"steps": 3},
        )
        assert str(record.launch.spec.until) == "steps=7" and record.launch.autorun
        assert b.scheduler.read(child).phase == "queued"


def test_queue_never_calls_provider(tmp_path: Path) -> None:
    b = bench()

    def unavailable() -> Offer:
        pytest.fail("queue contacted the provider")

    b.service.offer = unavailable  # type: ignore[method-assign]
    (run,) = submit(b.scheduler, job(), rent="l4")
    assert b.scheduler.read(run).phase == "queued"
    assert b.service.creates == 0


def test_launch_uses_claimed_added_and_rented_machines(tmp_path: Path) -> None:
    b = bench(max_machines=1)
    reserved = b.scheduler.rent("l4", 2)
    b.join("owned")
    ids = submit(b.scheduler, job().runs(1, 2), "owned", rent="l4", place=True)
    assert b.scheduler.read(ids[0]).machine == "owned"
    assert b.scheduler.read(ids[1]).machine == reserved
    assert b.service.creates == 1
    assert all(s.outcome == "succeeded" for s in b.scheduler.wait(*ids, every=601))


@pytest.mark.parametrize("listed", [False, True])
def test_seeded_jobs_expand_equally_for_file_and_python_clients(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, listed: bool
) -> None:
    b = bench()
    with operating(b.url, monkeypatch):
        file = tmp_path / "chosen.py"
        file.write_text(
            r"""from etude.jobs import TrainingJob
from tests.launch.tasks import Command, RUNTIME, train_command
from etude.spec import Job
def training_jobs() -> Job:
    return TrainingJob(train=train_command, runtime=RUNTIME, config=Command(command="train"), name="baseline", seeds=(0, 7), max_hours=1, max_usd=1, repo=None)
"""
        )
        expected = read_training_jobs(file)
        job = expected[0].job
        # An explicit request remains independent of the Job's declared repetitions.
        explicit = RunRequest(job=job, id="chosen/explicit", seed=42, params={"width": 64})
        ids = launch([job, explicit] if listed else job, rent="l4")
        records = [b.scheduler._store.run(identity) for identity in ids]
        assert [(record.id, record.seed) for record in records[:2]] == [
            (request.id, request.seed) for request in expected
        ]
        if listed:
            assert (records[2].id, records[2].seed, records[2].launch.params) == (
                "chosen/explicit",
                42,
                {"width": 64},
            )


def test_singular_python_launch_uses_the_jobs_declared_seed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    b = bench()
    with operating(b.url, monkeypatch):
        (identity,) = launch(
            Job(
                command="train",
                experiment="lab",
                name="single",
                seeds=(7,),
                max_hours=1,
                max_usd=Decimal(1),
            ),
            rent="l4",
        )
        record = b.scheduler._store.run(identity)
        assert (record.id, record.seed) == ("lab/single@7", 7)


def test_launch_queues_an_unplaceable_first_run_and_places_a_later_one(tmp_path: Path) -> None:
    b = bench(max_machines=1)
    b.scheduler.set_startup("l4", 120)
    expensive = job().model_copy(update={"max_usd": Decimal("0.01")})
    ids = submit(
        b.scheduler,
        [RunRequest(id="too-small", job=expensive), RunRequest(id="fits", job=job())],
        rent="l4",
        place=True,
    )
    assert ids == ("fixture/too-small", "fixture/fits")
    assert b.scheduler.read(ids[0]).phase == "queued"
    assert b.scheduler.read(ids[1]).machine is not None
    assert b.service.creates == 1
