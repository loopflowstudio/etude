"""Queueing grows pools; launch acquires capacity before admitting executable work."""

from __future__ import annotations

from decimal import Decimal
from importlib import import_module
from pathlib import Path

import pytest

from etude.cli import main
from etude.errors import LauncherError
from etude.launch.client import launch, queue, wait
from etude.launch.database import launcher_file, upgrade
from etude.launch.errors import LaunchError, Refused
from etude.launch.records import Offer, OnDemand, Pool, Stale
from etude.launch.scheduler.loop import Scheduler
from etude.launch.schemas import Packet, Work
from etude.push import IssuerKey, ServerGrantTarget
from etude.reconciler.declarations import read_training_jobs
from etude.records import Clock
from etude.spec import Job, RunRequest, Until
from etude.storage import DirectoryStorage
from etude.train.records import ParentRun
from tests.experiments import authored
from tests.launch.fake import L4, bench, open_database
from tests.train.tracking import open_run


def job() -> Job:
    return Job(command="train", max_hours=1, max_usd=Decimal(1))


def test_queue_grows_after_restart(tmp_path: Path) -> None:
    b = bench(tmp_path, max_machines=0)
    (run,) = b.scheduler.queue(job(), rent="l4")
    b.scheduler.tick()
    assert b.scheduler.read(run).phase == "queued"
    # Previously queued rows keep their metadata but gain the corrected scheduling behavior.
    b.store._db.execute("UPDATE runs SET queued=1 WHERE id=?", (run,))
    b.scheduler.set_ondemand_max("l4", 1)
    reopened = Scheduler(
        open_database(launcher_file(tmp_path)), {"runpod": lambda held: b.service}, b.clock
    )
    reopened.tick()
    assert reopened.read(run).phase == "setting_up"
    assert b.service.creates == 1


def test_queue_needs_no_capacity(tmp_path: Path) -> None:
    b = bench(tmp_path, max_machines=0)
    b.scheduler.add_pool(Pool(name="empty"))
    (one,) = b.scheduler.queue(job(), "empty")
    b.scheduler.tick()
    ids = b.scheduler.queue(job().runs(1, 2), rent="l4")
    b.scheduler.tick()
    assert all(b.scheduler.read(id).phase == "queued" for id in (one, *ids))
    assert b.service.creates == 0


def test_rented_machine_takes_queued_runs_and_never_replaces_it(tmp_path: Path) -> None:
    b = bench(tmp_path, max_machines=1)
    machine = b.scheduler.rent("l4", hours=3)
    ids = b.scheduler.queue(job().runs(1, 2), rent="l4")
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
    b = bench(tmp_path)
    b.scheduler.rent("l4", hours=2)
    (run,) = b.scheduler.queue(job(), rent="l4")
    b.scheduler.tick()
    b.service.kill(b.scheduler.attempts(run)[0].session)  # before code starts
    b.run(1)
    b.run(1)
    assert b.scheduler.read(run).phase == "running"
    assert b.scheduler.attempts(run)[0].cause == "machine_lost_before_start"
    assert b.service.creates == 2


def test_queue_uses_an_added_machine(tmp_path: Path) -> None:
    b = bench(tmp_path)
    b.scheduler.add_machine("owned", "host")
    (run,) = b.scheduler.queue(job(), "owned", rent="l4")
    b.scheduler.tick()
    assert b.scheduler.read(run).machine == "owned"
    b.run(601)
    assert b.scheduler.read(run).outcome == "succeeded"
    assert b.service.creates == 0


@pytest.mark.parametrize("several", [False, True])
def test_cli_queue_records_the_choice(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    several: bool,
) -> None:
    b = bench(tmp_path)
    monkeypatch.setattr(import_module("etude.launch.cli"), "default", lambda: b.scheduler)
    monkeypatch.setattr(import_module("etude.launch.client"), "default", lambda: b.scheduler)
    monkeypatch.setattr(
        "etude.launch.client.standing", lambda experiment: b.scheduler.standing(experiment)
    )
    monkeypatch.setattr(import_module("etude.launch.client"), "_client", lambda: b.scheduler)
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
                "queue",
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
            line for line in capsys.readouterr().out.splitlines() if ": state from " not in line
        ]
    ]
    assert len(ids) == (2 if several else 1)
    assert all(b.scheduler.record(id).launch.autorun for id in ids)
    assert b.service.creates == 0
    b.scheduler.tick()
    assert b.service.creates == (2 if several else 1)


def test_public_queue_functions_run_locally(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("ETUDE_HOME", str(tmp_path))
    upgrade(tmp_path, development=True)
    (one,) = queue(Job(command="echo queued", max_hours=0.01, max_usd=Decimal(1)))
    assert wait(one, every=0.01, timeout=10)[0].outcome == "succeeded"
    ids = queue(Job(command="true", max_hours=0.01, max_usd=Decimal(1)).runs(1, 2))
    assert all(s.outcome == "succeeded" for s in wait(*ids, every=0.01, timeout=10))


def test_tick_moves_an_older_queue_retry(tmp_path: Path) -> None:
    b = bench(tmp_path)
    b.service.refuse = 1
    (earlier,) = b.scheduler.queue(job(), rent="l4")
    b.scheduler.tick()
    assert b.scheduler.read(earlier).phase == "queued"
    (queued,) = b.scheduler.queue(job(), rent="l4")
    b.scheduler.tick()
    assert b.service.creates == 1
    b.clock.advance(60)
    b.scheduler.tick()
    assert b.service.creates == 3
    assert b.scheduler.read(queued).phase == "setting_up"


@pytest.mark.parametrize("reason", ["limit", "owned", "price", "job", "provider"])
def test_launch_refuses_without_recording(tmp_path: Path, reason: str) -> None:
    b = bench(tmp_path, max_machines=0 if reason == "limit" else 1)
    pool: str | None = None
    rent: str | None = "l4"
    selected = job()
    expected = reason
    if reason == "owned":
        b.scheduler.add_pool(Pool(name="empty"))
        pool, rent = "empty", None
        expected = "no free machine"
    elif reason == "price":
        b.service.usd_per_hour = Decimal(999)
        # The fake on-demand has no ceiling; use a deliberately low one.
        b.scheduler.add_ondemand(
            OnDemand(name="cheap", template=L4, max_machines=1, max_usd_per_hour=Decimal(".1"))
        )
        rent = "cheap"
    elif reason == "job":
        selected = Job(command="train", max_hours=1, max_usd=Decimal(".01"))
        expected = r"max_usd 0\.01 does not cover the requested rental at \$0\.59/hour"
    elif reason == "provider":

        def unavailable() -> Offer:
            raise RuntimeError("provider has no capacity")

        b.service.offer = unavailable  # type: ignore[method-assign]
    with pytest.raises(LauncherError, match=expected + ".*etude queue"):
        b.scheduler.launch(selected.runs(1, 2), pool, rent=rent)
    assert b.store.runs() == ()
    assert b.store.sessions() == ()
    assert b.service.creates == 0


def test_launch_checks_only_first_parallel_runs_and_queue_drains(tmp_path: Path) -> None:
    b = bench(tmp_path, max_machines=1)
    ids = b.scheduler.launch(job().runs(*range(6)), rent="l4")
    assert all(s.outcome == "succeeded" for s in b.scheduler.wait(*ids, every=601))
    assert b.service.creates == 1


def test_launch_cannot_count_one_machine_twice(tmp_path: Path) -> None:
    b = bench(tmp_path, max_machines=1)
    ids = b.scheduler.launch(job().runs(1, 2), rent="l4")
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
    b = bench(tmp_path)
    monkeypatch.setattr(import_module("etude.launch.cli"), "default", lambda: b.scheduler)
    monkeypatch.setattr(import_module("etude.launch.client"), "default", lambda: b.scheduler)
    monkeypatch.setattr(
        "etude.launch.client.standing", lambda experiment: b.scheduler.standing(experiment)
    )
    monkeypatch.setattr(import_module("etude.launch.client"), "_client", lambda: b.scheduler)
    (parent,) = b.scheduler.launch(
        Job(
            command="train",
            experiment="capacity",
            max_hours=1,
            max_usd=Decimal(1),
            until=Until.parse("steps=3"),
        ),
        rent="l4",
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
        uid=b.scheduler.record(parent).uid,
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
    monkeypatch.setenv("ETUDE_CONTROLLER_LOCAL", "1")  # A forwarded command.
    monkeypatch.setenv("ETUDE_SERVER_URL", "http://127.0.0.1:8765")
    monkeypatch.setenv("ETUDE_SERVER_KEY", IssuerKey.generate().text())
    b.scheduler.set_limit("capacity", Decimal(1))
    assert main(argv) == 1
    assert "limited to $1.00" in capsys.readouterr().err
    assert [run.id for run in b.store.runs()] == [parent]
    b.scheduler.set_limit("capacity", Decimal(2))
    assert main(argv) == 0
    output = capsys.readouterr().out
    child = output.split()[0]
    record = b.scheduler.record(child)
    assert f"server: http://127.0.0.1:8765/runs/{record.uid}" in output.splitlines()
    (given,) = record.launch.spec.environment
    handed = ParentRun.model_validate_json(given.value)
    assert handed.checkpoint is not None
    assert (handed.parent.source_id, authored(handed.checkpoint.at)) == (parent_name, {"steps": 3})
    assert str(record.launch.spec.until) == "steps=7" and record.launch.autorun
    assert b.scheduler.read(child).phase == "queued"


def test_launch_refusal_records_no_run(tmp_path: Path) -> None:
    b = bench(tmp_path)
    b.service.refuse = 1
    with pytest.raises(LauncherError, match="provider refused"):
        b.scheduler.launch(job(), rent="l4")
    assert not b.store.runs()
    assert b.store.sessions()[0].refused_at is not None
    b.scheduler.tick()
    assert b.service.creates == 1


def test_queue_never_calls_provider(tmp_path: Path) -> None:
    b = bench(tmp_path)

    def unavailable() -> Offer:
        pytest.fail("queue contacted the provider")

    b.service.offer = unavailable  # type: ignore[method-assign]
    (run,) = b.scheduler.queue(job(), rent="l4")
    assert b.scheduler.read(run).phase == "queued"
    assert b.service.creates == 0


@pytest.mark.parametrize("lost_reply", [False, True])
def test_partial_launch_distinguishes_refusal_from_unknown_create(
    tmp_path: Path,
    lost_reply: bool,
) -> None:
    b = bench(tmp_path)
    create = b.service.create
    calls = 0

    def second_fails(
        packet: Packet, server_grants: dict[str, ServerGrantTarget] | None = None
    ) -> str:
        nonlocal calls
        calls += 1
        assert packet.work == () and packet.kept
        assert not b.store.runs()
        if calls == 2:
            if lost_reply:
                b.service.lose_reply = 1
            else:
                raise Refused("full")
        return create(packet, server_grants)

    b.service.create = second_fails  # type: ignore[method-assign]
    runs = job().runs(1, 2)
    if lost_reply:
        with pytest.raises(LaunchError, match="create reply unknown"):
            b.scheduler.launch(runs, rent="l4")
        assert not b.store.runs()
        confirmed, unknown = b.store.sessions()
        assert confirmed.ended_at is not None
        assert unknown.ended_at is None and unknown.refused_at is None
        assert all(not session.work() for session in b.service.sessions.values())
    else:
        first, second = b.scheduler.launch(runs, rent="l4")
        assert b.scheduler.read(first).machine is not None
        assert b.scheduler.read(first).phase in {"setting_up", "running"}
        assert b.scheduler.read(second).phase == "queued"
        assert b.store.sessions()[0].ended_at is None
    assert calls == 2


def test_launch_lock_fences_rivals_and_keeps_other_pools_working(tmp_path: Path) -> None:
    b = bench(tmp_path, max_machines=1)
    b.scheduler.add_machine("shed", "owned")
    other = Scheduler(open_database(launcher_file(tmp_path)), b.scheduler._services, b.clock)
    create = b.service.create
    queued: list[str] = []

    def competing(packet: Packet, server_grants: dict[str, ServerGrantTarget] | None = None) -> str:
        with pytest.raises(LauncherError, match="it is busy"):
            other.launch(job(), rent="l4")
        with pytest.raises(LauncherError, match="busy"):
            other.rent("l4", 1)
        queued.extend(other.queue(job(), rent="l4"))
        (local,) = other.launch(job(), "shed")
        other.tick()
        assert other.read(local).machine is not None
        assert other.read(queued[0]).machine is None
        assert packet.work == ()
        return create(packet, server_grants)

    b.service.create = competing  # type: ignore[method-assign]
    (run,) = b.scheduler.launch(job(), rent="l4")
    assert b.scheduler.read(run).machine is not None
    assert b.scheduler.read(queued[0]).machine is None
    assert b.service.creates == 1


def test_expired_launch_cannot_commit_and_orphan_is_cleaned(tmp_path: Path) -> None:
    b = bench(tmp_path)
    other = Scheduler(open_database(launcher_file(tmp_path)), b.scheduler._services, b.clock)
    create = b.service.create

    def delayed(packet: Packet, server_grants: dict[str, ServerGrantTarget] | None = None) -> str:
        receipt = create(packet, server_grants)
        b.clock.advance(301)
        other.tick()  # expired owner cannot block recovery
        return receipt

    b.service.create = delayed  # type: ignore[method-assign]
    with pytest.raises(LaunchError, match="expired") as caught:
        b.scheduler.launch(job(), rent="l4")
    assert isinstance(caught.value.__cause__, Stale)
    assert not b.store.runs()
    evidence = b.scheduler.logs(run=caught.value.runs[0])
    assert evidence.launches[0].id == caught.value.launch
    assert evidence.launches[0].state == "failed"
    assert any(
        "placement lock expired" in diagnostic.message for diagnostic in evidence.diagnostics
    )
    other.tick()
    assert b.store.sessions()[0].ended_at is not None
    assert not next(iter(b.service.sessions.values())).work()


def test_launch_uses_claimed_added_and_rented_machines(tmp_path: Path) -> None:
    b = bench(tmp_path, max_machines=1)
    reserved = b.scheduler.rent("l4", 2)
    b.scheduler.add_machine("owned", "host")
    ids = b.scheduler.launch(job().runs(1, 2), "owned", rent="l4")
    assert b.scheduler.read(ids[0]).machine == reserved
    assert b.scheduler.read(ids[1]).machine == "owned"
    assert b.service.creates == 1
    assert all(s.outcome == "succeeded" for s in b.scheduler.wait(*ids, every=601))


def test_launch_confirms_first_wave_before_delivering_any_work(tmp_path: Path) -> None:
    b = bench(tmp_path, max_machines=2)
    add = b.service.add

    def delivered(
        session_id: str,
        work: Work,
        server_grant: ServerGrantTarget | None = None,
        *,
        finish: bool = False,
    ) -> None:
        assert len(b.store.runs()) == 3
        assert b.service.creates == 2
        assert all(session.provider_id is not None for session in b.store.sessions())
        assert all(not held.packet.work for held in b.service.sessions.values())
        add(session_id, work, server_grant, finish=finish)

    b.service.add = delivered  # type: ignore[method-assign]
    first, second, later = b.scheduler.launch(
        job().runs(1, 2, 3),
        rent="l4",
    )
    assert b.scheduler.read(first).machine != b.scheduler.read(second).machine
    assert b.scheduler.read(later).machine is None
    assert len(b.service.sessions) == 2


def test_machines_lists_rented_windows_and_terminate_takes_the_machine_name(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    b = bench(tmp_path)
    monkeypatch.setattr(import_module("etude.launch.cli"), "default", lambda: b.scheduler)
    monkeypatch.setattr(import_module("etude.launch.client"), "default", lambda: b.scheduler)
    monkeypatch.setattr(
        "etude.launch.client.standing", lambda experiment: b.scheduler.standing(experiment)
    )
    monkeypatch.setattr(import_module("etude.launch.client"), "_client", lambda: b.scheduler)
    assert main(["rent", "l4", "--hours", "1"]) == 0
    (line,) = [line for line in capsys.readouterr().out.splitlines() if ": state from " not in line]
    name, ondemand, state = line.split("  ", 2)
    assert (
        ondemand == "l4" and name.startswith("l4-") and state.startswith("available, rented until ")
    )
    assert main(["ondemands"]) == 0
    assert f"rented: {name}" in capsys.readouterr().out
    assert main(["terminate", name]) == 0
    assert capsys.readouterr().out == ""  # nothing is rented now
    assert main(["machines", "--all"]) == 0
    assert f"{name}  l4  deleted, rented, ended " in capsys.readouterr().out


@pytest.mark.parametrize("queued", [False, True])
@pytest.mark.parametrize("listed", [False, True])
def test_seeded_jobs_expand_equally_for_file_and_python_clients(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, queued: bool, listed: bool
) -> None:
    b = bench(tmp_path)
    monkeypatch.setattr(import_module("etude.launch.client"), "_client", lambda: b.scheduler)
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
    submit = queue if queued else launch
    # An explicit request remains independent of the Job's declared repetitions.
    explicit = RunRequest(job=job, id="chosen/explicit", seed=42, params={"width": 64})
    ids = submit([job, explicit] if listed else job, rent="l4")
    records = [b.scheduler.record(identity) for identity in ids]
    assert [(record.id, record.seed) for record in records[:2]] == [
        (request.id, request.seed) for request in expected
    ]
    if listed:
        assert (records[2].id, records[2].seed, records[2].launch.params) == (
            "chosen/explicit",
            42,
            {"width": 64},
        )


@pytest.mark.parametrize("queued", [False, True])
def test_singular_python_clients_use_the_jobs_declared_seed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, queued: bool
) -> None:
    b = bench(tmp_path)
    monkeypatch.setattr(import_module("etude.launch.client"), "_client", lambda: b.scheduler)
    submit = queue if queued else launch
    (identity,) = submit(
        Job(command="train", name="single", seeds=(7,), max_hours=1, max_usd=Decimal(1)), rent="l4"
    )
    record = b.scheduler.record(identity)
    assert (record.id, record.seed) == ("single@7", 7)


def test_launch_queues_an_unplaceable_first_run_and_places_a_later_one(tmp_path: Path) -> None:
    b = bench(tmp_path, max_machines=1)
    expensive = job().model_copy(update={"max_usd": Decimal("0.01")})
    ids = b.scheduler.launch(
        [RunRequest(id="too-small", job=expensive), RunRequest(id="fits", job=job())], rent="l4"
    )
    assert ids == ("too-small", "fits")
    assert b.scheduler.read("too-small").phase == "queued"
    assert b.scheduler.read("fits").machine is not None
    assert b.service.creates == 1
