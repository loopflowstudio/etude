"""Paid windows, acquisition history and allocations stay distinct to callers."""

from __future__ import annotations

from decimal import Decimal
from pathlib import Path

import pytest

from etude.cli import main
from etude.errors import LauncherError
from etude.launch.records import Capacity, Pool
from etude.launch.schemas import Finished
from etude.server.provisioner import rent_requested
from etude.spec import Job, Resources
from tests.launch.counting import Counting, Counts
from tests.launch.fake import bench, submit
from tests.served import operating


def test_rent_refuses_a_pool_without_external_calls(tmp_path: Path) -> None:
    b = bench()
    b.join("bench")
    counting = Counting(b.store, b.service)
    with counting.record(), pytest.raises(LauncherError, match="no on-demand named 'bench'"):
        b.scheduler.rent("bench", 1)
    assert counting.snapshot() == Counts(database=3)
    assert b.store.rentals() == ()
    assert b.store.sessions() == ()


def test_commands_rent_and_terminate_by_machine_name(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    b = bench()
    with operating(b.url, monkeypatch):
        assert main(["rent", "l4", "--hours", "1"]) == 0
        (request,) = b.store.rental_requests(b.clock())
        assert request.id in capsys.readouterr().out
        assert b.service.creates == 0
        rent_requested(b.store, b.scheduler, b.clock)
        (machine,) = b.scheduler.machines("l4")
        assert machine.kind == "rented" and machine.provider == "fake"
        assert machine.claimed_at == b.clock.now
        assert machine.provider_id is not None and machine.address is None
        assert main(["ondemands"]) == 0
        assert "rented: " + machine.name in capsys.readouterr().out
        job = Job(command="train", max_hours=1, max_usd=Decimal(1))
        (run,) = submit(b.scheduler, job, rent="l4", place=True)
        assert b.store.machine_busy(machine.name)
        b.run(601)
        assert b.scheduler.read(run).outcome == "succeeded"
        assert main(["terminate", machine.name]) == 0
        assert b.store.machine(machine.name).deleted_at is None
        b.scheduler.tick()
    assert b.store.machine(machine.name).deleted_at is not None
    assert b.store.rentals()[0].deadline > b.clock.now
    assert not b.store.machine_busy(machine.name)


def test_machine_allocation_outlives_its_session(tmp_path: Path) -> None:
    b = bench(max_machines=1)
    machine = b.scheduler.rent("l4", 1)
    (run,) = submit(b.scheduler, Job(command="train", max_hours=1, max_usd=Decimal(1)), rent="l4")
    b.scheduler.tick()
    attempt = b.scheduler.attempts(run)[0]
    # Retained history can hold an unfinished allocation from an older session.
    # The current session's empty attempt list must not make that machine free.
    b.store._db.execute(
        """INSERT INTO sessions(id,machine,planned_at,ended_at,autorun,storage)
        SELECT 'earlier',machine,planned_at,%s,autorun,storage FROM sessions WHERE id=%s""",
        (b.clock(), attempt.session),
    )
    b.store._db.execute("UPDATE launcher_attempts SET session='earlier' WHERE id=%s", (attempt.id,))
    ondemand = b.store.ondemand("l4")
    counting = Counting(b.store, b.service)
    with counting.record():
        assert b.scheduler._idle_sessions(ondemand, b.clock.now) == []
    assert counting.snapshot() == Counts(database=3)
    assert b.store.machine_busy(machine)


def test_added_session_reuses_capacity_without_a_paid_window(tmp_path: Path) -> None:
    b = bench()
    b.join("bench")
    b.store.set_pool(Pool(name="bench", capacity=Capacity(vcpus=2)))
    shared = Job(command="train", max_hours=1, resources=Resources(vcpus=1))
    (first,) = submit(b.scheduler, shared, "bench")
    b.scheduler.tick()
    attempt = b.scheduler.attempts(first)[0]
    # Recover after completion was recorded but before session cleanup happened.
    b.store.finish(
        attempt,
        Finished(
            finished_at=b.clock.now,
            outcome="succeeded",
            cause=None,
            clocks={},
            outputs=(),
            exit_code=None,
        ),
    )
    (second,) = submit(b.scheduler, shared, "bench")
    with b.store.lock("bench", b.clock) as acquired:
        assert acquired
        b.scheduler._plan(b.store.pool("bench"), b.clock.now)
    placed = b.scheduler.attempts(second)[0]
    assert placed.machine == "bench" and placed.session == attempt.session
    assert b.store.rental_for(b.store.session(placed.session)) is None
    assert b.service.creates == 0
