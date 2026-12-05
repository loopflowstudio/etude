"""Late bills correct evidence, while estimates keep deciding admission."""

from __future__ import annotations

from datetime import datetime, timedelta
from decimal import Decimal
from pathlib import Path

import pytest

from etude.cli import main
from etude.errors import LauncherError
from etude.launch import cli, client
from etude.launch.errors import ProviderRejected
from etude.launch.executor import Execution
from etude.launch.provisioner.machines import Allocation, Bill
from etude.launch.records import Machine, MachineTemplate, Offer, OnDemand, Session, Storage
from etude.launch.scheduler.loop import Scheduler
from etude.launch.schemas import Observation
from etude.spec import Job
from tests.launch.fake import bench


def test_bills_cover_only_their_hours_and_do_not_change_admission(tmp_path: Path) -> None:
    b = bench(tmp_path, usd_per_hour="1")
    (run,) = b.scheduler.queue(Job(command="train", max_hours=2, max_usd=Decimal(2)), rent="l4")
    b.scheduler.tick()
    held = b.store.session(b.scheduler.attempts(run)[0].session)
    b.service.seconds = 5000
    b.clock.advance(4000)
    b.service.bill = lambda session, now: Bill(  # type: ignore[method-assign]
        usd=Decimal("1.2"), through=held.planned_at + timedelta(hours=1)
    )
    b.scheduler.bill()
    status = b.scheduler.read(run)
    assert abs(status.usd - (Decimal("1.2") + Decimal(400) / 3600)) < Decimal("0.00001")
    assert status.estimated
    b.run(1100)
    ended = b.store.session(held.id)
    assert ended.ended_at is not None
    b.service.bill = lambda session, now: Bill(  # type: ignore[method-assign]
        usd=Decimal("1.6"), through=held.planned_at + timedelta(hours=2)
    )
    b.clock.advance(3600)
    b.scheduler.bill()
    assert not b.scheduler.read(run).estimated
    assert abs(b.scheduler.read(run).usd - Decimal("1.6") * 5000 / 5100) < Decimal("0.00001")
    # Idle time between completion and server cleanup belongs to the rental.
    assert b.scheduler.rentals()[0].usd == Decimal("1.6")
    assert next(r for r in b.store.rentals() if r.machine == held.machine).cap_usd == Decimal(2)


def test_a_host_without_provider_credentials_keeps_estimates_quietly(tmp_path: Path) -> None:
    b = bench(tmp_path)
    b.scheduler.rent("l4", hours=1)
    b.run(7200)

    def uncredentialed(held: Machine | OnDemand) -> Execution:
        raise LauncherError("RUNPOD_API_KEY is not set")

    other_host = Scheduler(b.store, {"runpod": uncredentialed}, clock=b.clock)
    other_host.bill()
    machine = b.store.rentals()[0].machine
    assert [d for d in other_host.diagnostics(machine=machine) if d.operation == "billing"] == []
    b.scheduler.bill()
    assert len(b.service.billing_requests) == 1


def test_unexpected_billing_setup_failure_is_diagnosed(tmp_path: Path) -> None:
    b = bench(tmp_path)
    machine = b.scheduler.rent("l4", hours=1)

    def broken_service(held: Machine | OnDemand) -> Execution:
        raise ValueError("invalid billing configuration")

    other_host = Scheduler(b.store, {"runpod": broken_service}, clock=b.clock)
    other_host.bill()

    (cost,) = other_host.rentals()
    assert cost.estimated
    (diagnostic,) = [d for d in other_host.diagnostics(machine=machine) if d.operation == "billing"]
    assert "invalid billing configuration" in diagnostic.message


def test_wait_bills_hourly_while_status_and_cancel_never_bill(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    b = bench(tmp_path, max_machines=1)
    b.service.seconds = 7200
    monkeypatch.setenv("ETUDE_HOME", str(tmp_path))
    monkeypatch.setattr(cli, "default", lambda: b.scheduler)
    monkeypatch.setattr(client, "default", lambda: b.scheduler)
    b.scheduler.rent("l4", hours=4)
    job = Job(command="true", max_hours=2, max_usd=Decimal(2))
    (cancelled,) = b.scheduler.launch(job, rent="l4")

    assert main(["status", cancelled]) == 0
    assert main(["cancel", cancelled]) == 0
    assert b.service.billing_requests == []
    b.run(1)
    (run,) = b.scheduler.launch(job, rent="l4")
    start = b.clock()
    with pytest.raises(TimeoutError):
        b.scheduler.wait(run, every=1800, timeout=3600)
    assert b.service.billing_requests == [start, start + timedelta(hours=1)]


@pytest.mark.parametrize("rate_limited_by", ["offer", "bill"])
def test_provider_rate_limit_is_shared_by_background_offers_and_bills(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, rate_limited_by: str
) -> None:
    b = bench(tmp_path)
    b.scheduler.rent("l4", hours=4)
    b.scheduler.rent("l4", hours=4)
    b.scheduler.add_ondemand(
        OnDemand(
            name="capped", template=b.store.ondemand("l4").template, max_usd_per_hour=Decimal(0)
        )
    )
    b.scheduler.queue(Job(command="true", max_hours=1, max_usd=Decimal(1)), rent="capped")
    bills = offers = 0
    fresh = b.service.offer

    def bill(session: Session, now: datetime) -> Bill | None:
        nonlocal bills
        bills += 1
        raise ProviderRejected(429, "account rate limit")

    def offer() -> Offer:
        nonlocal offers
        offers += 1
        raise ProviderRejected(429, "account rate limit")

    monkeypatch.setattr(b.service, "bill", bill)
    monkeypatch.setattr(b.service, "offer", offer)
    if rate_limited_by == "offer":
        b.scheduler.tick()
        b.scheduler.bill()
        assert (offers, bills) == (1, 0)
    else:
        b.scheduler.bill()
        b.scheduler.tick()
        assert (offers, bills) == (0, 1)

    b.run(59)
    assert offers + bills == 1
    b.run(1)
    assert offers + bills == 2
    b.run(119)
    assert offers + bills == 2
    monkeypatch.setattr(b.service, "offer", fresh)
    b.run(1)  # Successful refresh after the two-minute pause.
    monkeypatch.setattr(b.service, "offer", offer)
    b.run(60)  # Cached success expires and the next 429 starts at one minute.
    b.run(59)
    assert offers + bills == 3
    b.run(1)
    assert offers + bills == 4
    diagnostics = [d for d in b.store.diagnostics() if d.operation == "provider rate limit"]
    assert [d.observed_at for d in diagnostics] == [
        b.clock() - timedelta(minutes=5),
        b.clock() - timedelta(minutes=4),
        b.clock() - timedelta(minutes=1),
        b.clock(),
    ]


def test_unstarted_machine_is_deleted_after_configured_startup_allowance(tmp_path: Path) -> None:
    b = bench(tmp_path)
    b.scheduler.set_startup("l4", 600)

    b.service.observe = lambda session_id: Observation(  # type: ignore[method-assign]
        alive=b.service._alive(b.service.sessions[session_id]), progress=()
    )
    b.service.started = lambda session_id: False  # type: ignore[method-assign]
    (run,) = b.scheduler.launch(
        Job(command="train", max_hours=1, max_usd=Decimal(1), max_attempts=1), rent="l4"
    )
    held = b.store.session(b.scheduler.attempts(run)[0].session)
    assert held.started_at is None
    b.run(301)
    assert b.store.session(held.id).ended_at is None
    b.run(300)
    assert b.store.session(held.id).ended_at is not None
    assert b.scheduler.read(run).cause == "machine_lost_before_start"


def test_actual_create_price_replaces_quote_without_raising_cap(tmp_path: Path) -> None:
    b = bench(tmp_path)
    b.service.allocation = lambda session_id: Allocation(  # type: ignore[method-assign]
        id=session_id, address=None, usd_per_hour=Decimal("0.7"), created_at=b.clock()
    )
    (run,) = b.scheduler.launch(Job(command="train", max_hours=1, max_usd=Decimal(1)), rent="l4")
    held = b.store.session(b.scheduler.attempts(run)[0].session)
    assert next(r for r in b.store.rentals() if r.machine == held.machine).usd_per_hour == Decimal(
        "0.7"
    )
    assert next(r for r in b.store.rentals() if r.machine == held.machine).cap_usd == Decimal(
        "0.59"
    )


def test_rented_machine_requires_storage_but_not_a_private_image(tmp_path: Path) -> None:
    b = bench(tmp_path)
    job = Job(command="train", max_hours=1, max_usd=Decimal(1))
    b.scheduler.add_ondemand(
        OnDemand(name="stock", template=MachineTemplate(provider="ssh"), max_machines=2)
    )
    with pytest.raises(LauncherError, match="needs a storage"):
        b.scheduler.launch(job, rent="stock")
    with pytest.raises(LauncherError, match="needs a storage"):
        b.scheduler.rent("stock", hours=2)
    assert not b.store.runs()
    b.scheduler.add_storage(
        Storage(
            name="stock-store", bucket="journal", provider="s3", region="us-west-2", prefix="test"
        )
    )
    b.scheduler.add_ondemand(
        OnDemand(
            name="stock-ready",
            template=MachineTemplate(provider="ssh"),
            storage="stock-store",
            max_machines=2,
        )
    )
    machine = b.scheduler.rent("stock-ready", hours=2)
    held = b.store.rented_session(machine).id
    (run,) = b.scheduler.launch(job, rent="stock-ready")
    assert b.scheduler.attempts(run)[0].session == held
    assert b.store.session(held).autorun


def test_missing_autorun_setup_does_not_exclude_an_owned_host(tmp_path: Path) -> None:
    b = bench(tmp_path)
    b.scheduler.add_ondemand(
        OnDemand(name="unstored", template=MachineTemplate(provider="ssh"), max_machines=1)
    )
    b.scheduler.add_machine("host", "owned")
    job = Job(command="train", max_hours=1, max_usd=Decimal(1))
    (first,) = b.scheduler.launch(job, "host", rent="unstored")
    (second,) = b.scheduler.queue(job, "host", rent="unstored")
    b.scheduler.tick()
    assert not b.store.session(b.scheduler.attempts(first)[0].session).autorun
    assert "needs a storage" in str(b.scheduler.read(second))
    assert b.service.creates == 0
    b.run(601)
    assert b.scheduler.read(second).phase == "setting_up"


def test_unreported_start_intent_prevents_retry_after_machine_loss(tmp_path: Path) -> None:
    b = bench(tmp_path)
    (run,) = b.scheduler.launch(Job(command="train", max_hours=1, max_usd=Decimal(1)), rent="l4")
    held = b.scheduler.attempts(run)[0].session
    observe = b.service.observe
    b.service.observe = lambda session_id: observe(session_id).model_copy(  # type: ignore[method-assign]
        update={"start_unknown": True}
    )
    b.service.kill(held)
    b.scheduler.tick()
    assert b.scheduler.read(run).cause == "create_unconfirmed"
    assert b.service.creates == 1
