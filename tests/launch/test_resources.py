"""Allocation and billing examples without booting a machine."""

from datetime import UTC, datetime, timedelta
from decimal import Decimal
from math import inf

import pytest
from pydantic import ValidationError

from etude.launch.records import CPU, GPU, Capacity, Machine, PlacementWait, Rental
from etude.launch.scheduler.costs import Place, PlaceBudget, group_shares, run_share, shared_limits
from etude.launch.scheduler.resources import (
    ResolvedAllocation,
    UsageVector,
    effective_capacity,
    resolve_allocation,
)
from etude.push import MachineGPU, MachineHardware
from etude.server.billing import billing_hours
from etude.spec import Resources

CAPACITY = Capacity(vram_gb=90, ram_gb=140, vcpus=24)
START = datetime(2026, 12, 5, tzinfo=UTC)
END = START + timedelta(hours=1)


def test_offer_and_observation_supply_per_machine_capacity() -> None:
    offer = GPU(id="L4", count=2, vram_gb=24, min_memory_gb=80, min_vcpus=16)
    assert effective_capacity(None, offer=offer) == Capacity(vram_gb=45.6, ram_gb=72, vcpus=16)
    observed = MachineHardware(
        cpus=8, accelerator="cuda", gpus=(MachineGPU(name="L4", count=2, memory_gb=22.5),)
    )
    assert effective_capacity(None, observed=observed, offer=offer) == Capacity(
        vram_gb=42.75, ram_gb=72, vcpus=8
    )
    # A limit can replace headroom, but not conjure capacity on a smaller host.
    explicit = Capacity(vram_gb=48, ram_gb=76, vcpus=12)
    assert effective_capacity(explicit, observed=observed, offer=offer) == Capacity(
        vram_gb=45, ram_gb=76, vcpus=8
    )
    metal = MachineHardware(accelerator="metal", gpus=(MachineGPU(name="M4"),), memory_gb=64)
    assert effective_capacity(None, observed=metal) == Capacity(ram_gb=57.6)
    assert effective_capacity(None, offer=CPU(flavor="cpu3c", vcpus=3)) == Capacity(
        vram_gb=0, vcpus=3
    )


@pytest.mark.parametrize("footprint", [Resources(vram_gb=10), Resources(ram_gb=20)])
def test_unreported_capacity_allocates_the_whole_machine(footprint: Resources) -> None:
    cap = Capacity(vcpus=24)
    assert (
        resolve_allocation(footprint, cap)
        == resolve_allocation(None, cap)
        == ResolvedAllocation(resources=Resources(exclusive=True, vcpus=24), cost_weight=Decimal(1))
    )


def test_exclusive_floors_and_partial_defaults() -> None:
    assert resolve_allocation(Resources(vram_gb=120, exclusive=True), CAPACITY) == PlacementWait(
        message="job requests 120 GiB VRAM, but the machine has 90 usable GiB VRAM",
        blocked=True,
    )
    assert resolve_allocation(Resources(vram_gb=88, exclusive=True), CAPACITY) == (
        resolve_allocation(None, CAPACITY)
    )
    assert resolve_allocation(Resources(vram_gb=10), CAPACITY) == ResolvedAllocation(
        resources=Resources(vram_gb=10, vcpus=2), cost_weight=Decimal("0.111111")
    )
    assert resolve_allocation(Resources(ram_gb=35), CAPACITY) == ResolvedAllocation(
        resources=Resources(ram_gb=35, vcpus=6), cost_weight=Decimal("0.25")
    )
    assert resolve_allocation(Resources(vram_gb=1), CAPACITY) == ResolvedAllocation(
        resources=Resources(vram_gb=1, vcpus=1), cost_weight=Decimal("0.041667")
    )
    with pytest.raises(ValidationError, match="positive VRAM, RAM or vCPU"):
        Resources(vram_gb=0)


def test_mixed_allocations_fill_cpu_before_vram_and_ram() -> None:
    queue = (
        [Resources(vram_gb=20, ram_gb=24, vcpus=6)] * 2
        + [Resources(vram_gb=10)] * 4
        + [Resources(vram_gb=2, ram_gb=4, vcpus=1)] * 4
    )
    used = UsageVector()
    weights = []
    for request in queue:
        allocation = resolve_allocation(request, CAPACITY)
        assert isinstance(allocation, ResolvedAllocation)
        reserved = used.try_reserve(allocation.resources, CAPACITY)
        assert reserved is not None
        used = reserved
        weights.append(allocation.cost_weight)
    assert weights == [Decimal("0.25")] * 2 + [Decimal("0.111111")] * 4 + [Decimal("0.041667")] * 4
    assert used == UsageVector(vram_gb=88, ram_gb=64, vcpus=24)
    assert used.dominant_utilization(CAPACITY) == 1
    assert used.try_reserve(Resources(vcpus=1), CAPACITY) is None
    assert used.try_reserve(None, CAPACITY) is None
    assert UsageVector.from_attempts([None]).try_reserve(queue[0], CAPACITY) is None


def test_exact_memory_fit_tolerates_float_representation() -> None:
    cap = Capacity(vram_gb=0.3)
    part = Resources(vram_gb=0.1)
    used = UsageVector.from_attempts([part, part])
    full = used.try_reserve(part, cap)
    assert full is not None
    assert full.try_reserve(part, cap) is None


def test_dollar_limits_group_by_budget_per_weight() -> None:
    budgets = {
        "large": PlaceBudget(seconds=5000, usd=Decimal("1.50"), weight=Decimal("0.75")),
        "small": PlaceBudget(seconds=5000, usd=Decimal("0.50"), weight=Decimal("0.25")),
        "later": PlaceBudget(seconds=5000, usd=Decimal(2), weight=Decimal("0.50")),
    }
    limits = shared_limits(budgets, Decimal(3), START, (), reservation_hours=0)
    assert limits == {"large": 3600, "small": 3600, "later": 4800}
    places = [budgets[run].project(run, START, seconds) for run, seconds in limits.items()]
    assert group_shares(places, Decimal(3), START, (), reservation_hours=0) == {
        run: budget.usd for run, budget in budgets.items()
    }


def test_dollar_limits_settle_on_each_runs_work_second() -> None:
    places = {
        "timed": PlaceBudget(seconds=10, usd=Decimal("0.75"), weight=Decimal(1), startup=0.5),
        "dollars": PlaceBudget(seconds=inf, usd=Decimal("1.25"), weight=Decimal(1)),
    }
    assert shared_limits(places, Decimal(3600), START, (), reservation_hours=0) == {
        "timed": 1,
        "dollars": 2,
    }


def test_rounded_dollar_limit_falls_back_to_the_last_funded_increment() -> None:
    places = {
        "timed": PlaceBudget(seconds=10000, usd=Decimal("2.50"), weight=Decimal(1), startup=0.5)
    }
    assert shared_limits(places, Decimal(2), START, (), reservation_hours=1) == {"timed": 3599}


def test_free_placement_gives_each_run_its_time_cap() -> None:
    places = {
        "short": PlaceBudget(seconds=30, usd=Decimal("Infinity"), weight=Decimal(1)),
        "long": PlaceBudget(seconds=60, usd=Decimal("0.01"), weight=Decimal(2)),
    }
    assert shared_limits(places, Decimal(0), START, (), reservation_hours=0) == {
        "short": 30,
        "long": 60,
    }


def test_weighted_bills_and_run_spend_keep_one_share_across_a_retry() -> None:
    machine = Machine(name="gpu", kind="rented", claimed_at=START, deleted_at=END)
    rental = Rental(machine="gpu", usd_per_hour=Decimal(3), deadline=END, cap_usd=Decimal(3))
    retry = START + timedelta(minutes=15)
    places = (
        Place(run="large", start=START, active_until=retry, held_until=END, weight=Decimal("0.50")),
        Place(run="large", start=retry, active_until=END, held_until=END, weight=Decimal("0.20")),
        Place(run="small", start=START, active_until=END, held_until=END, weight=Decimal("0.25")),
    )
    usd = {each.run: each.usd for each in billing_hours(rental, machine, places, END)}
    assert usd == {"large": Decimal(2), "small": Decimal(1)}
    assert sum(usd.values()) == rental.cap_usd
    assert {run: run_share(run, places, rental, machine).usd for run in usd} == usd
