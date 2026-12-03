"""Several runs at once on one machine: placement, cost split, cancel and outputs."""

from __future__ import annotations

import time
from datetime import timedelta
from decimal import Decimal
from pathlib import Path

import pytest

from etude.errors import LauncherError
from etude.launch.database import launcher_file
from etude.launch.executor import ProviderService
from etude.launch.executor import local as local_service
from etude.launch.listing import show_quote
from etude.launch.provisioner.machines import Safeguards
from etude.launch.records import Machine, OnDemand, Pool
from etude.launch.scheduler.loop import Scheduler
from etude.spec import Job, RunRequest
from tests.launch.counting import Counting, Counts
from tests.launch.fake import L4, bench, open_database, output_bytes

JOB = Job(command="train", max_hours=1, max_usd=Decimal(1))
UNFUNDED = r"max_usd .* does not cover the requested rental at \$"


def _hours_usd(seconds: int, price: str = "0.59") -> Decimal:
    return Decimal(price) * seconds / 3600


def test_a_machine_takes_waiting_runs_up_to_its_slots(tmp_path: Path) -> None:
    b = bench(tmp_path, max_machines=2, slots=2)
    runs = [
        b.scheduler.queue(JOB.model_copy(update={"name": f"r{i}"}), rent="l4")[0] for i in range(3)
    ]
    b.scheduler.tick()
    machines = [b.scheduler.read(run).machine for run in runs]
    assert machines[0] == machines[1] != machines[2]  # the first fills both slots of one
    assert len(b.scheduler.machines("l4")) == 2
    b.run(1)
    shared = [b.scheduler.read(run) for run in runs]
    assert [s.phase for s in shared] == ["running"] * 3
    assert [s.shared for s in shared] == [2, 2, 1]
    assert "shared by 2 runs" in str(shared[0])
    b.run(600)
    assert [b.scheduler.read(run).outcome for run in runs] == ["succeeded"] * 3


@pytest.mark.parametrize("queued", [False, True], ids=["launch", "queue"])
@pytest.mark.parametrize("kept", [False, True], ids=["new", "live"])
def test_shared_dollar_only_runs_fund_one_rental_together(
    tmp_path: Path, queued: bool, kept: bool
) -> None:
    b = bench(tmp_path, max_machines=2, slots=2, usd_per_hour="2")
    b.scheduler.set_startup("l4", 900)
    b.service.seconds = 11 * 3600
    machine = b.scheduler.rent("l4", hours=24) if kept else None
    request = Job(command="train", max_usd=Decimal(10))
    requests = request.runs(1, 2)
    quote = b.scheduler.quote(requests, rent="l4")
    assert [(q.funded_seconds, q.max_usd) for q in quote.machines] == [(36000, Decimal(10))] * 2
    assert [q.machine for q in quote.machines] == [machine] * 2
    submit = b.scheduler.queue if queued else b.scheduler.launch
    runs = submit(requests, rent="l4")
    b.scheduler.tick()
    (rental,) = b.store.rentals()
    assert rental.deadline == b.clock() + timedelta(hours=24 if kept else 10)
    assert quote.max_usd == Decimal(20)
    assert rental.cap_usd == (Decimal(48) if kept else Decimal(20))

    b.run(10 * 3600)
    for run in runs:
        (attempt,) = b.scheduler.attempts(run)
        assert (attempt.outcome, attempt.machine, attempt.limit_seconds) == (
            "over_budget",
            rental.machine,
            36000,
        )
        assert b.scheduler.read(run).usd == 10
    assert b.service.creates == 1


def test_shared_dollar_only_runs_fund_different_durations(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    b = bench(tmp_path, slots=2, usd_per_hour="2")
    b.service.seconds = 8 * 3600
    short = Job(command="train", max_usd=Decimal(4))
    long = Job(command="train", max_usd=Decimal(10))
    requests = [*short.runs(1), *long.runs(2)]
    quote = b.scheduler.quote(requests, rent="l4")
    show_quote(quote)
    output = capsys.readouterr().out
    assert "planned rental cost $4.00, up to 4 hours" in output
    assert "planned rental cost $10.00, up to 7 hours" in output
    first, second = b.scheduler.launch(requests, rent="l4")
    (rental,) = b.store.rentals()
    assert rental.deadline == b.clock() + timedelta(hours=7)
    assert rental.cap_usd == Decimal(14)
    b.run(4 * 3600)
    assert b.scheduler.read(first).outcome == "over_budget"
    assert b.scheduler.read(second).phase == "running"
    b.run(3 * 3600)
    for run, hours, budget in [(first, 4, 4), (second, 7, 10)]:
        (attempt,) = b.scheduler.attempts(run)
        assert attempt.limit_seconds == hours * 3600 and attempt.outcome == "over_budget"
        assert b.scheduler.read(run).usd == budget


def test_shared_dollar_only_runs_fund_a_whole_reservation(tmp_path: Path) -> None:
    b = bench(tmp_path, slots=2, usd_per_hour="2")
    provider = ProviderService(
        lambda _: b.service, Safeguards(reservation_hours=1), startup_seconds=1800
    )
    scheduler = Scheduler(b.store, {"runpod": provider}, b.clock)
    job = Job(command="train", max_usd=Decimal("1.50"))
    quote = scheduler.quote(job.runs(1, 2), rent="l4")
    assert [(q.funded_seconds, q.max_usd) for q in quote.machines] == [(3600, Decimal(1))] * 2
    scheduler.launch(job.runs(1, 2), rent="l4")
    (rental,) = b.store.rentals()
    assert rental.deadline == b.clock() + timedelta(hours=1)
    assert rental.cap_usd == quote.max_usd == Decimal(2)


def test_dollar_only_run_shares_a_timed_peers_rounded_reservation(tmp_path: Path) -> None:
    b = bench(tmp_path, slots=2, usd_per_hour="2")
    provider = ProviderService(
        lambda _: b.service, Safeguards(reservation_hours=1), startup_seconds=900
    )
    scheduler = Scheduler(b.store, {"runpod": provider}, b.clock)
    timed = Job(command="train", max_hours=1, max_usd=Decimal(3))
    dollar_only = Job(command="train", max_usd=Decimal("1.60"))
    requests = [*timed.runs(1), *dollar_only.runs(2)]
    quote = scheduler.quote(requests, rent="l4")
    assert [q.max_usd for q in quote.machines] == [Decimal("2.40"), Decimal("1.60")]
    _, second = scheduler.launch(requests, rent="l4")
    (rental,) = b.store.rentals()
    assert rental.cap_usd == quote.max_usd == Decimal(4)
    assert rental.deadline == b.clock() + timedelta(hours=1.25)
    (attempt,) = scheduler.attempts(second)
    assert attempt.limit_seconds == 3600


def test_dollar_only_queue_fills_a_cancelled_runs_slot_at_its_share(tmp_path: Path) -> None:
    b = bench(tmp_path, max_machines=1, slots=2, usd_per_hour="2")
    b.service.seconds = 25 * 3600
    job = Job(command="train", max_usd=Decimal(10))
    first, peer, waiting = b.scheduler.launch(job.runs(1, 2, 3), rent="l4")
    (rental,) = b.store.rentals()
    assert rental.deadline == b.clock() + timedelta(hours=15)
    assert b.scheduler.read(waiting).phase == "queued"

    b.run(2 * 3600)
    b.scheduler.cancel(first)
    b.scheduler.tick()
    with Counting(b.store, b.service).record() as counting:
        b.scheduler.tick()
    assert counting.snapshot() == Counts(provider=1, bucket=2, database=61)
    (joined,) = b.scheduler.attempts(waiting)
    assert joined.machine == rental.machine and joined.limit_seconds == (10 * 3600 + 1200)
    assert b.scheduler.read(peer).phase == "running"
    assert b.scheduler.read(first).outcome == "cancelled"
    b.run(5 * 3600)
    assert b.scheduler.read(waiting).phase == "running"
    b.run(3 * 3600)
    ended, retry = b.scheduler.attempts(peer)
    assert ended.outcome == "lost" and retry.machine == rental.machine
    assert retry.limit_seconds == 9000
    assert b.service.creates == 1


def test_dollar_only_attempt_retries_in_place_after_a_later_join(tmp_path: Path) -> None:
    b = bench(tmp_path, slots=2, usd_per_hour="2")
    b.service.seconds = 25 * 3600
    machine = b.scheduler.rent("l4", hours=24)
    job = Job(command="train", max_usd=Decimal(10))
    (first,) = b.scheduler.queue(job.runs(1), rent="l4")
    b.scheduler.tick()
    b.run(3600)
    (peer,) = b.scheduler.queue(job.runs(2), rent="l4")
    b.scheduler.tick()

    b.run(4 * 3600)
    ended, retry = b.scheduler.attempts(first)
    assert (ended.outcome, ended.limit_seconds) == ("lost", 5 * 3600)
    assert retry.machine == ended.machine == machine
    assert b.scheduler.read(peer).phase == "running"
    assert b.service.creates == 1
    (message,) = (
        d.message
        for d in b.scheduler.diagnostics(run=first)
        if d.attempt == ended.id and d.operation == "execution"
    )
    assert "attempt reached its limit with dollars left" in message
    assert "rental deadline reached" not in message


def test_waiting_timed_run_extends_a_dollar_only_rental_by_its_hours(tmp_path: Path) -> None:
    b = bench(tmp_path, max_machines=1, usd_per_hour="2")
    b.scheduler.set_startup("l4", 900)
    first = Job(command="train", max_usd=Decimal(4))
    waiting = Job(command="train", max_hours=1, max_usd=Decimal(20))
    requests = [*first.runs(1), *waiting.runs(2)]
    quote = b.scheduler.quote(requests, rent="l4")
    assert quote.max_usd == Decimal("6.50")
    active, later = b.scheduler.launch(requests, rent="l4")
    (rental,) = b.store.rentals()
    assert rental.deadline == b.clock() + timedelta(hours=3.25)
    assert rental.cap_usd == quote.max_usd
    assert b.scheduler.attempts(active)[0].limit_seconds == 7200
    assert b.scheduler.read(later).phase == "queued"


def test_dollar_only_stop_is_terminal_below_a_full_reservation(tmp_path: Path) -> None:
    b = bench(tmp_path, usd_per_hour="1.52")
    b.service.seconds = 2 * 3600
    provider = ProviderService(
        lambda _: b.service, Safeguards(reservation_hours=1), startup_seconds=1800
    )
    scheduler = Scheduler(b.store, {"runpod": provider}, b.clock)
    (run,) = scheduler.queue(Job(command="train", max_usd=Decimal("2.00")), rent="l4")
    scheduler.tick()
    b.clock.advance(3600)
    scheduler.tick()
    (attempt,) = scheduler.attempts(run)
    assert attempt.outcome == "over_budget" and attempt.limit_seconds == 3600
    status = scheduler.read(run)
    assert status.usd == Decimal("1.52") and status.rental_ended
    assert b.service.creates == 1


def test_dollar_only_retry_refusal_names_the_remaining_budget(tmp_path: Path) -> None:
    b = bench(tmp_path, usd_per_hour="2")
    b.service.seconds = 3600
    provider = ProviderService(
        lambda _: b.service, Safeguards(reservation_hours=1), startup_seconds=1800
    )
    scheduler = Scheduler(b.store, {"runpod": provider}, b.clock)
    (run,) = scheduler.launch(Job(command="train", max_usd=Decimal("2.50")), rent="l4")
    (attempt,) = scheduler.attempts(run)
    b.clock.advance(1800)
    b.service.kill(attempt.session)
    scheduler.tick()
    status = scheduler.read(run)
    assert status.blocked
    assert status.reason is not None
    assert "$1.50 left of max_usd does not cover one hour at $2/hour" in status.reason
    assert b.service.creates == 1


def test_a_full_machine_leaves_runs_waiting_and_takes_them_as_slots_free(tmp_path: Path) -> None:
    b = bench(tmp_path, max_machines=1, slots=2)
    machine = b.scheduler.rent("l4", 3)
    runs = [b.scheduler.queue(JOB, rent="l4")[0] for _ in range(3)]
    b.scheduler.tick()
    assert [b.scheduler.read(r).machine for r in runs] == [machine, machine, None]
    assert b.scheduler.read(runs[2]).phase == "queued"
    b.run(601)  # the first two finish; the third takes a freed slot
    assert b.scheduler.read(runs[2]).machine == machine
    b.run(601)
    assert [b.scheduler.read(r).outcome for r in runs] == ["succeeded"] * 3
    assert b.service.creates == 1


def test_runs_sharing_a_machine_split_its_cost_and_cancel_independently(tmp_path: Path) -> None:
    b = bench(tmp_path, max_machines=1, slots=3)
    early, first, second = (b.scheduler.queue(JOB, rent="l4")[0] for _ in range(3))
    b.scheduler.tick()
    b.scheduler.cancel(early)  # cancelled before starting
    b.run(300)
    b.scheduler.cancel(first)
    b.run(1)
    assert b.scheduler.attempts(early)[0].started_at is None
    assert b.scheduler.read(early).outcome == "cancelled"
    assert b.scheduler.read(first).outcome == "cancelled"
    assert b.scheduler.read(second).phase == "running"
    b.run(400)
    assert b.scheduler.read(second).outcome == "succeeded"
    # Every placed run funds the survivor through its finish, even one cancelled before start.
    for run in (early, first, second):
        assert round(b.scheduler.read(run).usd, 12) == round(_hours_usd(600) / 3, 12)
    # The runs share what they occupied; idle time before the machine ended is the rental's.
    occupied = sum((b.scheduler.read(r).usd for r in (early, first, second)), Decimal(0))
    assert round(occupied, 12) == round(_hours_usd(600), 12) < b.scheduler.rentals()[0].usd


def test_finished_places_never_pay_for_the_next_batch(tmp_path: Path) -> None:
    b = bench(tmp_path, max_machines=1, slots=2, usd_per_hour="0.60")
    machine = b.scheduler.rent("l4", 3)
    first, second, later = (b.scheduler.queue(JOB, rent="l4")[0] for _ in range(3))
    b.scheduler.tick()
    b.run(600)
    b.run(600)
    statuses = [b.scheduler.read(run) for run in (first, second, later)]
    assert all(s.machine == machine and s.outcome == "succeeded" for s in statuses)
    assert [s.usd for s in statuses] == [Decimal("0.05"), Decimal("0.05"), Decimal("0.10")]
    assert [s.shared for s in statuses] == [2, 2, 1]


def test_a_retry_on_the_same_machine_holds_one_share(tmp_path: Path) -> None:
    b = bench(tmp_path, max_machines=1, slots=2, usd_per_hour="0.60")
    machine = b.scheduler.rent("l4", 3)
    (first,) = b.scheduler.queue(JOB, rent="l4")
    b.scheduler.tick()
    b.run(300)
    (peer,) = b.scheduler.queue(JOB, rent="l4")
    b.scheduler.tick()
    initial = b.scheduler.attempts(first)[0].id
    b.service.outcome = lambda work: "lost" if work.attempt == initial else "succeeded"
    b.run(300)
    b.run(600)

    assert [a.machine for a in b.scheduler.attempts(first)] == [machine, machine]
    assert [b.scheduler.read(r).outcome for r in (first, peer)] == ["succeeded"] * 2
    # The first run funds 300 seconds alone, then both fund the remaining 900.
    assert b.scheduler.read(first).usd == Decimal("0.125")
    assert b.scheduler.read(peer).usd == Decimal("0.075")


def test_each_run_on_a_shared_machine_publishes_its_own_outputs(tmp_path: Path) -> None:
    b = bench(tmp_path, max_machines=1, slots=2)
    runs = [b.scheduler.queue(JOB, rent="l4")[0] for _ in range(2)]
    b.scheduler.tick()
    b.run(601)
    for run in runs:
        (attempt,) = b.scheduler.attempts(run)
        assert [o.name for o in attempt.outputs] == ["weights.pt"]
        fetched = b.scheduler.fetch(run, "weights.pt", tmp_path / run)
        assert fetched.read_bytes() == output_bytes(attempt.id)


def test_quote_shows_runs_sharing_one_rental(tmp_path: Path) -> None:
    b = bench(tmp_path, max_machines=2, slots=2)
    job = JOB.model_copy(update={"experiment": "trial", "name": "baseline", "seeds": (1, 2, 3)})
    quote = b.scheduler.quote(job.runs(), rent="l4")
    assert [(q.run, q.alongside) for q in quote.machines] == [
        ("trial/baseline@1", ("trial/baseline@2",)),
        ("trial/baseline@2", ("trial/baseline@1",)),
        ("trial/baseline@3", ()),
    ]
    assert {q.slots for q in quote.machines} == {2}
    first, second, third = (q.max_usd for q in quote.machines)
    assert first is not None and second is not None and first == second
    assert first + second == third


def test_launch_places_a_cohort_on_one_machine_when_its_slots_hold_it(tmp_path: Path) -> None:
    b = bench(tmp_path, max_machines=1, slots=2)
    runs = b.scheduler.launch(JOB.runs(1, 2), rent="l4")
    assert len({b.scheduler.read(r).machine for r in runs}) == 1
    b.run(601)
    assert [b.scheduler.read(r).outcome for r in runs] == ["succeeded"] * 2
    assert b.service.creates == 1


def test_one_slot_keeps_running_runs_in_turn(tmp_path: Path) -> None:
    b = bench(tmp_path, max_machines=1)
    machine = b.scheduler.rent("l4", 3)
    runs = [b.scheduler.queue(JOB, rent="l4")[0] for _ in range(2)]
    b.scheduler.tick()
    assert [b.scheduler.read(r).machine for r in runs] == [machine, None]


RENDEZVOUS = """
touch {meet}/$ETUDE_SEED
for _ in $(seq 200); do
  [ -f {meet}/1 ] && [ -f {meet}/2 ] && break
  sleep 0.05
done
[ -f {meet}/1 ] && [ -f {meet}/2 ] || exit 4
echo "seed $ETUDE_SEED" > "$ETUDE_OUTPUT_DIR/seed.txt"
"""


def test_a_real_worker_runs_two_slots_at_once_with_their_own_outputs(tmp_path: Path) -> None:
    # Each job waits until the other has started, so both pass only when they overlap.
    meet = tmp_path / "meet"
    meet.mkdir()
    service = local_service(tmp_path / "sessions")
    scheduler = Scheduler(open_database(launcher_file(tmp_path)), {"local": lambda held: service})
    scheduler.add_pool(Pool(name="local", slots=2))
    scheduler._store.add_machine(Machine(name="local", pool="local", kind="local"))
    job = Job(command=RENDEZVOUS.format(meet=meet), max_hours=0.1)
    runs = scheduler.queue(job.runs(1, 2), "local")
    for _ in range(400):
        statuses = [scheduler.status(run) for run in runs]
        if all(status.done for status in statuses):
            break
        time.sleep(0.05)
    assert [s.outcome for s in statuses] == ["succeeded"] * 2
    for seed, run in enumerate(runs, start=1):
        fetched = scheduler.fetch(run, "seed.txt", tmp_path / run)
        assert fetched.read_text() == f"seed {seed}\n"


@pytest.mark.parametrize("seeds", [1, 3, 4])
def test_strict_rental_funds_only_the_seeds_placed(tmp_path: Path, seeds: int) -> None:
    b = bench(tmp_path, slots=3, max_machines=2, usd_per_hour="0.69")
    requests = JOB.model_copy(update={"max_usd": Decimal("0.23")}).runs(*range(seeds))
    if seeds == 1:
        with pytest.raises(LauncherError, match=UNFUNDED):
            b.scheduler.quote(requests, rent="l4")
        with pytest.raises(LauncherError, match=UNFUNDED):
            b.scheduler.launch(requests, rent="l4")
        assert b.service.creates == 0
        return
    quote = b.scheduler.quote(requests, rent="l4")
    assert [q.max_usd for q in quote.machines] == [Decimal("0.23")] * 3
    assert all(len(q.alongside) == 2 for q in quote.machines)
    assert b.service.creates == 0
    runs = b.scheduler.launch(requests, rent="l4")
    assert b.service.offers == 2 * (1 if seeds == 3 else 2)
    assert b.service.creates == 1
    (rental,) = b.store.rentals()
    assert rental.cap_usd == quote.max_usd == Decimal("0.69")
    assert (rental.deadline - b.clock()).total_seconds() == 3600
    for run in runs[:3]:
        (attempt,) = b.scheduler.attempts(run)
        assert (attempt.machine, attempt.limit_seconds, attempt.limit_kind) == (
            rental.machine,
            3600,
            "out_of_time",
        )
    if seeds == 4:
        assert b.scheduler.read(runs[3]).phase == "queued"


@pytest.mark.parametrize(("increment", "share"), [(0, "0.2875"), (1, "0.46")])
def test_group_includes_startup_reserve_and_provider_rounding(
    tmp_path: Path, increment: int, share: str
) -> None:
    b = bench(tmp_path, usd_per_hour="0.69")
    provider = ProviderService(
        lambda _: b.service, Safeguards(reservation_hours=increment), startup_seconds=900
    )
    scheduler = Scheduler(b.store, {"runpod": provider}, b.clock)
    scheduler.add_ondemand(OnDemand(name="shared", template=L4, max_machines=1, slots=3))
    job = JOB.model_copy(update={"max_usd": Decimal(share)})
    short = job.model_copy(update={"max_usd": Decimal(share) - Decimal("0.0001")})
    with pytest.raises(LauncherError, match=UNFUNDED):
        scheduler.quote(short.runs(1, 2, 3), rent="shared")
    quote = scheduler.quote(job.runs(1, 2, 3), rent="shared")
    assert [q.max_usd for q in quote.machines] == [Decimal(share)] * 3
    scheduler.launch(job.runs(1, 2, 3), rent="shared")
    (rental,) = b.store.rentals()
    assert (rental.deadline - b.clock()).total_seconds() == 4500
    assert rental.cap_usd == quote.max_usd


def test_joining_a_manual_rental_prices_the_peer_time_remaining(tmp_path: Path) -> None:
    b = bench(tmp_path, slots=3, max_machines=1, usd_per_hour="0.60")
    machine = b.scheduler.rent("l4", 2)
    # For the first half hour all three share; the newcomer funds its last half hour alone.
    b.scheduler.launch(JOB.model_copy(update={"max_hours": 0.5}).runs(1, 2), rent="l4")
    job = JOB.model_copy(update={"max_usd": Decimal("0.40")})
    with pytest.raises(LauncherError, match=UNFUNDED):
        b.scheduler.quote(job.model_copy(update={"max_usd": Decimal("0.39")}).runs(3), rent="l4")
    (q,) = b.scheduler.quote(job.runs(3), rent="l4").machines
    assert q.machine == machine and q.max_usd == Decimal("0.40")
    (run,) = b.scheduler.launch(job.runs(3), rent="l4")
    (attempt,) = b.scheduler.attempts(run)
    assert attempt.machine == machine and attempt.limit_seconds == 3600
    assert b.service.creates == 1


@pytest.mark.parametrize(("rate", "window"), [("0.60", 4200), ("0.69", 4121.739130)])
def test_waiting_run_funds_only_the_extension(tmp_path: Path, rate: str, window: float) -> None:
    b = bench(tmp_path, max_machines=1, usd_per_hour=rate)
    waiting = JOB.model_copy(update={"max_usd": Decimal("0.10")})
    requests = [*JOB.runs(1), *waiting.runs(2)]
    quote = b.scheduler.quote(requests, rent="l4")
    assert [q.max_usd for q in quote.machines] == [Decimal(rate)]
    assert quote.max_usd is not None and quote.max_usd <= Decimal(rate) + Decimal("0.10")
    b.scheduler.launch(requests, rent="l4")
    (rental,) = b.store.rentals()
    assert (rental.deadline - b.clock()).total_seconds() == window
    assert rental.cap_usd == quote.max_usd


def test_unfunded_place_is_replaced_before_another_offer(tmp_path: Path) -> None:
    b = bench(tmp_path, slots=3, max_machines=1, usd_per_hour="0.69")
    poor = JOB.model_copy(update={"max_usd": Decimal("0.01")})
    funded = JOB.model_copy(update={"max_usd": Decimal("0.23")})
    runs = b.scheduler.launch([*poor.runs(0), *funded.runs(1, 2, 3)], rent="l4")
    assert b.scheduler.read(runs[0]).phase == "queued"
    assert all(b.scheduler.attempts(r)[0].limit_seconds == 3600 for r in runs[1:])
    assert b.service.creates == b.service.offers == 1


def test_resume_reserves_its_unfinished_share_only_on_other_machines(tmp_path: Path) -> None:
    b = bench(tmp_path, slots=2, max_machines=2, usd_per_hour="0.60")
    b.service.seconds = 3600
    job = JOB.model_copy(update={"experiment": "trial", "max_usd": Decimal("0.30")})
    run, peer = b.scheduler.launch(
        [RunRequest(id="s1", seed=1, job=job), RunRequest(id="s2", seed=2, job=job)], rent="l4"
    )
    machine = b.scheduler.read(peer).machine
    b.run(300)
    b.scheduler.cancel(run)
    b.run(1)
    assert b.scheduler.read(run).outcome == "cancelled"
    # A two-hour target needs another machine. Its $1.20 covers the remaining
    # execution there but cannot also fund the first rental's $0.30 place.
    longer = RunRequest(
        id="s1",
        seed=1,
        job=job.model_copy(update={"max_hours": 2, "max_usd": Decimal("1.20")}),
        resume=True,
    )
    refusal = r"\$0\.90+ left of max_usd does not cover the requested rental"
    with pytest.raises(LauncherError, match=refusal):
        b.scheduler.quote([longer], rent="l4")
    with pytest.raises(LauncherError, match=refusal):
        b.scheduler.launch(longer, rent="l4")
    # The original place can be continued on the same machine. Allow the
    # one-second gap between stopping and rejoining by shortening the target.
    same = RunRequest(id="s1", seed=1, job=job.model_copy(update={"max_hours": 0.999}), resume=True)
    (q,) = b.scheduler.quote([same], rent="l4").machines
    assert (
        q.machine == machine
        and q.max_usd is not None
        and Decimal("0.27") < q.max_usd < Decimal("0.28")
    )
    b.scheduler.launch(same, rent="l4")
    assert b.scheduler.attempts(run)[-1].machine == machine
    assert b.service.creates == 1
