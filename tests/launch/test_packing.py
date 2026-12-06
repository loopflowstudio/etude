"""Several runs at once on one machine: placement, cost split, cancel and outputs."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from decimal import Decimal
from pathlib import Path
from typing import Literal

import psycopg
import pytest
from psycopg.types.json import Jsonb

from etude.errors import EtudeError
from etude.launch import client
from etude.launch.listing import show_quote
from etude.launch.records import Capacity, Limit, Pool, RunAttempt, Stale
from etude.launch.schemas import Work
from etude.launch.worker import attempts
from etude.push import MachineGPU, MachineHardware
from etude.server.control import PostgresLauncherStore
from etude.spec import Job, Resources, RunRequest
from tests.launch.counting import Counting, Counts, query_plan
from tests.launch.fake import bench, quote_runs, submit
from tests.served import served

SHARE = Resources(vcpus=1)
JOB = Job(command="train", max_hours=1, max_usd=Decimal(1), resources=SHARE)
TWO_CPUS = Capacity(vcpus=2)
THREE_CPUS = Capacity(vcpus=3)
UNFUNDED = r"max_usd .* does not cover the requested rental at \$"


def _hours_usd(seconds: int, price: str = "0.59") -> Decimal:
    return Decimal(price) * seconds / 3600


def test_a_machine_takes_waiting_runs_up_to_its_capacity(tmp_path: Path) -> None:
    b = bench(max_machines=2, capacity=TWO_CPUS)
    runs = [
        submit(b.scheduler, JOB.model_copy(update={"name": f"r{i}"}), rent="l4")[0]
        for i in range(3)
    ]
    b.scheduler.tick()
    machines = [b.scheduler.read(run).machine for run in runs]
    assert machines[0] == machines[1] != machines[2]  # the first two fill one machine
    assert len(b.scheduler.machines("l4")) == 2
    b.run(1)
    shared = [b.scheduler.read(run) for run in runs]
    assert [s.phase for s in shared] == ["running"] * 3
    assert [s.shared for s in shared] == [2, 2, 1]
    assert "shared by 2 runs" in str(shared[0])
    b.run(600)
    assert [b.scheduler.read(run).outcome for run in runs] == ["succeeded"] * 3


@pytest.mark.parametrize(
    ("hours", "seconds", "kind"),
    [(3.9, 14040, "out_of_time"), (10, 14557, "over_budget")],
)
def test_seven_queued_runs_get_shared_deadlines_and_finish_once(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, hours: float, seconds: int, kind: Limit
) -> None:
    b = bench(max_machines=1, capacity=Capacity(vcpus=8), usd_per_hour="2.69", startup_seconds=900)
    b.service.seconds = 3 * 3600
    job = Job(
        command='printf "%s\\n" "$ETUDE_DEADLINE"',
        max_hours=hours,
        max_usd=Decimal("1.65"),
        max_attempts=4,
        resources=SHARE,
    )
    requests = job.runs(*range(7))
    cost = _hours_usd(seconds + 900, "2.69")
    if kind == "out_of_time":
        quote = quote_runs(b.scheduler, requests, rent="l4")
        assert quote.max_usd == pytest.approx(cost)
        assert len(quote.machines) == 7
        assert all(q.max_usd == cost / 7 and len(q.alongside) == 6 for q in quote.machines)
    else:
        with pytest.raises(EtudeError, match=UNFUNDED):
            quote_runs(b.scheduler, requests, rent="l4")

    runs = submit(b.scheduler, requests, rent="l4")
    b.scheduler.tick()
    (rental,) = b.store.rentals()
    (session,) = b.service.sessions.values()
    packet = session.packet
    assert packet.deadline == rental.deadline == b.clock() + timedelta(seconds=seconds + 900)
    assert packet.cap_usd == rental.cap_usd == cost <= 7 * Decimal("1.65")
    assert len(packet.work) == 7
    assert {(work.limit_seconds, work.limit_kind) for work in packet.work} == {(seconds, kind)}

    # Boot before the reserve elapses so the worker's limit differs from the rental's.
    started = b.clock() + timedelta(seconds=60)
    monkeypatch.setattr(attempts, "_now", lambda: started)
    directory = tmp_path / "sessions" / packet.session
    work = packet.work[0]
    home = directory / "attempts" / work.attempt
    home.mkdir(parents=True)
    attempts._run_attempt(directory, home, directory / "stop" / work.attempt, packet, work)
    assert (home / "log").read_text().strip() == (started + timedelta(seconds=seconds)).isoformat()

    b.run(3 * 3600)
    for run in runs:
        (attempt,) = b.scheduler.attempts(run)
        assert (attempt.limit_seconds, attempt.limit_kind) == (seconds, kind)
        assert attempt.machine == rental.machine and attempt.outcome == "succeeded"
    assert b.service.creates == 1


def test_fractional_startup_leaves_the_last_funded_work_second() -> None:
    b = bench(usd_per_hour="3600")
    b.scheduler.set_startup("l4", 0.5)
    job = JOB.model_copy(update={"max_usd": Decimal("1.50")})
    (run,) = submit(b.scheduler, job, rent="l4", place=True)
    (rental,) = b.store.rentals()
    (attempt,) = b.scheduler.attempts(run)
    assert (attempt.limit_seconds, attempt.limit_kind) == (1, "over_budget")
    assert rental.deadline == b.clock() + timedelta(seconds=1.5)
    assert rental.cap_usd == Decimal("1.50")


@pytest.mark.parametrize("kept", [False, True], ids=["new", "live"])
def test_shared_dollar_only_runs_fund_one_rental_together(tmp_path: Path, kept: bool) -> None:
    b = bench(max_machines=2, capacity=TWO_CPUS, usd_per_hour="2")
    b.scheduler.set_startup("l4", 900)
    b.service.seconds = 11 * 3600
    machine = b.scheduler.rent("l4", hours=24) if kept else None
    request = Job(command="train", max_usd=Decimal(10), resources=SHARE)
    requests = request.runs(1, 2)
    quote = quote_runs(b.scheduler, requests, rent="l4")
    assert [(q.funded_seconds, q.max_usd) for q in quote.machines] == [(36000, Decimal(10))] * 2
    assert [q.machine for q in quote.machines] == [machine] * 2
    runs = submit(b.scheduler, requests, rent="l4")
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
    b = bench(capacity=TWO_CPUS, usd_per_hour="2")
    b.service.seconds = 8 * 3600
    short = Job(command="train", max_usd=Decimal(4), resources=SHARE)
    long = Job(command="train", max_usd=Decimal(10), resources=SHARE)
    requests = [*short.runs(1), *long.runs(2)]
    quote = quote_runs(b.scheduler, requests, rent="l4")
    show_quote(quote)
    output = capsys.readouterr().out
    assert "planned rental cost $4.00, up to 4 hours" in output
    assert "planned rental cost $10.00, up to 7 hours" in output
    first, second = submit(b.scheduler, requests, rent="l4", place=True)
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
    b = bench(capacity=TWO_CPUS, usd_per_hour="2", startup_seconds=1800, reservation_hours=1)
    job = Job(command="train", max_usd=Decimal("1.50"), resources=SHARE)
    quote = quote_runs(b.scheduler, job.runs(1, 2), rent="l4")
    assert [(q.funded_seconds, q.max_usd) for q in quote.machines] == [(3600, Decimal(1))] * 2
    submit(b.scheduler, job.runs(1, 2), rent="l4", place=True)
    (rental,) = b.store.rentals()
    assert rental.deadline == b.clock() + timedelta(hours=1)
    assert rental.cap_usd == quote.max_usd == Decimal(2)


def test_dollar_only_run_shares_a_timed_peers_rounded_reservation(tmp_path: Path) -> None:
    b = bench(capacity=TWO_CPUS, usd_per_hour="2", startup_seconds=900, reservation_hours=1)
    timed = Job(command="train", max_hours=1, max_usd=Decimal(4), resources=SHARE)
    dollar_only = Job(command="train", max_usd=Decimal("1.60"), resources=SHARE)
    requests = [*timed.runs(1), *dollar_only.runs(2)]
    quote = quote_runs(b.scheduler, requests, rent="l4")
    assert [q.max_usd for q in quote.machines] == [Decimal("2.40"), Decimal("1.60")]
    _, second = submit(b.scheduler, requests, rent="l4", place=True)
    (rental,) = b.store.rentals()
    assert rental.cap_usd == quote.max_usd == Decimal(4)
    assert rental.deadline == b.clock() + timedelta(hours=1.25)
    (attempt,) = b.scheduler.attempts(second)
    assert attempt.limit_seconds == 3600


def test_dollar_only_queue_reuses_a_cancelled_runs_reservation(tmp_path: Path) -> None:
    b = bench(max_machines=1, capacity=TWO_CPUS, usd_per_hour="2")
    b.service.seconds = 25 * 3600
    job = Job(command="train", max_usd=Decimal(10), resources=SHARE)
    first, peer, waiting = submit(b.scheduler, job.runs(1, 2, 3), rent="l4", place=True)
    (rental,) = b.store.rentals()
    assert rental.deadline == b.clock() + timedelta(hours=15)
    assert b.scheduler.read(waiting).phase == "queued"

    b.run(2 * 3600)
    b.scheduler.cancel(first)
    b.scheduler.tick()
    with Counting(b.store, b.service).record() as counting:
        b.scheduler.tick()
    assert counting.snapshot() == Counts(provider=1, bucket=2, database=39)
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
    b = bench(capacity=TWO_CPUS, usd_per_hour="2")
    b.service.seconds = 25 * 3600
    machine = b.scheduler.rent("l4", hours=24)
    job = Job(command="train", max_usd=Decimal(10), resources=SHARE)
    (first,) = submit(b.scheduler, job.runs(1), rent="l4")
    b.scheduler.tick()
    b.run(3600)
    (peer,) = submit(b.scheduler, job.runs(2), rent="l4")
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
    b = bench(max_machines=1, usd_per_hour="2")
    b.scheduler.set_startup("l4", 900)
    first = Job(command="train", max_usd=Decimal(4))
    waiting = Job(command="train", max_hours=1, max_usd=Decimal(20))
    requests = [*first.runs(1), *waiting.runs(2)]
    quote = quote_runs(b.scheduler, requests, rent="l4")
    assert quote.max_usd == Decimal("6.50")
    active, later = submit(b.scheduler, requests, rent="l4", place=True)
    (rental,) = b.store.rentals()
    assert rental.deadline == b.clock() + timedelta(hours=3.25)
    assert rental.cap_usd == quote.max_usd
    assert b.scheduler.attempts(active)[0].limit_seconds == 7200
    assert b.scheduler.read(later).phase == "queued"


def test_dollar_only_stop_is_terminal_below_a_full_reservation(tmp_path: Path) -> None:
    b = bench(usd_per_hour="1.52", startup_seconds=1800, reservation_hours=1)
    b.service.seconds = 2 * 3600
    (run,) = submit(b.scheduler, Job(command="train", max_usd=Decimal("2.00")), rent="l4")
    b.scheduler.tick()
    b.run(3600)
    (attempt,) = b.scheduler.attempts(run)
    assert attempt.outcome == "over_budget" and attempt.limit_seconds == 3600
    status = b.scheduler.read(run)
    assert status.usd == Decimal("1.52") and status.rental_ended
    assert b.service.creates == 1


def test_dollar_only_retry_refusal_names_the_remaining_budget(tmp_path: Path) -> None:
    b = bench(usd_per_hour="2", startup_seconds=1800, reservation_hours=1)
    b.service.seconds = 3600
    (run,) = submit(
        b.scheduler, Job(command="train", max_usd=Decimal("2.50")), rent="l4", place=True
    )
    (attempt,) = b.scheduler.attempts(run)
    b.clock.advance(1800)
    b.service.kill(attempt.session)
    b.scheduler.tick()
    status = b.scheduler.read(run)
    assert status.blocked
    assert status.reason is not None
    assert "$1.50 left of max_usd does not cover one hour at $2/hour" in status.reason
    assert b.service.creates == 1


def test_a_full_machine_takes_waiting_runs_as_capacity_frees(tmp_path: Path) -> None:
    b = bench(max_machines=1, capacity=TWO_CPUS)
    machine = b.scheduler.rent("l4", 3)
    runs = [submit(b.scheduler, JOB, rent="l4")[0] for _ in range(3)]
    b.scheduler.tick()
    assert [b.scheduler.read(r).machine for r in runs] == [machine, machine, None]
    assert b.scheduler.read(runs[2]).phase == "queued"
    b.run(601)  # the first two finish; the third takes the freed capacity
    assert b.scheduler.read(runs[2]).machine == machine
    b.run(601)
    assert [b.scheduler.read(r).outcome for r in runs] == ["succeeded"] * 3
    assert b.service.creates == 1


def test_runs_sharing_a_machine_split_its_cost_and_cancel_independently(tmp_path: Path) -> None:
    b = bench(max_machines=1, capacity=THREE_CPUS)
    early, first, second = (submit(b.scheduler, JOB, rent="l4")[0] for _ in range(3))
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
    b = bench(max_machines=1, capacity=TWO_CPUS, usd_per_hour="0.60")
    machine = b.scheduler.rent("l4", 3)
    first, second, later = (submit(b.scheduler, JOB, rent="l4")[0] for _ in range(3))
    b.scheduler.tick()
    b.run(600)
    b.run(600)
    statuses = [b.scheduler.read(run) for run in (first, second, later)]
    assert all(s.machine == machine and s.outcome == "succeeded" for s in statuses)
    assert [s.usd for s in statuses] == [Decimal("0.05"), Decimal("0.05"), Decimal("0.10")]
    assert [s.shared for s in statuses] == [2, 2, 1]


def test_a_retry_on_the_same_machine_holds_one_share(tmp_path: Path) -> None:
    b = bench(max_machines=1, capacity=TWO_CPUS, usd_per_hour="0.60")
    machine = b.scheduler.rent("l4", 3)
    (first,) = submit(b.scheduler, JOB, rent="l4")
    b.scheduler.tick()
    b.run(300)
    (peer,) = submit(b.scheduler, JOB, rent="l4")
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


def test_quote_shows_runs_sharing_one_rental(tmp_path: Path) -> None:
    b = bench(max_machines=2, capacity=TWO_CPUS)
    job = JOB.model_copy(update={"experiment": "trial", "name": "baseline", "seeds": (1, 2, 3)})
    quote = quote_runs(b.scheduler, job.runs(), rent="l4")
    assert [(q.run, q.alongside) for q in quote.machines] == [
        ("trial/baseline@1", ("trial/baseline@2",)),
        ("trial/baseline@2", ("trial/baseline@1",)),
        ("trial/baseline@3", ()),
    ]
    assert all(
        q.capacity is not None and q.capacity.vcpus == 2 and q.resources == SHARE
        for q in quote.machines
    )
    first, second, third = (q.max_usd for q in quote.machines)
    assert first is not None and second is not None and first == second
    assert first + second == third


def test_launch_places_a_cohort_on_one_machine_when_it_fits(tmp_path: Path) -> None:
    b = bench(max_machines=1, capacity=TWO_CPUS)
    runs = submit(b.scheduler, JOB.runs(1, 2), rent="l4", place=True)
    assert len({b.scheduler.read(r).machine for r in runs}) == 1
    b.run(601)
    assert [b.scheduler.read(r).outcome for r in runs] == ["succeeded"] * 2
    assert b.service.creates == 1


def test_exclusive_runs_take_turns(tmp_path: Path) -> None:
    b = bench(max_machines=1)
    machine = b.scheduler.rent("l4", 3)
    runs = [
        submit(b.scheduler, JOB.model_copy(update={"resources": None}), rent="l4")[0]
        for _ in range(2)
    ]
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


def test_a_real_worker_runs_two_shares_with_their_own_outputs(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Each job waits until the other has started, so both pass only when they overlap.
    meet = tmp_path / "meet"
    meet.mkdir()
    job = Job(
        experiment="capacity", command=RENDEZVOUS.format(meet=meet), max_hours=0.1, resources=SHARE
    )
    with served(tmp_path, monkeypatch, capacity=TWO_CPUS) as running:
        runs = client.launch(job.runs(1, 2), "local")
        statuses = client.wait(*runs, every=0.05, timeout=20)
        assert [s.outcome for s in statuses] == ["succeeded"] * 2
        first, second = (running.scheduler.attempts(run)[0] for run in runs)
        assert first.session == second.session
        sessions = tmp_path / "machine" / "sessions"
        for seed, attempt in enumerate((first, second), start=1):
            outputs = sessions / attempt.session / "attempts" / attempt.id / "outputs"
            assert (outputs / "seed.txt").read_text() == f"seed {seed}\n"


@pytest.mark.parametrize("seeds", [1, 3, 4])
def test_quote_funds_only_the_seeds_placed(tmp_path: Path, seeds: int) -> None:
    b = bench(capacity=THREE_CPUS, max_machines=2, usd_per_hour="0.69", startup_seconds=900)
    requests = JOB.model_copy(update={"max_usd": Decimal("0.2875")}).runs(*range(seeds))
    if seeds == 1:
        with pytest.raises(EtudeError, match=UNFUNDED):
            quote_runs(b.scheduler, requests, rent="l4")
        assert b.service.creates == 0
        return
    quote = quote_runs(b.scheduler, requests, rent="l4")
    assert [q.max_usd for q in quote.machines] == [Decimal("0.2875")] * 3
    assert all(len(q.alongside) == 2 for q in quote.machines)
    assert quote.max_usd == Decimal("0.8625")
    assert b.service.offers == 1 and b.service.creates == 0


@pytest.mark.parametrize(("increment", "share"), [(0, "0.2875"), (1, "0.46")])
def test_group_includes_startup_reserve_and_provider_rounding(
    tmp_path: Path, increment: int, share: str
) -> None:
    b = bench(
        capacity=THREE_CPUS,
        max_machines=1,
        usd_per_hour="0.69",
        startup_seconds=900,
        reservation_hours=increment,
    )
    job = JOB.model_copy(update={"max_usd": Decimal(share)})
    short = job.model_copy(update={"max_usd": Decimal(share) - Decimal("0.0001")})
    with pytest.raises(EtudeError, match=UNFUNDED):
        quote_runs(b.scheduler, short.runs(1, 2, 3), rent="l4")
    quote = quote_runs(b.scheduler, job.runs(1, 2, 3), rent="l4")
    assert [q.max_usd for q in quote.machines] == [Decimal(share)] * 3
    submit(b.scheduler, job.runs(1, 2, 3), rent="l4", place=True)
    (rental,) = b.store.rentals()
    assert (rental.deadline - b.clock()).total_seconds() == 4500
    assert rental.cap_usd == quote.max_usd


def test_joining_a_manual_rental_prices_the_peer_time_remaining() -> None:
    b = bench(capacity=THREE_CPUS, max_machines=1, usd_per_hour="0.60")
    machine = b.scheduler.rent("l4", 2)
    # For the first half hour all three share; the newcomer funds its last half hour alone.
    incumbent = JOB.model_copy(update={"max_hours": 0.5 + 1 / 60})
    peers = submit(b.scheduler, incumbent.runs(1, 2), rent="l4", place=True)
    b.run(60)
    assert all(b.scheduler.read(peer).phase == "running" for peer in peers)
    job = JOB.model_copy(update={"max_usd": Decimal("0.40")})
    with pytest.raises(EtudeError, match=UNFUNDED):
        quote_runs(
            b.scheduler, job.model_copy(update={"max_usd": Decimal("0.39")}).runs(3), rent="l4"
        )
    (q,) = quote_runs(b.scheduler, job.runs(3), rent="l4").machines
    assert q.machine == machine and q.max_usd == Decimal("0.40")
    (run,) = submit(b.scheduler, job.runs(3), rent="l4")
    with Counting(b.store, b.service).record() as counting:
        b.scheduler.tick()
    assert counting.snapshot() == Counts(provider=1, bucket=2, database=61)
    (attempt,) = b.scheduler.attempts(run)
    assert attempt.machine == machine
    assert (attempt.limit_seconds, attempt.limit_kind) == (3600, "out_of_time")
    assert b.service.creates == 1


def test_unfunded_and_too_long_waiters_do_not_block_a_live_join() -> None:
    b = bench(capacity=THREE_CPUS, max_machines=2, usd_per_hour="0.60")
    b.service.seconds = 3600
    machine = b.scheduler.rent("l4", 0.5)
    active = JOB.model_copy(update={"max_hours": 0.5})
    submit(b.scheduler, active.runs(0), rent="l4", place=True)
    b.run(900)
    poor = JOB.model_copy(update={"max_usd": Decimal("0.00001")})
    short = JOB.model_copy(update={"max_hours": 0.2})
    refused, long, joined = submit(
        b.scheduler, [*poor.runs(1), *JOB.runs(2), *short.runs(3)], rent="l4", place=True
    )
    assert b.scheduler.read(refused).phase == "queued"
    (new,) = b.scheduler.attempts(long)
    assert new.machine != machine and new.limit_seconds == 3600
    (added,) = b.scheduler.attempts(joined)
    assert added.machine == machine and added.limit_seconds == 720
    assert b.service.creates == 2


@pytest.mark.parametrize("outcome", ["succeeded", "failed"])
def test_a_peer_ending_early_does_not_raise_a_joiners_rate(
    outcome: Literal["succeeded", "failed"],
) -> None:
    b = bench(capacity=TWO_CPUS, max_machines=1, usd_per_hour="0.60")
    machine = b.scheduler.rent("l4", 2)
    first = JOB.model_copy(update={"max_attempts": 1})
    (peer,) = submit(b.scheduler, first.runs(1), rent="l4", place=True)
    b.run(300)

    def finish(work: Work) -> Literal["succeeded", "failed"]:
        return outcome if work.seed == 1 else "succeeded"

    b.service.outcome = finish
    budget = Decimal("0.05")
    short = JOB.model_copy(update={"max_hours": 1 / 6, "max_usd": budget})
    (joined,) = submit(b.scheduler, short.runs(2), rent="l4", place=True)
    b.run(301)
    assert b.scheduler.read(peer).outcome == outcome
    assert b.scheduler.read(joined).phase == "running"
    b.run(299)
    (attempt,) = b.scheduler.attempts(joined)
    assert (attempt.machine, attempt.limit_seconds, attempt.outcome) == (machine, 600, "succeeded")
    assert b.scheduler.read(joined).usd == budget


@pytest.mark.parametrize(("rate", "window"), [("0.60", 5100), ("0.69", 5021.739130)])
def test_waiting_run_funds_only_the_extension(tmp_path: Path, rate: str, window: float) -> None:
    b = bench(max_machines=1, usd_per_hour=rate, startup_seconds=900)
    waiting = JOB.model_copy(update={"max_usd": Decimal("0.10"), "resources": None})
    requests = [*JOB.model_copy(update={"resources": None}).runs(1), *waiting.runs(2)]
    quote = quote_runs(b.scheduler, requests, rent="l4")
    cost = Decimal(rate) * Decimal("1.25")
    assert [q.max_usd for q in quote.machines] == [cost]
    assert quote.max_usd is not None and quote.max_usd <= cost + Decimal("0.10")
    submit(b.scheduler, requests, rent="l4", place=True)
    (rental,) = b.store.rentals()
    assert (rental.deadline - b.clock()).total_seconds() == window
    assert rental.cap_usd == quote.max_usd


def test_unfunded_place_is_replaced_before_another_offer(tmp_path: Path) -> None:
    b = bench(capacity=Capacity(vcpus=4), max_machines=1, usd_per_hour="0.69", startup_seconds=120)
    poor = JOB.model_copy(update={"resources": Resources(vcpus=2), "max_usd": Decimal("0.01")})
    wide = poor.model_copy(update={"resources": Resources(vcpus=3)})
    funded = JOB.model_copy(update={"max_usd": Decimal("0.72")})
    # The wide run only fits on the second pass. Dropping it must recover both
    # the skipped seeds and the seeds whose budgets have yet to be read.
    requests = [*poor.runs(0), *wide.runs(1), *funded.runs(2, 3, 4, 5)]
    quote = quote_runs(b.scheduler, requests, rent="l4")
    assert [machine.resources for machine in quote.machines] == [SHARE] * 4
    runs = submit(b.scheduler, requests, rent="l4", place=True)
    assert all(b.scheduler.read(run).phase == "queued" for run in runs[:2])
    assert all(b.scheduler.attempts(run)[0].limit_seconds == 3600 for run in runs[2:])
    assert b.service.creates == b.service.offers == 1


def test_resume_reserves_its_unfinished_share_only_on_other_machines(tmp_path: Path) -> None:
    b = bench(capacity=TWO_CPUS, max_machines=2, usd_per_hour="0.60")
    b.service.seconds = 3600
    job = JOB.model_copy(update={"experiment": "trial", "max_usd": Decimal("0.60")})
    run, peer = submit(
        b.scheduler,
        [RunRequest(id="s1", seed=1, job=job), RunRequest(id="s2", seed=2, job=job)],
        rent="l4",
        place=True,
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
    with pytest.raises(EtudeError, match=refusal):
        quote_runs(b.scheduler, [longer], rent="l4")
    # The original place can be continued on the same machine. Allow the
    # one-second gap between stopping and rejoining by shortening the target.
    same = RunRequest(id="s1", seed=1, job=job.model_copy(update={"max_hours": 0.999}), resume=True)
    (q,) = quote_runs(b.scheduler, [same], rent="l4").machines
    assert (
        q.machine == machine
        and q.max_usd is not None
        and Decimal("0.27") < q.max_usd < Decimal("0.28")
    )
    submit(b.scheduler, same, rent="l4", place=True)
    assert b.scheduler.attempts(run)[-1].machine == machine
    assert b.service.creates == 1


def test_mixed_reservations_pack_and_bill_one_rental() -> None:
    b = bench(
        max_machines=2, capacity=Capacity(vram_gb=90, ram_gb=140, vcpus=24), usd_per_hour="1.20"
    )
    requests = [
        *JOB.model_copy(update={"resources": Resources(vram_gb=20, ram_gb=24, vcpus=6)}).runs(1, 2),
        *JOB.model_copy(update={"resources": Resources(vram_gb=10)}).runs(3, 4, 5, 6),
        *JOB.model_copy(update={"resources": Resources(vram_gb=2, ram_gb=4, vcpus=1)}).runs(
            7, 8, 9, 10
        ),
    ]
    quote = quote_runs(b.scheduler, requests, rent="l4")
    assert all(len(placement.alongside) == 9 for placement in quote.machines)
    runs = submit(b.scheduler, requests, rent="l4", place=True)
    assert len({b.scheduler.read(run).machine for run in runs}) == b.service.creates == 1
    reservations = [b.scheduler.attempts(run)[0] for run in runs]
    assert [a.resources.vcpus for a in reservations if a.resources is not None] == [
        6,
        6,
        2,
        2,
        2,
        2,
        1,
        1,
        1,
        1,
    ]
    b.run(1)
    assert all(b.scheduler.read(run).phase == "running" for run in runs)
    b.run(599)
    paid = [b.scheduler.read(run).usd for run in runs]
    assert paid[0] / paid[-1] == pytest.approx(Decimal(6), rel=Decimal("0.0001"))
    assert sum(paid) == pytest.approx(Decimal("0.20"))


def test_explicit_capacity_rejects_an_oversize_order_without_renting() -> None:
    b = bench(capacity=Capacity(vram_gb=90), max_machines=2)
    too_large = JOB.model_copy(update={"resources": Resources(vram_gb=120, exclusive=True)})
    message = "job requests 120 GiB VRAM, but l4 has 90 usable GiB VRAM"
    with pytest.raises(EtudeError, match=message):
        quote_runs(b.scheduler, too_large.runs(), rent="l4")
    with pytest.raises(EtudeError, match=message):
        submit(b.scheduler, too_large, rent="l4")
    assert b.scheduler.runs() == ()
    assert b.service.creates == 0


def test_known_offer_refuses_oversize_before_renting() -> None:
    b = bench()
    too_large = JOB.model_copy(update={"resources": Resources(vcpus=7)})
    (run,) = submit(b.scheduler, too_large, rent="l4")
    b.scheduler.tick()
    status = b.scheduler.read(run)
    assert (
        status.blocked
        and status.reason == "waiting for l4: job requests 7 vCPUs, but l4 has 6 usable vCPUs"
    )
    assert b.service.creates == 0


def test_live_rentals_consolidate_work_onto_the_fullest_machine() -> None:
    b = bench(max_machines=2, capacity=Capacity(vcpus=8))
    empty = b.scheduler.rent("l4", 3)
    full = b.scheduler.rent("l4", 3)

    medium = JOB.model_copy(update={"resources": Resources(vcpus=4)})
    large = JOB.model_copy(update={"resources": Resources(vcpus=6)})
    first, second = submit(b.scheduler, [*medium.runs(1), *large.runs(2)], rent="l4", place=True)
    assert [b.scheduler.read(run).machine for run in (first, second)] == [empty, full]

    quote = quote_runs(b.scheduler, JOB.runs(), rent="l4")
    assert [placement.machine for placement in quote.machines] == [full]
    (small_run,) = submit(b.scheduler, JOB, rent="l4", place=True)
    assert b.scheduler.read(small_run).machine == full
    assert b.service.creates == 2


def test_pool_capacity_does_not_overstate_smaller_hosts() -> None:
    b = bench()
    b.scheduler.add_pool(Pool(name="mixed", capacity=Capacity(vcpus=8)))
    b.join("small", "mixed")
    b.join("wide", "mixed")
    for name, cpus in (("small", 2), ("wide", 6)):
        b.store._db.execute(
            "UPDATE machines SET hardware=%s WHERE name=%s",
            (Jsonb(MachineHardware(cpus=cpus).model_dump(mode="json")), name),
        )
    request = JOB.model_copy(update={"resources": Resources(vcpus=4)})
    quote = quote_runs(b.scheduler, request.runs(), pool="mixed")
    assert [(p.machine, p.capacity) for p in quote.machines] == [("wide", Capacity(vcpus=6))]
    (run,) = submit(b.scheduler, request, pool="mixed", place=True)
    assert b.scheduler.read(run).machine == "wide"


def test_placement_fences_capacity_against_a_heartbeat_after_planning() -> None:
    b = bench(capacity=Capacity(vcpus=4))
    machine = b.scheduler.rent("l4", 3)
    existing, waiting = submit(
        b.scheduler, JOB.model_copy(update={"resources": Resources(vcpus=2)}).runs(1, 2), rent="l4"
    )
    session = b.store.rented_session(machine)
    with b.store.lock("l4", b.clock) as acquired:
        assert acquired
        snapshot = RunAttempt(
            id="pending-a",
            run=existing,
            session=session.id,
            machine=machine,
            number=1,
            position=0,
            limit_seconds=60,
            limit_kind="out_of_time",
            started_at=None,
            finished_at=None,
            outcome=None,
            cause=None,
            clocks={},
            outputs=(),
            exit_code=None,
            version=1,
            planned_at=b.clock(),
            added=True,
            resources=Resources(vcpus=2),
            cost_weight=Decimal("0.5"),
        )
        b.store.place(session, (snapshot,))
    stale = snapshot.model_copy(update={"id": "pending-b", "run": waiting, "position": 1})
    session = b.store.session(session.id)
    planned = quote_runs(
        b.scheduler, JOB.model_copy(update={"resources": Resources(vcpus=2)}).runs(), rent="l4"
    )
    assert [placement.machine for placement in planned.machines] == [machine]
    with (
        psycopg.connect(b.url) as heartbeat,
        ThreadPoolExecutor(max_workers=1) as thread,
    ):
        heartbeat.execute(
            "UPDATE machines SET hardware=%s WHERE name=%s",
            (Jsonb(MachineHardware(cpus=3).model_dump(mode="json")), machine),
        )

        def place() -> None:
            with psycopg.connect(b.url, autocommit=True) as db:
                store = PostgresLauncherStore(db, clock=b.clock)
                with store.lock("l4", b.clock) as acquired:
                    assert acquired
                    store.place(session, (stale,))

        placement = thread.submit(place)
        heartbeat.commit()
        with pytest.raises(Stale, match="insufficient capacity"):
            placement.result(timeout=5)
    assert b.store.attempts(run=waiting) == ()
    assert any(
        "open_attempts_by_machine" in line
        for line in query_plan(b.store, lambda: b.store.machine_usage(machine))
    )


def test_unknown_offer_stays_exclusive_until_the_first_reservation_ends() -> None:
    b = bench(max_machines=1)
    job = JOB.model_copy(update={"resources": Resources(vram_gb=4)})
    machine = b.scheduler.rent("l4", 3)
    (first,) = submit(b.scheduler, job.runs(1), rent="l4", place=True)
    (initial,) = b.scheduler.attempts(first)
    assert initial.resources is not None and initial.resources.exclusive
    assert initial.cost_weight == 1

    observed = MachineHardware(
        accelerator="cuda", cpus=6, gpus=(MachineGPU(name="L4", memory_gb=24),)
    )
    b.store._db.execute(
        "UPDATE machines SET hardware=%s WHERE name=%s",
        (Jsonb(observed.model_dump(mode="json")), machine),
    )
    waiting = submit(b.scheduler, job.runs(2, 3), rent="l4", place=True)
    assert [b.scheduler.read(run).phase for run in waiting] == ["queued", "queued"]
    b.run(600)
    for run in waiting:
        (joined,) = b.scheduler.attempts(run)
        assert joined.machine == machine
        assert joined.resources == Resources(vram_gb=4, vcpus=1)
        assert joined.cost_weight < 1
    assert b.service.creates == 1
