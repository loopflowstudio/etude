"""Stored experiment spending limits on separate submissions and launcher connections."""

from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal
from pathlib import Path
from threading import Barrier

import pytest

from etude.cli import main
from etude.errors import EtudeError
from etude.launch.client import launch, limit, limits, server
from etude.launch.records import Pool
from etude.launch.schemas import LaunchAdmission
from etude.server.control import SpendingRefused
from etude.spec import Job, RunRequest
from tests.launch.counting import Counting, Counts, query_plan
from tests.launch.fake import bench, launch_order, open_store, set_ceiling, submit
from tests.launch.test_source import repository as repository
from tests.served import operating


def _request(
    name: str,
    *,
    usd: str = "1",
    experiment: str = "ppo",
) -> RunRequest:
    return RunRequest(
        id=name,
        job=Job(
            command="train",
            experiment=experiment,
            max_hours=1,
            max_usd=Decimal(usd),
        ),
    )


def test_queue_counts_prior_runs_and_owned_work_can_pass_a_full_limit(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    b = bench()
    with operating(b.url, monkeypatch):
        (first,) = launch(_request("first"), rent="l4")
        assert set_ceiling(b.scheduler, "ppo", Decimal(1)).committed_usd == 1
        b.scheduler.add_pool(Pool(name="lab"))
        b.scheduler.set_default("lab")
        assert launch(_request("owned")) == ("ppo/owned",)
        b.scheduler.set_default(rent="l4")
        with pytest.raises(
            EtudeError, match=r"\$1.00 committed.*asks \$1.00.*limit set ppo"
        ) as refused:
            launch(_request("second"))
        assert {r.id for r in b.store.runs()} == {first, "ppo/owned"}
        (rejected,) = b.store.launches(("ppo/second",))
        reopened = open_store(b.url, clock=b.clock)
        assert main(["logs", "--run", "ppo/second"]) == 0
        output = capsys.readouterr().out
        assert f"launch {rejected.id}: failed" in output
        assert f"admission: {refused.value}" in output
        assert reopened.measured_limits(b.clock()).limits[0].committed_usd == 1
        set_ceiling(b.scheduler, "ppo", Decimal(2))
        assert launch(_request("second")) == ("ppo/second",)
        assert reopened.measured_limits(b.clock()).limits[0].committed_usd == 2
        assert b.service.creates == 0
        reopened.unset_limit("ppo")
        assert reopened.limit("ppo") is None
        with pytest.raises(EtudeError, match="has no spending limit"):
            reopened.unset_limit("ppo")


@pytest.mark.parametrize("command", ["run", "launch"])
@pytest.mark.parametrize("switch", [("--max-usd", "1"), ("--max-usd=1",)])
@pytest.mark.parametrize("before_file", [False, True])
def test_removed_limit_flag_is_refused_on_an_eval_only_file(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    command: str,
    switch: tuple[str, ...],
    before_file: bool,
) -> None:
    file = tmp_path / "ppo.py"
    file.write_text("def eval_jobs(state):\n    return []\n")
    args = [*switch, str(file)] if before_file else [str(file), *switch]
    assert main([command, *args]) == 1
    assert "etude limit set EXPERIMENT --max-usd D" in capsys.readouterr().err


@pytest.mark.parametrize(("rate", "displayed"), [("0.59", "~$0.10"), ("0.0024", "~$0.000401")])
def test_cli_lists_retained_estimated_commitments_without_provider_keys(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    rate: str,
    displayed: str,
) -> None:
    b = bench(usd_per_hour=rate)
    monkeypatch.setenv("ETUDE_HOME", str(tmp_path))
    monkeypatch.delenv("RUNPOD_API_KEY", raising=False)
    with operating(b.url, monkeypatch):
        (run,) = submit(b.scheduler, _request("finished"), rent="l4", place=True)
        b.run(601)
        assert b.scheduler.read(run).done
        assert main(["limit", "set", "ppo", "--max-usd", "0.30"]) == 0
        assert capsys.readouterr().out == f"ppo  limited to $0.30; {displayed} committed\n"
        assert main(["limits"]) == 0
        line, freshness = capsys.readouterr().out.splitlines()
        assert line == f"ppo  {displayed} of $0.30 committed"
        assert freshness.startswith("read at ") and freshness.endswith(" UTC")
        (configured,) = limits()
        assert limit("ppo") == configured
        assert configured.estimated
        with pytest.raises(EtudeError) as refused:
            launch(_request("second", usd="0.30"), rent="l4")
        assert f"{displayed} committed and this launch asks $0.30" in str(refused.value)
        assert b.service.creates == 1
        assert main(["limit", "unset", "ppo"]) == 0
        assert capsys.readouterr().out == "ppo  no spending limit\n"
        assert limits() == ()
        assert main(["limit", "unset", "ppo"]) == 1
        assert "has no spending limit" in capsys.readouterr().err
        assert main(["limit", "set", "ppo", "--max-usd", "two"]) == 1
        assert "--max-usd must be a dollar amount" in capsys.readouterr().err


def test_limits_and_admission_count_in_flight_dollars(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    b = bench(usd_per_hour="0.000001")
    with operating(b.url, monkeypatch):
        assert main(["limit", "set", "ppo", "--max-usd", "0.005"]) == 0
        capsys.readouterr()
        launch(_request("queued", usd="0.0012"), rent="l4")
        assert main(["limits"]) == 0
        assert capsys.readouterr().out.splitlines()[0] == (
            "ppo  $0.0012 of $0.005 committed ($0.0012 in flight)"
        )
        with pytest.raises(EtudeError, match=r"limited to \$0.005: .* asks \$0.0041"):
            launch(_request("above", usd="0.0041"), rent="l4")
        assert not b.store.sessions() and b.service.creates == 0


def test_quote_and_launch_refuse_without_provider_or_placement() -> None:
    b = bench()
    set_ceiling(b.scheduler, "ppo", Decimal(0))
    order = launch_order(_request("new"), rent="l4")
    count = Counting(b.store, b.service)
    with count.record():
        with pytest.raises(SpendingRefused, match="limited to"):
            b.store.quote_request(order, b.clock())
        assert b.store.launches(("ppo/new",)) == ()
        refused = b.store.submit_request(order)
        assert isinstance(refused, SpendingRefused)
    calls = count.snapshot()
    assert calls.provider == calls.git == calls.bucket == 0
    assert not b.store.sessions() and not b.store.runs()
    (evidence,) = b.store.launches(("ppo/new",))
    assert evidence.state == "failed"


def test_cli_resume_replaces_its_prior_commitment(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    b = bench()
    monkeypatch.setenv("ETUDE_HOME", str(tmp_path))
    with operating(b.url, monkeypatch):
        file = tmp_path / "ppo.py"
        recipe = """from etude.jobs import TrainingJob
from tests.launch.tasks import Command, RUNTIME, train_command

def training_jobs() -> list[TrainingJob]:
    return [TrainingJob(name='base', train=train_command, runtime=RUNTIME,
                        config=Command(command='true', text='{}'),
                        repo=None, max_hours=1, max_usd=1)]
"""
        file.write_text(recipe)
        argv = ["launch", str(file), "--rent", "l4", "--source", str(tmp_path / "tracking")]
        assert main(argv) == 0
        (prior,) = b.store.runs()
        file.write_text(recipe.replace("max_usd=1", "max_usd=2"))
        set_ceiling(b.scheduler, "ppo", Decimal(1))
        assert main([*argv, "--resume"]) == 1
        assert (
            "$1.00 committed ($1.00 in flight) and this launch asks $1.00"
            in capsys.readouterr().err
        )
        assert b.store.runs() == (prior,)
        set_ceiling(b.scheduler, "ppo", Decimal(2))
        demand = b.store.ondemand("l4")
        assert b.store.record_ondemand_offer(demand, b.service.offer(), b.clock())
        revised = RunRequest(
            id=prior.id,
            seed=prior.seed,
            job=prior.launch.spec.model_copy(update={"max_usd": Decimal(2)}),
            resume=True,
        )
        priced = server().quote([revised], rent="l4")
        assert priced.ask_usd == 1 and priced.limit_usd == 2
        assert main([*argv, "--resume"]) == 0
        (resumed,) = b.store.runs()
        assert resumed.id == prior.id and resumed.launch.spec.max_usd == 2
        assert limits()[0].committed_usd == 2
        # Resuming at the same cap asks nothing more, so a lowered limit does not refuse it.
        set_ceiling(b.scheduler, "ppo", Decimal(1))
        assert main([*argv, "--resume"]) == 0


def test_unknown_create_holds_reservation_until_the_rental_is_reconciled() -> None:
    b = bench()
    b.service.lose_reply = 1
    set_ceiling(b.scheduler, "ppo", Decimal(1))
    (run,) = submit(b.scheduler, _request("first"), rent="l4", place=True)
    (attempt,) = b.scheduler.attempts(run)
    assert b.store.session(attempt.session).provider_id is None

    other = open_store(b.url, clock=b.clock)
    order = launch_order(_request("next"), rent="l4")
    assert other.measured_limits(b.clock(), "ppo").limits[0].reserved_usd == 1
    assert isinstance(other.submit_request(order), SpendingRefused)

    b.run(1)
    assert b.store.session(attempt.session).provider_id is not None
    b.run(600)
    assert b.service.creates == 1
    assert b.scheduler.read(run).done
    assert other.measured_limits(b.clock(), "ppo").limits[0].reserved_usd == 0
    admitted = other.submit_request(launch_order(_request("next", usd="0.8"), rent="l4"))
    assert isinstance(admitted, LaunchAdmission)


def test_two_submitters_racing_for_the_last_dollars_create_one_machine() -> None:
    b = bench()
    set_ceiling(b.scheduler, "ppo", Decimal(1))
    simultaneous = Barrier(2)

    def ask(name: str) -> LaunchAdmission | SpendingRefused:
        store = open_store(b.url, clock=b.clock)
        with store._db:
            order = launch_order(_request(name), rent="l4")
            simultaneous.wait(timeout=5)
            return store.submit_request(order)

    with ThreadPoolExecutor(max_workers=2) as clients:
        replies = tuple(clients.map(ask, ("first", "second")))
    (admitted,) = [reply for reply in replies if isinstance(reply, LaunchAdmission)]
    (refused,) = [reply for reply in replies if isinstance(reply, SpendingRefused)]
    assert refused.limit.committed_usd == 1
    assert {run.id for run in b.store.runs()} == {admitted.runs[0].address}
    assert b.service.creates == 0
    b.scheduler.tick()
    assert b.service.creates == 1


def test_unlimited_admission_and_limited_queries_use_bounded_reads() -> None:
    b = bench()
    count = Counting(b.store, b.service)
    with count.record():
        submit(b.scheduler, _request("queued"), rent="l4")
    assert count.snapshot() == Counts(database=12)
    lookup = query_plan(b.store, lambda: b.store.limit("ppo"))
    runs = query_plan(b.store, lambda: b.store.runs(experiment="ppo"))
    sweep = query_plan(b.store, lambda: b.store.expire_launches(b.clock))
    measured = query_plan(b.store, lambda: b.store.measured_limits(b.clock(), "ppo"))
    assert any("using limits_pkey" in step for step in lookup), lookup
    assert any("using experiment_runs" in step for step in runs), runs
    for index in ("limits_pkey", "experiment_runs", "billing_hours_experiment", "pending_launches"):
        assert any(index in step for step in measured), measured
    assert sum("pending_launches" in step for step in sweep) == 1, sweep


def test_unfinished_run_commits_its_spend_when_the_bill_exceeds_its_cap() -> None:
    b = bench()
    (run,) = submit(b.scheduler, _request("running"), rent="l4", place=True)
    b.run(1)
    b.clock.advance(30)
    (attempt,) = b.scheduler.attempts(run)
    session = b.store.session(attempt.session)
    b.store.record_bill(session, Decimal(2), b.clock())
    assert b.scheduler.read(run).phase == "running"
    assert set_ceiling(b.scheduler, "ppo", Decimal(1)).committed_usd == 2
