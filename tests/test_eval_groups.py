"""Grouped evaluation admission, delivery and recovery through the launcher."""

import json
import os
import signal
import subprocess
import sys
import tempfile
from collections.abc import Iterable, Iterator, Sequence
from contextlib import suppress
from decimal import Decimal
from multiprocessing.connection import Connection
from pathlib import Path

import duckdb
import pytest
from pydantic import BaseModel

from etude.call import Function
from etude.carriage import put_back, restore_set
from etude.cli import main
from etude.errors import EtudeError, LauncherError, RetryRequested
from etude.eval import block, pool
from etude.eval.match import environment
from etude.eval.pool import Terminated
from etude.eval.query import _kept_path, statsdb
from etude.eval.records import (
    Benchmark,
    CheckpointSlot,
    Code,
    Config,
    Match,
    RoundRobin,
    Seating,
    TournamentRun,
)
from etude.eval.result import Emit, Tables
from etude.eval.tournament import StoredRuns, evaluating, played, scores
from etude.experiment import observe
from etude.experiment_state import state_of
from etude.hardware import available_cpus, memory_bytes
from etude.jobs import EvalGroup, EvalJob, ExperimentState, evaluation_group, hold_group
from etude.launch import client
from etude.launch.records import Pool, Standing, Status
from etude.launch.target import ConfiguredTarget
from etude.page import build_page
from etude.push import IssuerKey, ServerSigner
from etude.reconciler.advance import Pass, advance
from etude.reconciler.experiment import ExperimentFile, read_experiment
from etude.reconciler.report import build_report_page
from etude.records import RunCounters, RunOutcome, RunProgress, RunRecord, RunSubmission
from etude.run import RunFiles, StorageDestination, sync
from etude.spec import Job, RunRequest
from etude.storage import DirectoryStorage, Storage, default_root
from etude.train.read import read_all
from tests.eval.arithmetic import checkpoint
from tests.launch.counting import Counting, job_text
from tests.launch.fake import Bench, bench
from tests.run.storage import MeasuredStorage
from tests.test_jobs import checkout
from tests.train.tracking import open_run


def plain(match: Match) -> Tables:
    return {"scores": [{"seat": 0, "score": 7}]}


def fail_shared_match(match: Match) -> Tables:
    raise ValueError("shared match failed")


class SharedRules(BaseModel):
    stake: Decimal = Decimal("1.25")


def test_a_short_eval_graduates_to_explicit_seating_and_reuses_matches(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    root = tmp_path / "runs"
    file = tmp_path / "graduation.py"
    declarations = """\
from pydantic import BaseModel

import etude
from tests.test_eval_groups import SharedRules

OPPONENT = etude.Code(name="one")

class TrainingConfig(BaseModel):
    value: int = 2

def train(config: TrainingConfig) -> None:
    with etude.track(config=config) as run:
        model = run.out / "value.txt"
        model.write_text(str(config.value))
        run.checkpoint(model)

def play(match: etude.Match[SharedRules]) -> etude.Tables:
    player = match.players[0]
    assert isinstance(player, etude.CheckpointPlayer)
    value = int(player.checkpoint.path.read_text())
    return {"scores": [{"seat": 0, "won": value == 2}]}

def eval_jobs(state: etude.ExperimentState) -> etude.EvalJob:
"""
    file.write_text(
        declarations
        + """\
    return etude.EvalJob(play=play, checkpoints=state.checkpoints, vs=OPPONENT,
                         games=2, workers=1, repo=None)
"""
    )
    args = [str(file), "--source", str(root)]
    assert main(["train", *args]) == 0
    assert main(["eval", *args]) == 0
    assert "2 played" in capsys.readouterr().out

    explicit = """\
    seating = etude.Seating(name="one", players=(etude.CheckpointSlot(), OPPONENT),
                            games={games}{config})
    benchmark = etude.Benchmark(name="graduation", environment=etude.environment(play),
                                seatings=(seating,))
    return etude.EvalJob(play=play, checkpoints=state.checkpoints, tournament=benchmark,
                         workers=1, repo=None)
"""
    file.write_text(declarations + explicit.format(games=2, config=""))
    assert main(["eval", *args]) == 1
    assert "seating_conflict: seating 'one' differs in config" in capsys.readouterr().err

    file.write_text(declarations + explicit.format(games=2, config=", config=SharedRules()"))
    assert main(["eval", *args]) == 0
    assert "eval graduation: nothing to play" in capsys.readouterr().out

    file.write_text(declarations + explicit.format(games=3, config=", config=SharedRules()"))
    assert main(["eval", *args]) == 0
    assert "1 new, 0 running, 0 failed, 1 played" in capsys.readouterr().out
    with statsdb("graduation", root) as db:
        assert db.sql("select count(*) from scores where won").fetchone() == (3,)


class InterruptRules(BaseModel, frozen=True):
    marker: Path


def play_with_interrupt(match: Match[InterruptRules]) -> Tables:
    if not match.config.marker.exists():
        match.config.marker.touch()
        parent = os.getppid()
        assert os.getpgrp() == parent, "run this fixture in an isolated process group"
        os.killpg(parent, signal.SIGINT)
    return plain(match)


def _run_isolated(script: Path, *args: str) -> subprocess.CompletedProcess[str]:
    command = [sys.executable, str(script), *args]
    with subprocess.Popen(
        command,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        start_new_session=True,
    ) as process:
        try:
            stdout, stderr = process.communicate(timeout=20)
        except BaseException:
            with suppress(ProcessLookupError):
                os.killpg(process.pid, signal.SIGKILL)
            process.communicate()
            raise
    return subprocess.CompletedProcess(command, process.returncode, stdout, stderr)


@pytest.mark.parametrize("games", [1, 2])
def test_ctrl_c_during_cli_eval_seals_a_stop_and_reuses_matches(tmp_path: Path, games: int) -> None:
    root = tmp_path / "runs"
    root.mkdir()
    recipe = tmp_path / "interrupt.py"
    recipe.write_text(f"""\
from multiprocessing import active_children
from pathlib import Path
import sys

import etude
from etude.cli import main
from tests.test_eval_groups import InterruptRules, play_with_interrupt

def eval_jobs(state: etude.ExperimentState) -> etude.EvalJob:
    seating = etude.Seating(
        name="fixed", players=(etude.Code(name="one"), etude.Code(name="zero")), games={games},
        config=InterruptRules(marker=Path({str(tmp_path / "interrupted")!r})),
    )
    benchmark = etude.Benchmark(name="interrupt", environment=etude.environment(play_with_interrupt),
                                seatings=(seating,))
    return etude.EvalJob(play=play_with_interrupt, tournament=benchmark, workers=1, repo=None)

if __name__ == "__main__":
    status = main(["eval", __file__, "--source", sys.argv[1]])
    assert not active_children()
    raise SystemExit(status)
""")
    interrupted = _run_isolated(recipe, str(root))
    assert interrupted.returncode == 75, (interrupted.stdout, interrupted.stderr)
    (stopped,) = observe(root, "interrupt", retained=()).eval_runs
    assert stopped.state == "stopped"
    with statsdb("interrupt", root) as db:
        assert db.sql("select count(*) from matches where state = 'done'").fetchone() == (1,)

    resumed = _run_isolated(recipe, str(root))
    assert resumed.returncode == 0, resumed.stderr
    assert ("1 played" if games == 2 else "nothing to play") in resumed.stdout
    with statsdb("interrupt", root) as db:
        assert db.sql("select count(*) from matches where state = 'done'").fetchone() == (games,)


def test_a_shared_hold_keeps_its_stored_address_without_a_launch_job(tmp_path: Path) -> None:
    source = DirectoryStorage(tmp_path / "source")
    first = RoundRobin[SharedRules](
        name="first", environment=environment("shared"), config=SharedRules(), games=1
    )
    second = first.model_copy(update={"name": "second"})
    entrants = (Code(name="left"), Code(name="right"))

    def local_play(match: Match) -> Tables:
        return plain(match)

    def declare(state: ExperimentState) -> list[EvalJob]:
        return [
            EvalJob(tournament=first, enter=entrants, play=plain, repo=None),
            EvalJob(tournament=second, enter=entrants, play=local_play, repo=None),
        ]

    result = advance(
        ExperimentFile(name="grouped", eval=declare), source=source, directory=source.root
    )
    owner, shared = result.tournaments
    assert owner.played == 1 and shared.recorded and shared.played == 0
    assert [key for key in source.keys("grouped/second-") if key.endswith("/tournament.json")] == [
        "grouped/second-7afdfdd858ac/tournament.json",
    ]


def tournament(name: str, *, games: int = 1) -> RoundRobin:
    return RoundRobin(
        name=name, environment=environment("grouped"), config={"lane": name}, games=games
    )


def job(name: str, *, games: int = 1, workers: int | None = None) -> EvalJob:
    return EvalJob(
        tournament=tournament(name, games=games),
        enter=(checkpoint("left"), checkpoint("right")),
        play=plain,
        workers=workers,
        repo=None,
        max_hours=0.1,
        max_usd=Decimal(1),
    )


def test_a_later_lowering_error_leaves_shared_tournaments_unrecorded(tmp_path: Path) -> None:
    source = DirectoryStorage(tmp_path / "source")
    measured = MeasuredStorage(source)
    working = tmp_path / "working"
    first = tournament("first")
    shared = first.model_copy(update={"name": "shared"})
    later = tournament("later")
    entrants = (Code(name="left"), Code(name="right"))

    def local_play(match: Match) -> Tables:
        return plain(match)

    def declare(state: ExperimentState) -> list[EvalJob]:
        return [
            EvalJob(tournament=first, enter=entrants, play=plain, repo=None),
            EvalJob(tournament=shared, enter=entrants, play=plain, repo=None),
            EvalJob(tournament=later, enter=entrants, play=local_play, repo=None),
        ]

    with pytest.raises(LauncherError, match="must be defined at the top of an importable module"):
        advance(
            ExperimentFile(name="grouped", eval=declare),
            source=measured,
            directory=working,
        )

    assert measured.uploads == 0
    assert not source.keys("grouped/")
    assert not working.exists()


def test_advance_prints_queued_runs_when_recording_a_shared_tournament_fails(
    shared_source: DirectoryStorage,
    waiting_pool: Bench,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.delenv("ETUDE_CONTROLLER_LOCAL", raising=False)

    def fail_record(
        self: StoredRuns,
        added: TournamentRun,
        *,
        directory: Path | str | None,
        source: Storage,
        server: ServerSigner | None = None,
    ) -> bool:
        raise OSError("tournament storage unavailable")

    monkeypatch.setattr(StoredRuns, "record_tournament", fail_record)
    monkeypatch.setenv("ETUDE_SERVER_URL", "http://127.0.0.1:8765")
    monkeypatch.setenv("ETUDE_SERVER_KEY", IssuerKey.generate().text())
    with pytest.raises(OSError, match="tournament storage unavailable"):
        advance(
            _shared_experiment(("first", "shared")),
            source=shared_source,
            target=ConfiguredTarget(pool="waiting"),
            queued=True,
        )
    (allocation,) = waiting_pool.scheduler.runs()
    assert capsys.readouterr().out.splitlines()[1:] == [
        f"eval first: 1 new, 0 running, 0 failed, queued {allocation.id}",
        "eval shared: 0 new, 1 running, 0 failed",
        f"server: http://127.0.0.1:8765/runs/{allocation.uid}",
    ]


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


@pytest.fixture
def shared_source(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> DirectoryStorage:
    monkeypatch.setenv("ETUDE_HOME", str(tmp_path / "home"))
    root = tmp_path / "source"
    with open_run(experiment="grouped", run="train@0", directory=root, clocks=["updates"]) as train:
        weights = train.out / "weights.txt"
        weights.write_text("3")
        train.checkpoint(weights, updates=1)
    return DirectoryStorage(root)


@pytest.fixture
def waiting_pool(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[Bench]:
    backend = bench(tmp_path / "home")
    backend.scheduler.add_pool(Pool(name="waiting"))

    def standing(experiment: str | None = None, *, local: bool = False) -> tuple[Standing, ...]:
        return () if local else backend.scheduler.standing(experiment)

    monkeypatch.setattr(client, "_client", lambda: backend.scheduler)
    monkeypatch.setattr(client, "standing", standing)
    try:
        yield backend
    finally:
        backend.store.close()


def _shared_benchmark(name: str, *, alias: bool = False) -> Benchmark:
    seating = Seating[Config](
        name="vs control", players=(CheckpointSlot(), Code(name="control")), config={}, games=1
    )
    seatings = (
        (seating, seating.model_copy(update={"name": "same control, new seating"}))
        if alias
        else (seating,)
    )
    return Benchmark(name=name, environment=environment("shared"), seatings=seatings)


def _shared_experiment(
    names: Sequence[str] = ("first", "second"), *, failed: bool = False, alias: bool = False
) -> ExperimentFile:
    def declare(state: ExperimentState) -> list[EvalJob]:
        return [
            EvalJob(
                tournament=_shared_benchmark(name, alias=alias and name == "second"),
                checkpoints=state.runs[0].checkpoints,
                play=fail_shared_match if failed else plain,
                workers=1,
                repo=None,
                max_hours=0.1,
                max_usd=Decimal(1),
            )
            for name in names
        ]

    return ExperimentFile(name="grouped", eval=declare)


def _assert_quote_preserves_storage(
    definition: ExperimentFile, source: DirectoryStorage, target: ConfiguredTarget | None = None
) -> None:
    quote = MeasuredStorage(source)
    directory = source.root.parent / "quote"
    result = advance(definition, source=quote, directory=directory, target=target, quote=True)
    assert all(not each.recorded for each in result.tournaments)
    assert quote.uploads == 0 and not directory.exists()


def _assert_shared_record(
    result: Pass, measured: MeasuredStorage, shared: str, *, records: int
) -> str:
    (decision,) = [each for each in result.tournaments if each.tournament == shared]
    assert decision.recorded and decision.launched is None and decision.played == 0
    members = {key.split("/")[1] for key in measured.uploaded if key.endswith("tournament.json")}
    assert len(members) == records
    (shared_run,) = [name for name in members if name.startswith(f"{shared}-")]
    prefix = f"grouped/{shared_run}/"
    assert sorted(
        key.removeprefix(prefix) for key in measured.uploaded if key.startswith(prefix)
    ) == [
        "environment.json",
        "outcome.json",
        "run.json",
        "tournament.json",
    ]
    return prefix


def _assert_shared_archive(
    definition: ExperimentFile, source: DirectoryStorage, shared: str, *, failed: bool = False
) -> None:
    with statsdb("grouped", source.root) as db:
        assert db.sql("select tournament from schedule order by tournament").fetchall() == [
            ("first",),
            ("second",),
        ]
        assert db.sql("select state from matches").fetchall() == [("failed" if failed else "done",)]
        if not failed:
            (score,) = scores(db, shared, table="scores", value="score")
            assert [point.value for point in score.points] == [7]
    archived = build_page("grouped", None, source)
    assert any(shared in selection.tournaments for selection in archived.drawn)
    assert [failure.tournament for failure in archived.failures] == (
        ["first", "second"] if failed else []
    )
    if failed:
        assert {failure.error for failure in archived.failures} == {
            "ValueError: shared match failed"
        }
    assert not any("Partial results" in note for note in archived.notes)

    again = MeasuredStorage(source)
    repeated = advance(definition, source=again, directory=source.root, retained=())
    assert all(not (each.new or each.played or each.recorded) for each in repeated.tournaments)
    assert again.uploads == 0
    assert (again.listings, again.requests) == (1, 11)
    assert len(again.got) == len(set(again.got))
    assert len([key for key in again.got if key.endswith("block.json")]) == 1


@pytest.mark.parametrize("case", ["local", "delivered", "failed"])
def test_local_shared_matches_are_recorded_once(
    shared_source: DirectoryStorage, tmp_path: Path, capsys: pytest.CaptureFixture[str], case: str
) -> None:
    failed = case == "failed"
    definition = _shared_experiment(failed=failed)
    if case != "local":
        first = _shared_experiment(("first",), failed=failed)
        if failed:
            with pytest.raises(EtudeError, match="match_failed"):
                advance(first, source=shared_source, directory=shared_source.root)
        else:
            (owner,) = advance(
                first, source=shared_source, directory=shared_source.root
            ).tournaments
            assert owner.played == 1
        _assert_quote_preserves_storage(definition, shared_source)

    measured = MeasuredStorage(shared_source)
    result = advance(definition, source=measured, directory=tmp_path / "working")
    _assert_shared_record(result, measured, "second", records=2 if case == "local" else 1)
    status = {
        "local": "0 new, 1 running, 0 failed",
        "delivered": "nothing to play",
        "failed": "0 new, 0 running, 1 failed",
    }[case]
    assert f"eval second: {status}, recorded" in capsys.readouterr().out.splitlines()
    _assert_shared_archive(definition, shared_source, "second", failed=failed)


def test_a_shared_match_failing_in_local_play_still_records_its_other_tournament(
    shared_source: DirectoryStorage, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    definition = _shared_experiment(failed=True)
    measured = MeasuredStorage(shared_source)
    with pytest.raises(EtudeError, match="match_failed"):
        advance(definition, source=measured, directory=tmp_path / "working")
    assert "eval second: 0 new, 1 running, 0 failed, recorded" in capsys.readouterr().out
    _assert_shared_archive(definition, shared_source, "second", failed=True)


@pytest.mark.parametrize("case", ["queued", "first_queued", "second_queued", "refused"])
def test_shared_claims_keep_one_worker(
    shared_source: DirectoryStorage,
    waiting_pool: Bench,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    case: str,
) -> None:
    source = shared_source
    working = tmp_path / "working"
    definition = _shared_experiment()
    owner, shared = ("second", "first") if case == "second_queued" else ("first", "second")
    target = ConfiguredTarget(pool="waiting")
    if case == "refused":
        waiting_pool.scheduler.set_limit("grouped", Decimal("0.5"))
        target = ConfiguredTarget(pool="waiting", rent="l4")
    if case in {"first_queued", "second_queued"}:
        (previous,) = advance(
            _shared_experiment((owner,)),
            source=source,
            directory=working,
            target=target,
            queued=True,
        ).tournaments
        assert previous.state == "queued"
    if case != "queued":
        _assert_quote_preserves_storage(definition, source, target)
    measured = MeasuredStorage(source)
    result = advance(definition, source=measured, directory=working, target=target, queued=True)
    _assert_shared_record(result, measured, shared, records=1)
    if case in {"first_queued", "second_queued"}:
        (waiting_owner,) = [each for each in result.tournaments if each.tournament == owner]
        assert waiting_owner.running == 1 and not waiting_owner.recorded
    assert (
        f"eval {shared}: 0 new, 1 running, 0 failed, recorded"
        in capsys.readouterr().out.splitlines()
    )
    assert len(result.submitted) == (case == "queued")
    assert len(result.refused) == (case == "refused")
    with statsdb("grouped", source.root) as db:
        assert db.sql("select tournament from schedule").fetchall() == [(shared,)]
        assert db.sql("select * from matches").fetchall() == []
    if case != "refused":
        (allocation,) = waiting_pool.scheduler.runs()
        assert [
            spec.definition.name for spec in evaluation_group(allocation.launch.spec).evaluations
        ] == [owner]

    waiting = MeasuredStorage(source)
    repeated = advance(definition, source=waiting, directory=working, target=target, queued=True)
    assert all(not each.recorded for each in repeated.tournaments)
    assert waiting.uploads == 0

    state = observe(source.root, "grouped")
    plays = shared if case == "second_queued" else owner
    with evaluating(
        _shared_benchmark(plays),
        experiment="grouped",
        checkpoints=tuple(each.ref for each in state.runs[0].checkpoints),
        directory=source.root,
        lines=state.lines,
    ) as active:
        (match,) = active.matches
        active.store(match, plain(match), seconds=0.01)
    if case == "second_queued":
        # The queued tournament still owns its record after another tournament delivers the match.
        delivered = MeasuredStorage(source)
        repeated = advance(
            definition, source=delivered, directory=working, target=target, queued=True
        )
        assert not repeated.submitted and all(not each.recorded for each in repeated.tournaments)
        assert delivered.uploads == 0
    else:
        _assert_shared_archive(definition, source, shared)


def test_shared_records_can_be_repaired_expanded_and_included(
    shared_source: DirectoryStorage, tmp_path: Path
) -> None:
    source = shared_source
    definition = _shared_experiment()
    measured = MeasuredStorage(source)
    result = advance(definition, source=measured, directory=tmp_path / "working")
    prefix = _assert_shared_record(result, measured, "second", records=2)
    source.delete(prefix + "outcome.json")
    repaired = advance(definition, source=source, directory=tmp_path / "working", retained=())
    assert repaired.tournaments[1].recorded
    assert (source.root / prefix / "outcome.json").exists()

    expanded = advance(
        _shared_experiment(alias=True), source=source, directory=source.root, retained=()
    )
    assert expanded.tournaments[1].recorded
    with statsdb("grouped", source.root) as db:
        assert db.sql("select count(*) from matches").fetchone() == (1,)
        assert {item.seating for item in scores(db, "second", table="scores", value="score")} == {
            "vs control",
            "same control, new seating",
        }
    report = tmp_path / "archive.py"
    with open_run(experiment="archive", run="trial@0", directory=source.root):
        pass
    report.write_text("""
from etude.report import Include, Report, Score

def report() -> Report:
    return Report(include=(Include(experiment="grouped", tournaments=("second",)),),
                  score=Score(table="scores", value="score"))
""")
    included = build_report_page(source, read_experiment(report))
    assert {name for selection in included.drawn for name in selection.tournaments} == {"second"}
    assert not any("Partial results" in note for note in included.notes)


def test_a_stopped_shared_schedule_is_recorded_once_and_still_needs_a_retry(
    shared_source: DirectoryStorage,
    tmp_path: Path,
    waiting_pool: Bench,
    capsys: pytest.CaptureFixture[str],
) -> None:
    definition = _shared_experiment()
    source = shared_source
    root = source.root
    target = ConfiguredTarget(pool="waiting")
    initial = advance(definition, source=source, directory=root, target=target, queued=True)
    (allocation,) = initial.submitted
    assert initial.tournaments[1].recorded
    waiting_pool.scheduler.cancel(allocation)
    capsys.readouterr()

    measured = MeasuredStorage(source)
    working = tmp_path / "working"
    stopped = advance(definition, source=measured, directory=working, target=target, queued=True)
    assert not stopped.submitted
    assert [each.tournament for each in stopped.tournaments if each.recorded] == ["first"]
    assert measured.uploads == 4
    retry = f"; failed runs {allocation} (--retry-failed retries them)"
    assert f"eval first: 1 new, 0 running, 0 failed, recorded{retry}" in (
        capsys.readouterr().out.splitlines()
    )
    with statsdb("grouped", root) as db:
        assert db.sql("select tournament from schedule order by tournament").fetchall() == [
            ("first",),
            ("second",),
        ]
        assert db.sql("select * from matches").fetchall() == []

    measured = MeasuredStorage(source)
    repeated = advance(definition, source=measured, directory=working, target=target, queued=True)
    assert not repeated.submitted and all(not each.recorded for each in repeated.tournaments)
    assert measured.uploads == 0
    assert f"eval first: 1 new, 0 running, 0 failed{retry}" in capsys.readouterr().out.splitlines()


def test_a_pass_groups_by_worker_override_and_keeps_group_limits(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    b = bench(tmp_path)
    b.scheduler.add_pool(Pool(name="waiting"))
    monkeypatch.setattr(client, "_client", lambda: b.scheduler)
    monkeypatch.setattr(client, "standing", b.scheduler.standing)
    jobs = [job("one", workers=1), job("two", workers=1), job("default")]

    def declare(state: ExperimentState) -> list[EvalJob]:
        return jobs

    source = DirectoryStorage(tmp_path / "source")
    decisions = advance(
        ExperimentFile(name="grouped", eval=declare),
        source=source,
        target=ConfiguredTarget(pool="waiting"),
        queued=True,
    ).tournaments
    records = b.scheduler.runs()
    assert len(records) == 2
    assert decisions[0].launched == decisions[1].launched != decisions[2].launched
    assert sorted(r.launch.spec.require_hours() for r in records) == [0.1, 0.2]
    assert sorted(r.launch.spec.max_usd or Decimal(0) for r in records) == [Decimal(1), Decimal(2)]
    assert sorted(
        spec.workers or 0
        for record in records
        for spec in evaluation_group(record.launch.spec).evaluations
    ) == [0, 1, 1]
    summaries = {run.address: run for run in observe(source, "grouped").eval_runs}
    for record in records:
        assert summaries[record.id].matches == tuple(
            match.key
            for spec in evaluation_group(record.launch.spec).evaluations
            for match in spec.matches
        )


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
        return [job("one"), job("two")]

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
                    active.store(match, plain(match), seconds=0.01)
    definition = ExperimentFile(name="grouped", eval=declare)
    measured = MeasuredStorage(source)
    counts = Counting(b.store, b.service)
    with open_run(experiment="grouped", run="train@0", directory=source.root):
        with counts.record():
            decisions = advance(
                definition,
                source=measured,
                target=ConfiguredTarget(pool="waiting", rent="l4"),
                queued=True,
            ).tournaments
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
                target=ConfiguredTarget(pool="waiting", rent="l4"),
                queued=True,
            ).tournaments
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
        return [job("one"), job("two")]

    source = DirectoryStorage(tmp_path / "source")
    definition = ExperimentFile(name="grouped", eval=declare)
    with open_run(experiment="grouped", run="training", directory=source.root):
        decisions = advance(
            definition,
            source=source,
            target=ConfiguredTarget(rent="l4"),
            queued=capacity == "unavailable",
        ).tournaments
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
        again = advance(
            definition, source=source, target=ConfiguredTarget(rent="l4"), queued=True
        ).tournaments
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
        job(name).model_copy(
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
            selected.recorded().tournament,
            experiment="grouped",
            enter=selected.enter,
            directory=source.root,
        ) as active:
            *successes, last = active.matches
            for match in successes:
                active.store(match, plain(match), seconds=0.01)
                delivered.add(match.key)
            failed.add(last.key)
        with (
            pytest.raises(RetryRequested if transient else EtudeError),
            evaluating(
                selected.recorded().tournament,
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

    definition = ExperimentFile(name="grouped", eval=declare)
    decisions = advance(
        definition, source=source, target=ConfiguredTarget(pool="waiting"), queued=True
    ).tournaments
    if not transient:
        assert all(d.new == 0 and d.failed == 1 for d in decisions)
        assert b.scheduler.runs() == ()
        decisions = advance(
            definition,
            source=source,
            target=ConfiguredTarget(pool="waiting"),
            queued=True,
            retry_failed=True,
        ).tournaments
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
    spec = evaluation_group(job("one")).evaluations[0]
    released = {
        **spec.model_dump(mode="json"),
        "agents": {"max_batch": 16, "max_delay_seconds": 0.005},
    }
    old = job("one").plain().model_copy(update={"config": json.dumps(released)})
    assert evaluation_group(old).evaluations == (spec,)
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


def test_a_released_queued_stream_fails_at_startup_and_siblings_still_play(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("ETUDE_EVAL_WORKERS", "1")
    (tmp_path / "released_queued_stream.py").write_text(
        "from collections.abc import AsyncIterator\n"
        "from etude.eval.records import Match\n"
        "from etude.eval.result import Tables\n"
        "\n"
        "async def play_many(matches: list[Match]) -> AsyncIterator[tuple[Match, Tables]]:\n"
        "    for match in matches:\n"
        "        yield match, {}\n"
    )
    broken, sibling = job("broken"), job("sibling")
    broken_spec, sibling_spec = group(broken, sibling).evaluations
    released = {
        **broken_spec.model_dump(mode="json", exclude={"workers"}),
        "streaming": True,
        "agents": {},
        "play": {"module": "released_queued_stream", "name": "play_many"},
    }
    restored = EvalGroup.model_validate_json(json.dumps(released)).evaluations[0]
    selected = EvalGroup(evaluations=(restored, sibling_spec))
    with pytest.raises(EtudeError, match="eval_startup_failed") as failed:
        hold_group(selected, checkout=str(tmp_path), directory=tmp_path)
    assert (
        failed.value.fix
        == "def play_batch(matches: Sequence[Match[Rules]], emit: Emit[Rules]) -> None:"
    )
    with statsdb("grouped", tmp_path) as db:
        assert db.sql("select state, retry from matches order by state").fetchall() == [
            ("done", False),
            ("failed", False),
        ]


def test_startup_failure_delivers_all_affected_group_members_in_one_pass(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    (tmp_path / "broken_group_startup.py").write_text(
        'raise ImportError("fixture startup error")\n'
    )
    broken = Function(module="broken_group_startup", name="play")
    members = group(*(job(name, workers=1) for name in ("one", "two", "three")))
    selected = EvalGroup(
        evaluations=tuple(spec.model_copy(update={"play": broken}) for spec in members.evaluations)
    )
    address = "grouped/startup"
    local = tmp_path / "local"
    monkeypatch.setenv("ETUDE_RUN_ADDRESS", address)
    monkeypatch.setenv("ETUDE_RUN", "startup")
    monkeypatch.setenv("ETUDE_ATTEMPT", "first")
    monkeypatch.setenv("ETUDE_OUT", str(local / address / "out"))
    bucket = DirectoryStorage(tmp_path / "bucket")
    deliveries: list[tuple[set[str], bool]] = []
    ship = StorageDestination.ship

    def record_delivery(destination: StorageDestination, files: RunFiles, run: str) -> None:
        ship(destination, files, run)
        keys = bucket.keys(f"{address}/")
        deliveries.append(
            (
                {key.split("/blocks/")[0] for key in keys if key.endswith("/block.json")},
                f"{address}/outcome.json" in keys,
            )
        )

    monkeypatch.setattr(StorageDestination, "ship", record_delivery)
    with pytest.raises(EtudeError, match="eval_startup_failed.*fixture startup error"):
        hold_group(selected, directory=local, checkout=str(tmp_path), storages=[bucket])
    member_paths = {f"{address}/{spec.address}" for spec in selected.evaluations}
    assert deliveries == [(member_paths, False), (member_paths, True)]


def test_worker_sets_resources_before_author_import_and_cleans_up_after_exit(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    record = tmp_path / "worker-resources.json"
    (tmp_path / "worker_resources.py").write_text(
        """import atexit
import json
import os
import tempfile
from pathlib import Path

from etude.eval.records import Match
from etude.eval.result import Tables

scratch = Path(os.environ["ETUDE_SCRATCH_DIR"])
assert scratch.is_dir() and Path(tempfile.gettempdir()) == scratch
observed = {
    key: os.environ[key]
    for key in ("ETUDE_EVAL_WORKERS", "ETUDE_EVAL_CPUS", "OMP_NUM_THREADS", "ETUDE_EVAL_DEVICE")
}
observed["scratch"] = str(scratch)

@atexit.register
def record_exit() -> None:
    Path(os.environ["EVAL_TEST_RESOURCE_RECORD"]).write_text(json.dumps(observed))

def play(match: Match) -> Tables:
    return {"scores": [{"seat": 0, "score": 7}]}
"""
    )
    monkeypatch.setenv("EVAL_TEST_RESOURCE_RECORD", str(record))
    monkeypatch.setenv("OMP_NUM_THREADS", "7")
    monkeypatch.setenv("TMPDIR", str(tmp_path))
    monkeypatch.setattr(tempfile, "tempdir", str(tmp_path))
    monkeypatch.setattr(pool, "available_cpus", lambda: 4)
    active = job("resources", workers=1).model_copy(
        update={"enter": (Code(name="a"), Code(name="b"))}
    )
    (spec,) = group(active).evaluations
    spec = spec.model_copy(update={"play": Function(module="worker_resources", name="play")})
    (result,) = hold_group(
        EvalGroup(evaluations=(spec,)), checkout=str(tmp_path), directory=tmp_path
    )
    assert result.played == 1
    observed = json.loads(record.read_text())
    assert not Path(observed.pop("scratch")).exists()
    assert observed == {
        "ETUDE_EVAL_WORKERS": "1",
        "ETUDE_EVAL_CPUS": "4",
        "OMP_NUM_THREADS": "4",
        "ETUDE_EVAL_DEVICE": "cpu",
    }
    assert tempfile.gettempdir() == os.environ["TMPDIR"] == str(tmp_path)
    assert os.environ["OMP_NUM_THREADS"] == "7"


def test_unknown_durations_rent_instead_of_stranding_new_tournaments(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    b = bench(tmp_path)
    b.scheduler.add_pool(Pool(name="waiting"))
    monkeypatch.setattr(client, "_client", lambda: b.scheduler)
    monkeypatch.setattr(client, "standing", b.scheduler.standing)
    source = DirectoryStorage(tmp_path / "source")

    def declare(state: ExperimentState) -> list[EvalJob]:
        return [job("new")]

    with open_run(experiment="grouped", run="training", directory=source.root):
        decisions = advance(
            ExperimentFile(name="grouped", eval=declare),
            source=source,
            target=ConfiguredTarget(pool="waiting"),
            queued=True,
        ).tournaments
        assert decisions[0].launched is not None
        assert len(b.scheduler.runs()) == 1


def test_a_deadline_before_play_stops_the_tournament_with_retryable_matches(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("ETUDE_DEADLINE", "2000-01-01T00:00:00+00:00")
    active = job("deadline")
    with pytest.raises(Terminated, match="execution deadline"):
        hold_group(group(active), directory=tmp_path)
    result = played(
        active.recorded().tournament, experiment="grouped", enter=active.enter, directory=tmp_path
    )
    assert len(result.new) == len(result.failed) == len(result.retry) == 1
    db = statsdb("grouped", tmp_path)
    try:
        assert db.sql("select state, retry from matches").fetchall() == [("failed", True)]
        assert db.sql("select state from runs").fetchall() == [("stopped",)]
    finally:
        db.close()


def test_statsdb_rebuilds_the_last_released_schema_with_retry_flags(tmp_path: Path) -> None:
    hold_group(group(job("prior")), directory=tmp_path)
    statsdb("grouped", tmp_path).close()
    with duckdb.connect(_kept_path("grouped", DirectoryStorage(tmp_path))) as old:
        old.sql("drop index matches_identity")
        old.sql("alter table matches drop column retry")
        old.sql("update kept.statsdb set schema = 14")
    upgraded = statsdb("grouped", tmp_path)
    try:
        assert upgraded.sql("select state, retry from matches").fetchall() == [("done", False)]
        assert upgraded.sql("select schema from kept.statsdb").fetchone() == (21,)
    finally:
        upgraded.close()


@pytest.mark.parametrize(
    ("seal_seconds", "matches"),
    [
        (None, [("done", False), ("done", False)]),
        (0.0, [("done", False), ("failed", True)]),
    ],
)
def test_delivery_failure_preserves_local_results_and_fails_the_run_for_retry(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    seal_seconds: float | None,
    matches: list[tuple[str, bool]],
) -> None:
    if seal_seconds is not None:
        monkeypatch.setattr(block, "SEAL_SECONDS", seal_seconds)
    first, second = job("first", workers=1), job("second", workers=1)
    local = tmp_path / "local"
    with pytest.raises(RetryRequested, match="delivery failed"):
        hold_group(
            group(first, second),
            directory=local,
            storages=[OfflineStorage(tmp_path / "offline")],
        )
    sealed = [
        (record.state, record.retry)
        for index in local.glob("grouped/*/blocks/*/block.json")
        for record in block.Block.model_validate_json(index.read_bytes()).matches
    ]
    assert sorted(sealed) == matches
    with statsdb("grouped", local) as db:
        assert db.sql("select state from runs").fetchall() == [("failed",)] * 2


class OfflineStorage(DirectoryStorage):
    def put(self, key: str, data: bytes) -> None:
        raise OSError("fixture storage is offline")

    def put_file(self, key: str, path: Path) -> None:
        raise OSError("fixture storage is offline")


class BlockOutage(DirectoryStorage):
    def __init__(self, root: Path, address: str) -> None:
        super().__init__(root)
        self.address = address

    def _check(self, key: str) -> None:
        if key.startswith(f"{self.address}/blocks/") and key.endswith("/block.json"):
            raise OSError("fixture block delivery failed")

    def put(self, key: str, data: bytes) -> None:
        self._check(key)
        super().put(key, data)

    def put_file(self, key: str, path: Path) -> None:
        self._check(key)
        super().put_file(key, path)


@pytest.mark.parametrize("launched", [False, True])
def test_final_match_delivery_failure_belongs_to_its_tournament(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, launched: bool
) -> None:
    monkeypatch.setattr(block, "SEAL_SECONDS", 0.0)
    selected = group(job("first", workers=1), job("second", workers=1))
    first, second = selected.evaluations
    local = tmp_path / "local"
    prefix = Path("grouped/attempt") if launched else Path()
    if launched:
        monkeypatch.setenv("ETUDE_RUN_ADDRESS", prefix.as_posix())
        monkeypatch.setenv("ETUDE_RUN", prefix.name)
        monkeypatch.setenv("ETUDE_ATTEMPT", "first")
        monkeypatch.setenv("ETUDE_OUT", str(local / prefix / "out"))
    storage = BlockOutage(tmp_path / "bucket", (prefix / second.address).as_posix())
    with pytest.raises(RetryRequested, match="delivery failed"):
        hold_group(selected, directory=local, storages=[storage])
    outcomes = [local / prefix / spec.address / "outcome.json" for spec in (first, second)]
    assert [RunOutcome.model_validate_json(path.read_bytes()).state for path in outcomes] == [
        "finished",
        "failed",
    ]
    with statsdb("grouped", local) as db:
        assert db.sql("select state from matches").fetchall() == [("done",), ("done",)]


def test_launched_group_delivers_members_then_the_next_pass_plays_nothing(
    tmp_path: Path, command_python: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = checkout(
        tmp_path / "repo",
        {
            "launched_batch.py": f"""
from etude.jobs import EvalJob, ExperimentState
from etude.eval.records import RoundRobin
from etude.eval.match import environment
from etude.spec import Runtime
from tests.eval.arithmetic import checkpoint, play_batch

def eval_jobs(state: ExperimentState) -> list[EvalJob]:
    return [EvalJob(tournament=RoundRobin(name=name, environment=environment("batch"),
                   config={{"lane": name}}, games=2),
                   enter=(checkpoint("left"), checkpoint("right")), play_batch=play_batch, workers=1,
                   repo=None, runtime=Runtime(python={command_python!r}), max_hours=0.05)
            for name in ("one", "two")]
"""
        },
    )
    scheduler = client.default()
    monkeypatch.setattr(client, "_client", lambda: scheduler)
    monkeypatch.setattr(client, "standing", scheduler.standing)
    source = DirectoryStorage(default_root())
    definition = read_experiment(repo / "launched_batch.py")
    try:
        decisions = advance(
            definition, source=source, target=ConfiguredTarget(pool="local")
        ).tournaments
        assert decisions[0].launched == decisions[1].launched
        (status,) = scheduler.wait(str(decisions[0].launched), every=0.05, timeout=30)
        assert status.outcome == "succeeded", job_text(scheduler.logs(refresh=True, run=status.run))
        assert len([key for key in source.keys("") if key.endswith("tournament.json")]) == 2
        log = job_text(scheduler.logs(refresh=True, run=status.run))
        assert log.count("etude: eval: 1 worker") == 1
        assert "4 matches" in log
        with statsdb("launched_batch", source.root) as db:
            assert db.sql("select score from scores").fetchall() == [(2,)] * 8
        again = advance(
            definition, source=source, target=ConfiguredTarget(pool="local")
        ).tournaments
        assert all(d.new == 0 and d.launched is None for d in again)
        assert len(scheduler.runs(done=True)) == 1
    finally:
        for active in scheduler.runs():
            scheduler.cancel(active.id)
        scheduler.wait(every=0.05, timeout=30)


def stop_parent(match: Match) -> Tables:
    Path(os.environ["EVAL_TEST_PID"]).write_text(str(os.getpid()))
    os.kill(os.getppid(), signal.SIGTERM)
    return plain(match)


def fails_game(match: Match) -> Tables:
    raise ValueError("fixture game error")


def emit_then_exit(matches: Sequence[Match], emit: Emit) -> None:
    for match in matches:
        emit(match, plain(match))
    os._exit(0)


def test_last_worker_crash_after_final_emit_belongs_to_its_tournament(tmp_path: Path) -> None:
    finished = job("finished", workers=1)
    crashed = job("crashed", games=2, workers=1).model_copy(
        update={"play": None, "play_batch": emit_then_exit}
    )
    selected = group(finished, crashed)

    with pytest.raises(RetryRequested, match=r"eval worker 0 crashed \(exit status 0\)"):
        hold_group(selected, directory=tmp_path)

    assert [
        RunOutcome.model_validate_json(
            (tmp_path / spec.address / "outcome.json").read_bytes()
        ).state
        for spec in selected.evaluations
    ] == ["finished", "failed"]
    assert [
        (result.played, result.skipped) for result in hold_group(selected, directory=tmp_path)
    ] == [
        (0, 1),
        (0, 2),
    ]


def test_sigterm_drains_and_reaps_the_worker_and_records_retry(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    pid_file = tmp_path / "worker-pid"
    monkeypatch.setenv("EVAL_TEST_PID", str(pid_file))
    finished = job("finished", workers=1)
    failed = job("failed", workers=1).model_copy(update={"play": fails_game})
    stopped = job("stopped", games=2, workers=1).model_copy(update={"play": stop_parent})
    selected = group(finished, failed, stopped)
    address = "grouped/interrupted"
    monkeypatch.setenv("ETUDE_RUN_ADDRESS", address)
    monkeypatch.setenv("ETUDE_RUN", "interrupted")
    monkeypatch.setenv("ETUDE_ATTEMPT", "first")
    root = tmp_path / address
    monkeypatch.setenv("ETUDE_OUT", str(root / "out"))
    with pytest.raises(Terminated, match="SIGTERM"):
        hold_group(selected, directory=tmp_path)
    with pytest.raises(ChildProcessError):
        os.waitpid(int(pid_file.read_text()), os.WNOHANG)
    members = [root / spec.address for spec in selected.evaluations]
    states = [
        RunOutcome.model_validate_json((folder / "outcome.json").read_bytes()).state
        for folder in (root, *members)
    ]
    assert states == ["stopped", "finished", "failed", "stopped"]
    with statsdb("grouped", tmp_path) as db:
        assert db.sql("select state, retry from matches order by state, retry").fetchall() == [
            ("done", False),
            ("done", False),
            ("failed", False),
            ("failed", True),
        ]


def emit_one_then_retry(matches: Sequence[Match], emit: Emit) -> None:
    pids = Path(os.environ["EVAL_TEST_PIDS"])
    (pids / os.environ["ETUDE_EVAL_WORKER_INDEX"]).write_text(str(os.getpid()))
    emit(matches[0], plain(matches[0]))
    raise RetryRequested("fixture leaves the second match unfinished")


def test_sigterm_drains_both_workers_and_records_stopped_during_storage_outage(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    pids = tmp_path / "workers"
    pids.mkdir()
    monkeypatch.setenv("EVAL_TEST_PIDS", str(pids))
    monkeypatch.setattr(block, "SEAL_SECONDS", 0.0)
    waiting = pool._ready
    signalled = False

    def interrupt_with_buffered_outcomes(
        pipes: Iterable[Connection], timeout: float
    ) -> list[Connection]:
        nonlocal signalled
        if not signalled:
            for pipe in pipes:
                assert pipe.poll(5), "worker did not emit its result"
            signalled = True
            os.kill(os.getpid(), signal.SIGTERM)
        return waiting(pipes, timeout)

    monkeypatch.setattr(pool, "_ready", interrupt_with_buffered_outcomes)
    selected = group(
        *(
            job(name, games=2, workers=2).model_copy(
                update={"play": None, "play_batch": emit_one_then_retry}
            )
            for name in ("first", "second")
        )
    )
    address = "grouped/interrupted"
    monkeypatch.setenv("ETUDE_RUN_ADDRESS", address)
    monkeypatch.setenv("ETUDE_RUN", "interrupted")
    monkeypatch.setenv("ETUDE_ATTEMPT", "first")
    local = tmp_path / "local"
    root = local / address
    monkeypatch.setenv("ETUDE_OUT", str(root / "out"))
    with pytest.raises(Terminated, match="SIGTERM"):
        hold_group(selected, directory=local, storages=[OfflineStorage(tmp_path / "offline")])
    for index in ("0", "1"):
        with pytest.raises(ChildProcessError):
            os.waitpid(int((pids / index).read_text()), os.WNOHANG)
    for folder in (root, *(root / spec.address for spec in selected.evaluations)):
        assert (
            RunOutcome.model_validate_json((folder / "outcome.json").read_bytes()).state
            == "stopped"
        )
    with statsdb("grouped", local) as db:
        assert db.sql("select state, retry from matches order by state").fetchall() == [
            ("done", False),
            ("done", False),
            ("failed", True),
            ("failed", True),
        ]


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

    monkeypatch.setattr("etude.hardware.Path", fixture_path)
    monkeypatch.setattr(os, "sched_getaffinity", affinity, raising=False)
    assert available_cpus() == 2
    assert memory_bytes() == 1024**3


def test_launched_group_recovers_both_tournaments_with_their_scores(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    first = job("ladder")
    second = job("gauntlet")
    ladder, gauntlet = group(first, second).evaluations
    # An explicit member name can even match the assigned launch name.
    address = "grouped/evals-test"
    selected = EvalGroup(evaluations=(ladder.model_copy(update={"run": address}), gauntlet))
    outputs = tmp_path / "outputs"
    outputs.mkdir()
    monkeypatch.setenv("ETUDE_OUTPUT_DIR", str(outputs))
    monkeypatch.setenv("ETUDE_RUN_ADDRESS", address)
    monkeypatch.setenv("ETUDE_RUN", "evals-test")
    monkeypatch.setenv("ETUDE_RUN_UID", "eval-group")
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
    assert declaration.members == (address, gauntlet.address) and declaration.uid == "eval-group"
    progress = RunProgress.model_validate_json((outputs / "etude-result.json").read_bytes())
    assert progress.tally and progress.tally.done == progress.tally.total == 2
    (writer,) = progress.writers
    assert (writer.run, writer.attempt) == (address, "replacement")
    outcome = RunOutcome.model_validate_json((root / "outcome.json").read_bytes())
    assert outcome.writer == writer.writer
    for member in declaration.members:
        outcome = RunOutcome.model_validate_json((root / member / "outcome.json").read_bytes())
        assert outcome.state == "finished"

    copied = DirectoryStorage(tmp_path / "archive" / "copy")
    assert sync(source, storages=[copied]) == {}
    assert all(key.startswith(address + "/") for key in copied.keys(""))
    (recovered,) = observe(tmp_path / "archive", "grouped").eval_runs
    assert (recovered.address, recovered.state, recovered.status) == (address, "finished", None)
    report = build_page("grouped", None, DirectoryStorage(tmp_path / "archive"))
    assert {name for selection in report.drawn for name in selection.tournaments} == {
        "ladder",
        "gauntlet",
    }
    db = statsdb("grouped", tmp_path / "archive")
    try:
        assert db.sql(
            "select name, score from scores join runs using (run) order by name"
        ).fetchall() == [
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
    definition = job("ladder")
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
