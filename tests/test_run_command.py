"""Exercise the attached command with real declarations, storage and scheduling."""

from pathlib import Path
from types import SimpleNamespace

import pytest

from etude.cli import main
from etude.jobs import evaluation_group, hold_group
from etude.launch import client
from etude.launch.logs import snapshot_stream
from etude.launch.records import LogStream
from etude.launch.schemas import Observation
from etude.storage import DirectoryStorage
from tests.launch.counting import Counting
from tests.launch.fake import Bench, bench
from tests.train.tracking import open_run

FILE = """from decimal import Decimal

from etude.eval.match import environment
from etude.eval.records import Benchmark, Code, Seating
from etude.jobs import EvalJob, TrainingJob
from tests.eval.games import play
from tests.launch.tasks import Command, train_command

def training_jobs(*, seeds: int = 1):
    return [TrainingJob(name="base", train=train_command, config=Command(command="true"),
                        repo=None, seeds=tuple(range(seeds)), max_hours=1, max_usd=Decimal(1))]

def eval_jobs(state):
    if not any(run.state == "finished" for run in state.runs):
        return []
    return [EvalJob(
        tournament=Benchmark(name="duel", environment=environment("duels"), seatings=(
            Seating(name="match", players=(Code(name="a", config={"strength": 1}),
                Code(name="b", config={"strength": 0})), configs=({},), games=1),
        )),
        play=play, repo=None, max_hours=1, max_usd=Decimal(1),
    )]
"""


def _rental(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> tuple[Bench, list[str]]:
    file = tmp_path / "attached.py"
    file.write_text(FILE)
    b = bench(tmp_path, max_machines=1)
    b.service.seconds = 2
    b.service.finish_seconds = 5
    clock = SimpleNamespace(monotonic=lambda: b.clock().timestamp(), sleep=b.clock.advance)
    monkeypatch.setattr("etude.controller.complete.time", clock)
    monkeypatch.setattr("etude.deadline.time", clock)
    monkeypatch.setattr(client, "_client", lambda: b.scheduler)
    monkeypatch.setattr(client, "default", lambda: b.scheduler)
    monkeypatch.setattr(client, "standing", b.scheduler.standing)
    monkeypatch.chdir(tmp_path)
    return b, [str(file), "--rent", "l4", "--source", str(tmp_path / "source")]


def test_run_trains_and_evaluates_without_a_launcher(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    home = tmp_path / "fresh"
    monkeypatch.setenv("ETUDE_HOME", str(home))
    monkeypatch.setenv("ETUDE_SOURCE", "s3://does-not-exist/offline")
    prototype = Path(__file__).resolve().parents[1] / "examples" / "prototype.py"
    assert main(["run", str(prototype)]) == 0
    out = capsys.readouterr().out
    assert "prototype/coin@0" in out
    assert "8 played" in out
    assert f"report: {home / 'track/reports/prototype.html'}" in out
    assert (home / "track/reports/prototype.html").is_file()
    assert not (home / "launcher.sqlite").exists()
    assert main(["run", str(prototype)]) == 0
    assert "eval prediction: nothing to play" in capsys.readouterr().out


def test_run_plays_an_eval_only_file(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr("etude.eval.resources.available_cpus", lambda: 1)
    file = tmp_path / "only_matches.py"
    imports, _, body = FILE.partition("def training_jobs")
    evaluate = body[body.index("def eval_jobs") :].replace(
        '    if not any(run.state == "finished" for run in state.runs):\n        return []\n', ""
    )
    file.write_text(imports + evaluate)
    assert main(["run", str(file)]) == 0
    output = capsys.readouterr().out
    assert "1 played" in output
    assert (Path(output.split("report: ")[-1].strip())).is_file()


@pytest.mark.parametrize("attached", [True, False], ids=["run", "launch-wait"])
def test_run_streams_and_waits_for_a_second_rental_after_delayed_cleanup(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    attached: bool,
) -> None:
    b, args = _rental(tmp_path, monkeypatch)
    root = tmp_path / "source"
    storage = DirectoryStorage(root)
    observe = b.service.observe
    delivered: set[str] = set()
    monkeypatch.setattr("etude.eval.resources.available_cpus", lambda: 1)

    def with_delivery(session: str) -> Observation:
        observation = observe(session)
        for progress in observation.progress:
            if progress.outcome != "succeeded" or progress.attempt in delivered:
                continue
            work = next(
                w for w, _ in b.service.sessions[session].work() if w.attempt == progress.attempt
            )
            record = b.scheduler.record(work.run)
            if record.launch.spec.name == "base":
                with open_run(
                    experiment="attached",
                    run=record.name,
                    job="base",
                    seed=0,
                    directory=root,
                    clocks=["updates"],
                ) as run:
                    run.log({"value": 1}, updates=1)
            else:
                hold_group(evaluation_group(record.launch.spec), directory=root, storages=[storage])
            delivered.add(progress.attempt)
        return observation

    monkeypatch.setattr(b.service, "observe", with_delivery)
    counting = Counting(b.store, b.service)
    with counting.record():
        if attached:
            assert main(["run", *args]) == 0
        else:
            for _ in range(2):
                assert main(["launch", *args]) == 0
                assert main(["wait"]) == 0
    counts = counting.snapshot()
    output = capsys.readouterr().out
    assert b.service.creates == 2
    assert b.service.most_live == 1
    assert len(delivered) == 2
    assert all(item.status.rental_ended for item in b.scheduler.standing("attached"))
    assert (counts.provider, counts.bucket, counts.ssh) == (
        (41, 33, 0) if attached else (38, 32, 0)
    )
    if not attached:
        return
    assert output.count("attached/base@0 | log of ") == 1
    assert "eval duel: 1 new, 0 running, 0 failed, queued attached/evals-" in output
    assert output.count("report: ") == 1
    assert (root / "reports/attached.html").is_file()
    with counting.record():
        assert main(["run", *args]) == 0
    reread = counting.snapshot()
    assert (reread.provider, reread.bucket, reread.ssh) == (0, 0, 0)
    assert b.service.creates == 2


def test_run_timeout_keeps_work_and_reattachment_does_not_cancel_it(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    b, args = _rental(tmp_path, monkeypatch)
    b.service.seconds = 300
    assert main(["run", *args, "--seeds", "2", "--timeout", "1"]) == 75
    first = capsys.readouterr().out
    assert "work was left in place" in first
    assert f"etude run {args[0]} --rent l4 --source {args[-1]} --seeds 2" in first
    assert "unfinished: attached/base@0, attached/base@1" in first
    assert len(b.scheduler.runs()) == 2
    assert b.service.creates == 1

    def interrupt(seconds: float) -> None:
        raise KeyboardInterrupt

    monkeypatch.setattr("etude.controller.complete.time.sleep", interrupt)
    assert main(["run", *args, "--seeds", "2"]) == 75
    assert "etude cancel --experiment attached" in capsys.readouterr().out
    assert all(item.record.launch.cancel_requested_at is None for item in b.scheduler.standing())
    assert b.service.creates == 1


def test_run_interrupt_cancels_only_its_own_admissions(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    b, args = _rental(tmp_path, monkeypatch)
    b.service.seconds = 300
    assert main(["launch", *args]) == 0

    def interrupt(seconds: float) -> None:
        raise KeyboardInterrupt

    monkeypatch.setattr("etude.controller.complete.time.sleep", interrupt)
    assert main(["run", *args, "--seeds", "2"]) == 75
    rows = {item.record.id: item for item in b.scheduler.standing()}
    assert rows["attached/base@0"].record.launch.cancel_requested_at is None
    assert rows["attached/base@1"].status.outcome == "cancelled"
    assert "cancelling attached/base@1 and waiting for cleanup" in capsys.readouterr().out


def test_run_keeps_setup_logs_and_the_configured_resume_command_on_failure(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    b, args = _rental(tmp_path, monkeypatch)
    observe, logs = b.service.observe, b.service.logs
    b.service.outcome = lambda work: "failed"

    def before_job_started(session: str) -> Observation:
        seen = observe(session)
        return seen.model_copy(
            update={
                "progress": tuple(p.model_copy(update={"started_at": None}) for p in seen.progress)
            }
        )

    def logs_without_job(
        session_id: str, attempt: str | None = None, *, producer: str = "job"
    ) -> LogStream:
        if producer == "job":
            return snapshot_stream(session_id, attempt, producer, None, False)
        return logs(session_id, attempt, producer=producer)

    monkeypatch.setattr(b.service, "observe", before_job_started)
    monkeypatch.setattr(b.service, "logs", logs_without_job)
    assert main(["run", *args]) == 1
    (run,) = b.scheduler.standing("attached")
    assert run.status.rental_ended
    output = capsys.readouterr().out
    assert "attached/base@0 | bootstrap | startup" in output
    assert "attached/base@0 | worker | startup" in output
    assert f"etude launch {args[0]} --rent l4 --job base --seed 0 --resume" in output
