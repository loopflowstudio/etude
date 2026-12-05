"""A stand-in SSH runs the installed CLI against a second launcher home."""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
import time
from collections.abc import Callable, Sequence
from contextlib import redirect_stderr, redirect_stdout
from dataclasses import dataclass, field
from datetime import timedelta
from decimal import Decimal
from io import BytesIO, StringIO, TextIOWrapper
from pathlib import Path

import pytest
from pydantic import ValidationError

from etude.cli import main
from etude.errors import LauncherError
from etude.experiment_declaration import ExperimentDeclaration
from etude.launch.client import (
    _open,
    cancel,
    fetch,
    launch,
    limit,
    limits,
    logs,
    queue,
    status,
    wait,
)
from etude.launch.database import launcher_file, upgrade
from etude.launch.logs import snapshot_stream
from etude.launch.records import LogChunk, LogStream, Pool, RunObservation, Standing
from etude.launch.remote_controller import PythonClient, Source, install, loop, warning
from etude.launch.source import resolve, retain, stored
from etude.push import EvidenceRefused, IssuerKey
from etude.spec import Job, RunRequest, Runtime, Until
from etude.storage import DirectoryStorage
from tests.launch.counting import Counting, job_text
from tests.launch.fake import Bench, bench
from tests.launch.test_source import git
from tests.launch.test_source import repository as repository


@dataclass
class RemoteLauncher:
    backend: Bench
    local: Path
    operations: list[str] = field(default_factory=list)
    observations: list[RunObservation] = field(default_factory=list)
    environment: dict[str, str] = field(default_factory=dict)


@pytest.fixture
def remote_launcher(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> RemoteLauncher:
    remote = RemoteLauncher(backend=bench(tmp_path / "backend", slots=4), local=tmp_path / "client")

    def exchange(
        address: str, argv: Sequence[str], **options: object
    ) -> subprocess.CompletedProcess[bytes]:
        with monkeypatch.context() as scope:
            scope.setenv("ETUDE_CONTROLLER_LOCAL", "1")
            scope.setenv("ETUDE_HOME", str(tmp_path / "backend"))
            for name, value in remote.environment.items():
                scope.setenv(name, value)
            scope.setattr("etude.launch.cli.default", lambda: remote.backend.scheduler)
            if data := options.get("input"):
                assert isinstance(data, bytes)
                operation = str(json.loads(data)["operation"])
                remote.operations.append(operation)
                scope.setattr(sys, "stdin", TextIOWrapper(BytesIO(data)))
                stdout, stderr = StringIO(), StringIO()
                with redirect_stdout(stdout), redirect_stderr(stderr):
                    code = main(list(argv))
                if operation == "observe_runs" and code == 0:
                    remote.observations.append(
                        RunObservation.model_validate_json(stdout.getvalue())
                    )
                return subprocess.CompletedProcess(
                    argv, code, stdout.getvalue().encode(), stderr.getvalue().encode()
                )
            remote.operations.append(argv[0])
            code = main(list(argv))
        return subprocess.CompletedProcess(argv, code)

    monkeypatch.setattr("etude.launch.remote_controller._ssh", exchange)
    remote.local.mkdir()
    monkeypatch.setenv("ETUDE_HOME", str(remote.local))
    (remote.local / "server").write_text("fixture")
    return remote


@pytest.mark.parametrize(
    "failure",
    [
        None,
        OSError("Etude Server rejected the grant for /api/experiments (HTTP 401)"),
        EvidenceRefused("Etude Server refused /api/experiments (HTTP 422, bad_declaration)"),
    ],
    ids=["accepted", "revoked-key", "refused-declaration"],
)
def test_ssh_experiment_push_delivers_without_a_controller_loop(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    remote_launcher: RemoteLauncher,
    failure: Exception | None,
) -> None:
    monkeypatch.delenv("ETUDE_SERVER_KEY", raising=False)
    monkeypatch.delenv("ETUDE_SERVER_URL", raising=False)
    remote_launcher.environment.update(
        ETUDE_SERVER_URL="https://etude.example", ETUDE_SERVER_KEY=IssuerKey.generate().text()
    )
    recipe = tmp_path / "report_only.py"
    recipe.write_text(
        'from etude.report import Report\n\ndef report() -> Report:\n    return Report(baseline="edited")\n'
    )
    backend = remote_launcher.backend
    sent: list[ExperimentDeclaration] = []

    def receive(
        method: str, origin: str, token: str, route: str, body: bytes, headers: dict[str, str]
    ) -> None:
        sent.append(ExperimentDeclaration.model_validate_json(body))
        if len(sent) == 1 and failure is not None:
            raise failure

    monkeypatch.setattr("etude.push._exchange", receive)
    result = main(["push", "experiment", str(recipe), "--name", "project", "--timeout", "2"])
    output = capsys.readouterr()
    assert len(remote_launcher.operations) == 1
    assert not launcher_file(remote_launcher.local).exists()
    assert backend.scheduler.runs() == ()
    (declaration,) = sent
    assert declaration.experiment == "project"
    assert declaration.report is not None and declaration.report.baseline == "edited"
    pending = backend.store.pending_experiment(after="")
    if failure is None:
        assert result == 0 and output.out == "project  pushed\n" and not output.err
        assert pending is None
        return

    assert result == 1 and not output.out and str(failure) in output.err
    assert pending == declaration.capture()
    with monkeypatch.context() as scope:
        for name, value in remote_launcher.environment.items():
            scope.setenv(name, value)
        backend.scheduler.tick()
    assert sent == [declaration, declaration]
    assert backend.store.pending_experiment(after="") is None


def test_remote_commands_use_one_exchange_without_local_database(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    remote_launcher: RemoteLauncher,
) -> None:
    backend, local, exchanges = (
        remote_launcher.backend,
        remote_launcher.local,
        remote_launcher.operations,
    )
    assert main(["pool", "add", "lab"]) == 0
    assert "lab" in capsys.readouterr().out
    assert main(["pools"]) == 0
    assert "lab" in capsys.readouterr().out
    assert main(["status"]) == 0
    assert "last loop: never" in capsys.readouterr().out
    assert len(exchanges) == 3

    assert main(["limit", "set", "ppo", "--max-usd", "0"]) == 0
    assert "ppo  limited to $0.00; $0.00 committed" in capsys.readouterr().out
    assert main(["limits"]) == 0
    assert capsys.readouterr().out.splitlines() == [
        "ppo  $0.00 of $0.00 committed",
        "last loop: never",
    ]
    (configured,) = limits()
    assert limit("ppo") == configured
    assert limit("other") is None
    assert len(exchanges) == 8

    backend.scheduler.set_default(rent="l4")
    file = tmp_path / "ppo.py"
    file.write_text("""
from etude.jobs import TrainingJob
from tests.launch.tasks import Command, train_command

def training_jobs() -> list[TrainingJob]:
    return [TrainingJob(name="base", train=train_command, config=Command(command="true"),
                        repo=None, max_hours=1, max_usd=1)]
""")
    assert main(["queue", str(file), "--source", str(tmp_path / "tracking")]) == 0
    assert "ppo/base@0  new, not queued: limit $0.00" in capsys.readouterr().out
    assert backend.scheduler.runs() == ()
    assert (
        len(exchanges) == 10
    )  # Standing and limits, including the server's default in the limit read.

    assert main(["queue", str(file), "--pool", "lab", "--source", str(tmp_path / "tracking")]) == 0
    assert "ppo/base@0  new, queued" in capsys.readouterr().out
    assert (
        len(exchanges) == 16
    )  # Standing before and after prepare, missing sources, submit and server URL.

    backend.scheduler.set_default("lab")
    assert main(["queue", str(file), "--source", str(tmp_path / "tracking"), "--resume"]) == 0
    out = capsys.readouterr().out
    assert "ppo/base@0  new, queued" in out and "committed" not in out
    assert backend.scheduler.record("ppo/base@0").launch.version == 2
    assert (
        len(exchanges) == 23
    )  # The owned default and its limit exemption share one read, plus server URL.

    assert main(["limit", "unset", "ppo"]) == 0
    assert limit("ppo") is None
    assert len(exchanges) == 25
    assert not launcher_file(local).exists()
    assert backend.service.creates == 0

    counting = Counting(backend.store, backend.service)
    for command in (("run", "--detach"), ("launch",), ("queue",)):
        before = len(exchanges)
        with counting.record():
            assert main([*command, str(file), "--rent", "l4", "--source", "tset"]) == 1
        assert len(exchanges) == before + 1  # Only the storage lookup reaches the server.
        counts = counting.snapshot()
        assert (counts.provider, counts.bucket) == (0, 0)
        assert "--source 'tset' names no storage" in capsys.readouterr().err
    assert [row.record.id for row in backend.scheduler.standing()] == ["ppo/base@0"]

    assert main(["limit", "set", "rented", "--max-usd", "1"]) == 0
    sources = {("s3://bucket/prefix", "us-west-2"): DirectoryStorage(tmp_path / "delivery")}
    monkeypatch.setattr(
        "etude.storage.storage_from_uri", lambda uri, *, region=None: sources[uri, region]
    )
    attachment = [
        "run",
        str(file),
        "--rent",
        "l4",
        "--source",
        "test",
        "--experiment",
        "rented",
        "--detach",
    ]
    assert main(attachment) == 75
    assert backend.scheduler.record("rented/base@0").launch.rent == "l4"
    assert (rented := backend.scheduler.limit("rented")) is not None
    assert rented.max_usd == rented.committed_usd == 1
    assert backend.service.creates == 1
    assert not launcher_file(local).exists()
    backend.scheduler.cancel("rented/base@0")
    assert backend.scheduler.wait("rented/base@0")[0].rental_ended


def test_attached_eval_only_run_links_delivered_results_with_one_server_url_read(
    remote_launcher: RemoteLauncher,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.delenv("ETUDE_SERVER_URL", raising=False)
    monkeypatch.delenv("ETUDE_SERVER_KEY", raising=False)
    monkeypatch.setattr("etude.eval.pool.available_cpus", lambda: 1)
    origin = "https://etude.example"
    remote_launcher.environment["ETUDE_SERVER_URL"] = origin
    file = tmp_path / "delivered_matches.py"
    file.write_text("""
from etude.eval.match import environment
from etude.eval.records import Benchmark, Code, Seating
from etude.jobs import EvalJob, ExperimentState
from tests.eval.games import play

def eval_jobs(state: ExperimentState) -> EvalJob:
    panel = Benchmark(
        name="duel",
        environment=environment("duels"),
        seatings=(Seating(
            name="match",
            players=(Code(name="a", config={"strength": 1}), Code(name="b", config={"strength": 0})),
            games=1,
        ),),
    )
    return EvalJob(tournament=panel, play=play, repo=None, max_hours=1)
""")
    args = [str(file), "--source", str(tmp_path / "tracking")]
    assert main(["eval", *args]) == 0
    assert "1 played" in capsys.readouterr().out

    remote_launcher.operations.clear()
    assert main(["run", *args, "--rent", "l4"]) == 0
    output = capsys.readouterr().out
    assert "eval duel: nothing to play" in output
    assert output.splitlines()[-1] == f"server: {origin}/experiments/{file.stem}/report"
    assert remote_launcher.operations.count("server_url") == 1
    assert remote_launcher.operations[-1] == "server_url"


def test_attached_run_batches_ssh_standings_and_incremental_console(
    remote_launcher: RemoteLauncher,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    backend = remote_launcher.backend
    backend.service.seconds = 60
    file = tmp_path / "batched_console.py"
    file.write_text("""
from etude.jobs import TrainingJob
from tests.launch.tasks import Command, train_command

def training_jobs() -> list[TrainingJob]:
    return [TrainingJob(name="base", train=train_command, config=Command(command="true"),
                        repo=None, seeds=(0, 1, 2, 3), max_hours=1, max_usd=1)]
""")
    args = [str(file), "--rent", "l4", "--source", str(tmp_path / "tracking")]
    assert main(["launch", *args]) == 0
    start = backend.clock()
    backend.run(5)
    label = file.stem
    runs = tuple(f"{label}/base@{seed}" for seed in range(4))
    partial, silent, missing, other_missing = (backend.scheduler.attempts(run)[0] for run in runs)
    assert len({attempt.session for attempt in (partial, silent, missing, other_missing)}) == 1
    opening = b"first line\npar"
    backend.store.retain_log(snapshot_stream(partial.session, partial.id, "job", opening, False))
    backend.store.retain_log(snapshot_stream(silent.session, silent.id, "job", b"", True))

    def logs_for_attempt(
        session: str, attempt: str | None = None, *, producer: str = "job"
    ) -> LogStream:
        if producer != "job":
            lines = "\n".join(f"setup {i}" for i in range(22)) + "\n"
            return snapshot_stream(session, attempt, producer, lines.encode(), True)
        if attempt in {missing.id, other_missing.id}:
            return snapshot_stream(session, attempt, producer, None, False)
        assert attempt == partial.id
        beginning = "first line\npartial\n"
        tail = LogChunk(offset=100, text="last partial line")
        return snapshot_stream(session, attempt, producer, beginning.encode(), False).model_copy(
            update={
                "chunks": (LogChunk(offset=0, text=beginning), tail),
                "position": tail.offset + len(tail.text),
                "truncated": True,
            }
        )

    def advance_clock(pacer: object, active: Sequence[Standing]) -> None:
        backend.clock.advance(30)
        elapsed = (backend.clock() - start).total_seconds()
        assert elapsed <= 95
        if elapsed == 35:
            backend.store.retain_log(
                snapshot_stream(partial.session, partial.id, "job", opening + b"tial\n", False)
            )

    monkeypatch.setattr(backend.service, "logs", logs_for_attempt)
    monkeypatch.setattr("etude.reconciler.complete._pause", advance_clock)
    capsys.readouterr()
    remote_launcher.operations.clear()
    assert main(["run", *args]) == 0
    output = capsys.readouterr().out
    polls = remote_launcher.observations
    assert remote_launcher.operations.count("observe_runs") == len(polls) == 4
    assert "logs" not in remote_launcher.operations and "standing" not in remote_launcher.operations
    assert [tuple(row.record.id for row in poll.runs) for poll in polls] == [runs] * 4

    job = f"{partial.session}/{partial.id}"
    streamed = [next(s for s in poll.consoles[runs[0]].streams if s.id == job) for poll in polls]
    assert [stream.text for stream in streamed] == [
        opening.decode(),
        "",
        "tial\n",
        "last partial line",
    ]
    assert streamed[-1].truncated and not streamed[-1].complete
    for row in ("first line", "partial", "last partial line"):
        assert output.splitlines().count(f"{runs[0]} | {row}") == 1
    assert "[retention truncated; some output not received]" in output
    silent_log = next(s for s in polls[-1].consoles[runs[1]].streams if s.attempt == silent.id)
    missing_log = next(s for s in polls[-1].consoles[runs[2]].streams if s.attempt == missing.id)
    assert silent_log.received and silent_log.complete and not silent_log.text
    assert not missing_log.received and not missing_log.complete
    assert not any(line.startswith(f"{runs[1]} |") for line in output.splitlines())
    for producer in ("bootstrap", "worker"):
        setup = [
            line for line in output.splitlines() if line.startswith(f"{runs[2]} | {producer} |")
        ]
        assert setup == [f"{runs[2]} | {producer} | setup {i}" for i in range(2, 22)]
    assert not any(line.startswith(f"{runs[3]} |") for line in output.splitlines())
    assert not launcher_file(remote_launcher.local).exists()


@pytest.fixture(autouse=True)
def _command_environment(command_python: str, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("ETUDE_TEST_PYTHON", command_python)
    monkeypatch.setattr("tests.launch.tasks.RUNTIME", Runtime(python=command_python))


# A tracked job: it records a checkpoint, and a continuation starts from its parent's.
TRACKED = """
import os
from pathlib import Path
from etude.records import Clock
from etude.train.tracking import track
run = track(clocks=[Clock(name='steps', kind='step', meaning='training steps')])
latest = (run._checkpoint_here(_saved_checkpoint) if (_saved_checkpoint := run._latest_record()) is not None else None)
start = 0 if latest is None else int(latest.at["steps"])
target = int(os.environ["ETUDE_UNTIL_VALUE"])
weights = Path(os.environ["ETUDE_OUTPUT_DIR"]) / "weights.pt"
weights.write_text(f"from {start} to {target}\\n")
run.log({"loss": 0.5}, steps=target)
run.checkpoint(weights, steps=target)
run.finish()
"""


def command(*args: str, env: dict[str, str] | None = None) -> subprocess.CompletedProcess[str]:
    if args and args[0] in {"launch", "queue"}:
        args = (*args, "--source", os.environ["ETUDE_TEST_SOURCE"])
    result = subprocess.run(
        [sys.executable, "-m", "etude", *args], capture_output=True, text=True, env=env, timeout=15
    )
    return subprocess.CompletedProcess(
        result.args,
        result.returncode,
        "\n".join(line for line in result.stdout.splitlines() if ": state from " not in line)
        + ("\n" if result.stdout.endswith("\n") else ""),
        result.stderr,
    )


@pytest.fixture
def server(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> tuple[Path, Path]:
    client, remote = tmp_path / "client", tmp_path / "remote"
    remote.mkdir()
    monkeypatch.setenv("ETUDE_TEST_SOURCE", str(remote / "track"))
    monkeypatch.setenv("ETUDE_HOME", str(client))
    monkeypatch.delenv("ETUDE_CONTROLLER_LOCAL", raising=False)
    scripts = tmp_path / "bin"
    scripts.mkdir()
    ssh = scripts / "ssh"
    ssh.write_text(
        f"#!{sys.executable}\n"
        "import json, os, subprocess, sys\n"
        "args = sys.argv[1:]\n"
        "if args and args[0] == '-G':\n"
        "    print('connecttimeout none\\nserveraliveinterval 0\\nserveralivecountmax 3')\n"
        "    raise SystemExit(0)\n"
        "while len(args) >= 2 and args[0] == '-o':\n"
        "    args = args[2:]\n"
        "assert args[:2] == ['--', 'server-alias'], sys.argv\n"
        "remote_cmd = args[2]\n"
        f"os.environ['ETUDE_HOME'] = {str(remote)!r}\n"
        f"os.chdir({str(remote)!r})\n"
        "if '--controller-request' in remote_cmd:\n"
        "    body = sys.stdin.buffer.read()\n"
        "    request = json.loads(body)\n"
        "    sources = request.get('submission', {}).get('sources', [])\n"
        f"    with open({str(remote / 'source-transfers')!r}, 'a') as log:\n"
        "        log.write(str(sum(len(s['body']) for s in sources)) + '\\n')\n"
        "    raise SystemExit(subprocess.run(remote_cmd, shell=True, input=body).returncode)\n"
        "raise SystemExit(subprocess.call(remote_cmd, shell=True))\n"
    )
    ssh.chmod(0o700)
    # Nothing is installed on the stand-in server: the client sends its own code.
    monkeypatch.setenv("ETUDE_REMOTE_PYTHON", sys.executable)
    monkeypatch.setenv("PATH", str(scripts) + os.pathsep + os.environ["PATH"])
    # Allow a cold offline install on a shared runner. The installer owns the
    # deadline and child cleanup.
    assert main(["controller", "set", "server-alias", "--startup-seconds", "60"]) == 0
    assert not launcher_file(client).exists()
    upgrade(remote, development=True)
    return client, remote


def test_remote_launch_freezes_sources_config_and_returns_outputs(
    server: tuple[Path, Path],
    tmp_path: Path,
) -> None:
    client, remote = server
    repo = tmp_path / "source with spaces"
    repo.mkdir()
    (repo / "train.sh").write_text(
        f'cat "$ETUDE_CONFIG"\necho "$ETUDE_SEED"\n{sys.executable} train.py\n'
    )
    (repo / "train.py").write_text(TRACKED)
    for args in (
        ["init", "-q"],
        ["add", "."],
        [
            "-c",
            "user.name=Fixture",
            "-c",
            "user.email=fixture@example.test",
            "commit",
            "-qm",
            "source",
        ],
    ):
        subprocess.run(["git", "-C", str(repo), *args], check=True, capture_output=True)
    (tmp_path / "config.txt").write_text("frozen config\n")
    job = tmp_path / "job.py"
    job.write_text(
        r"""from etude.jobs import TrainingJob
from tests.launch.tasks import Command, RUNTIME, train_command
from etude.spec import Job, RunRequest
from pathlib import Path
here = Path(__file__).parent
def training_jobs(): return TrainingJob(train=train_command, runtime=RUNTIME, config=Command(command="sh train.sh", text=(here / "config.txt").read_text()), experiment="capacity", max_hours=0.01, max_usd=1, repo=str(here / "source with spaces"), until="steps=10", name="base").runs(1, 2)
"""
    )
    launched = command("launch", str(job), "--experiment", "capacity")
    assert launched.returncode == 0, launched.stderr
    ids = [line.split()[0] for line in launched.stdout.splitlines() if not line.startswith("  ")]
    assert len(ids) == 2
    repo.rename(tmp_path / "unavailable-source")
    (tmp_path / "config.txt").unlink()
    assert command("wait", "--experiment", "capacity").returncode == 0
    logs = command("logs", "--experiment", "capacity", "--job-only")
    assert "frozen config\n1\n" in logs.stdout and "frozen config\n2\n" in logs.stdout, logs.stderr
    assert not launcher_file(client).exists()
    assert len(list((remote / "sources").glob("*.tar"))) == 1
    assert [pool.name for pool in _open(remote).pools()] == ["server"]
    assert _open(remote).record(ids[0]).launch.pool == "server"
    frozen = _open(remote).record(ids[0]).launch.spec
    assert frozen.repo == str(repo) and frozen.revision != "HEAD"
    # Continuation works without the client's repository: it uses the retained archive.
    continued = command("continue", "--run", ids[0], "--until", "steps=20")
    assert continued.returncode == 0, continued.stderr
    next_id = continued.stdout.split()[0]
    assert command("wait", next_id).returncode == 0
    transfers = [int(line) for line in (remote / "source-transfers").read_text().splitlines()]
    assert sum(size > 0 for size in transfers) == 1
    assert not (client / "sources").exists()
    destination = tmp_path / "fetched files"
    fetched = command("fetch", next_id, "weights.pt", str(destination))
    assert fetched.returncode == 0, fetched.stderr
    assert (destination / "weights.pt").read_text() == "from 10 to 20\n"
    assert command("controller").stdout.startswith("controller: server-alias\nlast loop: ")
    assert command("controller", "unset").returncode == 0
    upgrade(client, development=True)
    assert command("pools").stdout == "local  this computer (default)\n"
    assert launcher_file(client).exists()


def test_loop_survives_an_empty_queue_and_places_later_work(
    server: tuple[Path, Path],
    tmp_path: Path,
) -> None:
    _, remote = server
    env = {**os.environ, "ETUDE_HOME": str(remote), "ETUDE_CONTROLLER_LOCAL": "1"}
    with subprocess.Popen(
        [sys.executable, "-m", "etude", "controller", "run"],
        env=env,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.PIPE,
    ) as process:
        try:
            heartbeat = remote / "server-heartbeat"
            _until_while_alive(process, heartbeat.exists)
            job = tmp_path / "job.py"
            job.write_text(
                r"""from etude.jobs import TrainingJob
from tests.launch.tasks import Command, RUNTIME, train_command
from etude.spec import Job, RunRequest
def training_jobs(): return TrainingJob(train=train_command, runtime=RUNTIME, config=Command(command="sleep 0.2"), max_hours=0.01, max_usd=1, name="base", repo=None).runs(1, 2)
"""
            )
            assert command("launch", str(job)).returncode == 0
            scheduler = _open(remote)
            # Read only: the standing loop must finish both runs.
            _until_while_alive(process, lambda: not scheduler.runs())
            assert len(scheduler.runs(done=True)) == 2
            assert all(
                scheduler.read(run.id).outcome == "succeeded" for run in scheduler.runs(done=True)
            )
        finally:
            process.terminate()
            process.wait(timeout=5)


def _until_while_alive(process: subprocess.Popen[bytes], done: Callable[[], bool]) -> None:
    """Wait for the standing loop to make `done` true; fail as soon as it exits.

    The only time limit catches a hung loop. Progress is judged by the condition,
    not the clock, because cold CLI starts on a loaded machine take seconds.
    """
    give_up = time.monotonic() + 300
    while not done():
        assert process.poll() is None, process.stderr.read() if process.stderr else ""
        assert time.monotonic() < give_up, "the server loop made no progress"
        time.sleep(0.05)


def test_waiting_work_warns_when_loop_is_absent_or_stale(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.setenv("ETUDE_HOME", str(tmp_path))
    upgrade(tmp_path, development=True)
    scheduler = _open(tmp_path)
    scheduler.turn_pool("local", off=True)
    scheduler.add_pool(Pool(name="waiting"))
    scheduler.queue(Job(command="true", max_hours=1, max_usd=Decimal(1)), pool="waiting")
    scheduler.tick()
    assert warning(scheduler) is not None
    assert main(["controller"]) == 0
    assert "no controller loop" in capsys.readouterr().err
    (tmp_path / "server-heartbeat").write_text("2000-01-01T00:00:00+00:00")
    assert main(["status"]) == 0
    assert "no controller loop" in capsys.readouterr().err


def test_fetch_checks_digest_before_replacing_client_file(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def bad_reply(*args: object, **kwargs: object) -> subprocess.CompletedProcess[bytes]:
        return subprocess.CompletedProcess(
            [], 0, json.dumps({"body": "bmV3", "sha256": "bad"}).encode()
        )

    target = tmp_path / "result"
    target.write_text("old")
    monkeypatch.setattr(subprocess, "run", bad_reply)
    with pytest.raises(LauncherError, match="digest mismatch"):
        PythonClient("alias").fetch("run", "result", tmp_path)
    assert target.read_text() == "old"


def test_remote_queue_preserves_choice_without_local_database(
    server: tuple[Path, Path],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client, remote = server
    monkeypatch.delenv("ETUDE_SERVER_URL", raising=False)
    monkeypatch.delenv("ETUDE_SERVER_KEY", raising=False)
    assert command("pool", "add", "waiting").returncode == 0
    path = tmp_path / "queued.py"
    path.write_text(
        r"""from etude.jobs import TrainingJob
from tests.launch.tasks import Command, RUNTIME, train_command
from etude.spec import Job, RunRequest
def training_jobs(): return TrainingJob(train=train_command, runtime=RUNTIME, config=Command(command="true"), max_hours=1, max_usd=1, name="base", repo=None).runs(1, 2)
"""
    )
    result = command("queue", str(path), "--pool", "waiting")
    assert result.returncode == 0, result.stderr
    ids = [line.split()[0] for line in result.stdout.splitlines()]
    assert len(ids) == 2
    scheduler = _open(remote)
    assert all(scheduler.record(id).launch.autorun for id in ids)
    assert all(scheduler.read(id).phase == "queued" for id in ids)
    assert "server:" not in command("status", ids[0]).stdout
    # The controller supplies the URL. Submission and status need no web request.
    shim = tmp_path / "bin/ssh"
    shim.write_text(
        shim.read_text().replace(
            "import json, os, subprocess, sys",
            "import json, os, subprocess, sys\n"
            "os.environ.update(ETUDE_SERVER_URL='https://server.example', "
            f"ETUDE_SERVER_KEY={IssuerKey.generate().text()!r})",
        )
    )
    queued = command("queue", str(path), "--pool", "waiting")
    assert queued.returncode == 0, queued.stderr
    links = {
        name: f"server: https://server.example/runs/{scheduler.record(name).uid}" for name in ids
    }
    assert all(link in queued.stdout.splitlines() for link in links.values())
    shown = command("status", ids[0])
    assert shown.returncode == 0, shown.stderr
    assert links[ids[0]] in shown.stdout.splitlines() and "localhost" not in shown.stdout
    assert not launcher_file(client).exists()


def test_run_on_the_server_pool_admits_owned_work_under_a_zero_ceiling(
    server: tuple[Path, Path],
    tmp_path: Path,
) -> None:
    client, remote = server
    path = tmp_path / "owned.py"
    path.write_text("""from etude.jobs import TrainingJob
from tests.launch.tasks import Command, RUNTIME, train_command

def training_jobs() -> list[TrainingJob]:
    return [TrainingJob(name="base", train=train_command, runtime=RUNTIME,
                        config=Command(command="true"), repo=None, max_hours=1, max_usd=1)]
""")
    assert command("limit", "set", "owned", "--max-usd", "0").returncode == 0
    result = command(
        "run",
        str(path),
        "--pool",
        "server",
        "--source",
        str(remote / "track"),
        "--detach",
    )
    assert result.returncode == 75, result.stderr
    scheduler = _open(remote)
    assert scheduler.record("owned/base@0").launch.pool == "server"
    assert (ceiling := scheduler.limit("owned")) is not None
    assert ceiling.max_usd == ceiling.committed_usd == 0
    assert not launcher_file(client).exists()
    assert command("wait", "--experiment", "owned").returncode == 0


def test_python_api_uses_server_and_preserves_checkpoint_ancestry(
    server: tuple[Path, Path],
    tmp_path: Path,
) -> None:
    client, remote = server
    job = Job(
        command='echo "to $ETUDE_UNTIL_VALUE"; '
        'echo weights > "$ETUDE_OUTPUT_DIR/weights"; '
        'printf \'{"clocks":{"steps":%s}}\' '
        '"$ETUDE_UNTIL_VALUE" > "$ETUDE_OUTPUT_DIR/etude-result.json"',
        max_hours=0.01,
        max_usd=Decimal(1),
        until=Until.parse("steps=10"),
    )
    (first,) = launch(job)
    assert wait(first, every=0.02, timeout=10)[0].outcome == "succeeded"
    assert status(first).clocks == {"steps": 10}
    assert job_text(logs(run=first, refresh=True)) == "to 10\n"
    assert fetch(first, "weights", tmp_path / "out").read_text() == "weights\n"
    pair = launch(job.runs(1, 2))
    assert all(s.outcome == "succeeded" for s in wait(*pair, every=0.02, timeout=10))
    assert command("pool", "add", "waiting").returncode == 0
    queued = queue(job.runs(3, 4), pool="waiting")
    assert all(cancel(run).outcome == "cancelled" for run in queued)
    assert not launcher_file(client).exists()


def test_controller_installs_its_extra_and_recovers_if_the_program_goes_missing(
    server: tuple[Path, Path],
    capfd: pytest.CaptureFixture[str],
) -> None:
    client, remote = server
    (installed,) = (remote / "programs").iterdir()  # sent by `controller set`
    assert (installed / "etude" / "launch" / "cli.py").exists()
    subprocess.run(
        [
            installed / ".venv/bin/python",
            "-c",
            """
from importlib.metadata import version
from importlib.util import find_spec

version("duckdb")
version("websockets")
for name in ("boto3", "botocore", "s3transfer", "moto"):
    assert find_spec(name) is None, name
""",
        ],
        check=True,
        timeout=20,
    )
    assert main(["pools"]) == 0
    assert capfd.readouterr().out == "server  the controller (default)\n"
    shutil.rmtree(installed)
    assert main(["pools"]) == 0  # The missing program is sent before the read starts.
    assert capfd.readouterr().out == "server  the controller (default)\n"
    assert (installed / "etude" / "launch" / "cli.py").exists()
    assert not launcher_file(client).exists()


@pytest.mark.parametrize("install_seconds, expected_calls", [(20.0, 2), (3.0, 3)])
def test_log_deadline_includes_missing_server_installation(
    monkeypatch: pytest.MonkeyPatch, install_seconds: float, expected_calls: int
) -> None:
    elapsed = 0.0
    calls = 0

    def transport(
        command: list[str], *, timeout: float, **options: object
    ) -> subprocess.CompletedProcess[bytes]:
        nonlocal elapsed, calls
        if "-G" in command:
            return subprocess.CompletedProcess(
                command, 0, b"connecttimeout none\nserveraliveinterval 0\n", b""
            )
        calls += 1
        duration = (1.0, install_seconds, 3.0)[calls - 1]
        elapsed += min(duration, timeout)
        if duration > timeout:
            raise subprocess.TimeoutExpired(command, timeout)
        return subprocess.CompletedProcess(command, 97 if calls == 1 else 0, b"{}", b"")

    monkeypatch.setattr(time, "monotonic", lambda: elapsed)
    monkeypatch.setattr(subprocess, "run", transport)
    with pytest.raises(LauncherError, match="did not answer|time limit reached"):
        PythonClient("fixture-server").logs(run="chosen", refresh=True, timeout=5)
    assert elapsed == 5
    assert calls == expected_calls


def test_a_machine_that_cannot_be_a_server_is_refused_with_a_reason(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("ETUDE_HOME", str(tmp_path / "client"))
    upgrade(tmp_path / "client", development=True)
    monkeypatch.delenv("ETUDE_CONTROLLER_LOCAL", raising=False)
    scripts = tmp_path / "bin"
    scripts.mkdir()
    ssh = scripts / "ssh"
    ssh.write_text("#!/bin/sh\necho 'python3.12: command not found' >&2\nexit 127\n")
    ssh.chmod(0o700)
    monkeypatch.setenv("PATH", str(scripts) + os.pathsep + os.environ["PATH"])
    refused = command("controller", "set", "no-python")
    assert refused.returncode == 1
    assert "could not take the program: python3.12: command not found" in refused.stderr
    assert command("controller").stdout.startswith("controller: this machine")


def test_server_keeps_source_history_and_checks_out_on_client(
    server: tuple[Path, Path],
    repository: tuple[Path, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client, remote = server
    repo, origin = repository
    monkeypatch.setenv("ETUDE_HOME", str(client))
    (repo / "train").write_text("client snapshot\n")
    job = repo.parent / "snapshot.py"
    job.write_text(
        f'from etude.jobs import TrainingJob\nfrom tests.launch.tasks import Command, RUNTIME, train_command\ndef training_jobs(): return TrainingJob(name="base", train=train_command, config=Command(command="true"), runtime=RUNTIME, max_hours=1, repo={str(repo)!r})\n'
    )
    assert command("pool", "add", "waiting").returncode == 0
    sent = command("queue", str(job), "--pool", "waiting")
    assert sent.returncode == 0, sent.stderr
    id = sent.stdout.split()[0]
    record = _open(remote).record(id)
    assert record.launch.source is not None and record.launch.source.snapshot
    assert record.launch.source.origin == str(origin)
    assert git(origin, "rev-parse", f"refs/etude/runs/{id}") == record.launch.spec.revision
    repo.rename(repo.with_name("unavailable"))
    listed = command("runs", "--experiment", record.experiment)
    assert listed.returncode == 0 and id in listed.stdout, listed.stderr
    destination = client / "recovered"
    result = command("source", id, str(destination))
    assert result.returncode == 0, result.stderr
    assert (destination / "train").read_text() == "client snapshot\n"
    assert not launcher_file(client).exists()
    assert _open(remote).read(id).phase == "queued"


def test_remote_resume_keeps_one_run_and_its_previous_attempt(
    server: tuple[Path, Path],
    tmp_path: Path,
) -> None:
    client, remote = server
    spec = Job(
        command='echo "$ETUDE_UNTIL_VALUE" > "$ETUDE_OUTPUT_DIR/result"; printf \'{"clocks":{"steps":%s}}\' "$ETUDE_UNTIL_VALUE" > "$ETUDE_OUTPUT_DIR/etude-result.json"',
        max_hours=0.01,
        until=Until(clock="steps", value=10),
    )
    (identity,) = launch(RunRequest(job=spec, seed=7))
    assert wait(identity, every=0.02, timeout=10)[0].outcome == "succeeded"
    resumed = RunRequest(
        job=spec.model_copy(update={"until": Until(clock="steps", value=20)}),
        seed=7,
        id=identity,
        resume=True,
    )
    assert launch(resumed)[0] == identity
    seen = wait(identity, every=0.02, timeout=10)[0]
    assert (seen.outcome, seen.attempts, seen.clocks) == ("succeeded", 2, {"steps": 20})
    assert fetch(identity, "result", tmp_path / "resumed").read_text() == "20\n"
    assert not launcher_file(client).exists()
    assert len(_open(remote).runs(done=True)) == 1


def test_server_loop_backs_off_while_steady_and_resets_on_change(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("ETUDE_HOME", str(tmp_path / "home"))
    (tmp_path / "home").mkdir()
    b = bench(tmp_path)
    assert not hasattr(b.scheduler, "pace_state")
    sleeps: list[float] = []

    class _Stop(BaseException):
        pass

    def fake_sleep(seconds: float) -> None:
        sleeps.append(seconds)
        if len(sleeps) == 5:
            # Queue a new run so the next pass sees a state change.
            b.scheduler.queue(Job(command="true", max_hours=0.1, max_usd=Decimal(1)), rent="l4")
        elif len(sleeps) >= 10:
            raise _Stop

    monkeypatch.setattr("etude.launch.remote_controller.time.sleep", fake_sleep)
    with pytest.raises(_Stop):
        loop(b.scheduler)
    # Idle steady passes cap at 4 s so newly queued runs start promptly.
    assert sleeps[:5] == [1.0, 2.0, 4.0, 4.0, 4.0]
    # Active steady passes reset to 1 s on change, then back off to 10 s.
    assert sleeps[5:10] == [1.0, 2.0, 4.0, 8.0, 10.0]


def test_controller_loop_bills_at_most_once_an_hour(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("ETUDE_HOME", str(tmp_path))
    b = bench(tmp_path)
    b.scheduler.rent("l4", hours=4)
    start = b.clock()
    gaps = iter((3599, 1))

    class _Stop(BaseException):
        pass

    def sleep(seconds: float) -> None:
        gap = next(gaps, None)
        if gap is None:
            raise _Stop
        b.clock.advance(gap)

    monkeypatch.setattr("etude.launch.remote_controller.time.sleep", sleep)
    with pytest.raises(_Stop):
        loop(b.scheduler)
    assert b.service.billing_requests == [start, start + timedelta(hours=1)]


def test_server_rejects_traversal_commits_and_sanitizes_remote_stderr(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("ETUDE_HOME", str(tmp_path / "home"))
    with pytest.raises(ValidationError):
        Source(repo="r", commit="../../escape", sha256="0" * 64, body="")
    with pytest.raises(LauncherError, match="invalid source commit"):
        retain("r", "../../escape", b"body")
    # Even if a pre-existing file sat at stored(repo, "../../escape"), resolve refuses the shortcut.
    bad = stored("r", "../../escape")
    bad.parent.mkdir(parents=True, exist_ok=True)
    bad.write_bytes(b"body")
    with pytest.raises(LauncherError):
        resolve(str(tmp_path), "../../escape")

    leaked = (
        b"Proxy error https://token:SECRET789@proxy.example/simple\n"
        b"Authorization: Bearer SECRET789\n"
    )

    def fail_run(*args: object, **kwargs: object) -> subprocess.CompletedProcess[bytes]:
        return subprocess.CompletedProcess([], 1, b"", leaked)

    monkeypatch.setattr("etude.launch.remote_controller.subprocess.run", fail_run)
    with pytest.raises(LauncherError) as install_err:
        install("lab.local")
    assert "SECRET789" not in str(install_err.value)
    assert "token:" not in str(install_err.value)

    with pytest.raises(LauncherError) as req_err:
        PythonClient("lab.local").status("exp/job@0")
    assert "SECRET789" not in str(req_err.value)
    assert "token:" not in str(req_err.value)
