"""The `etude` command over HTTP, with Postgres and a joined worker for run round trips."""

from __future__ import annotations

import json
import subprocess
import sys
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import Thread

import pytest

from etude.cli import main
from etude.errors import LauncherError
from etude.experiment import observe
from etude.launch.client import server, standing, wait
from etude.launch.records import Pool, Target
from etude.launch.schemas import Packet
from etude.reconciler.declarations import read_training_jobs
from etude.reconciler.local import train
from etude.server.provisioner import rent_requested
from etude.spec import Runtime
from etude.storage_timeout import StorageUnavailable
from etude.train.read import read
from tests.launch.fake import bench
from tests.postgres import fresh_database
from tests.served import operating, served


@pytest.fixture(autouse=True)
def _command_environment(command_python: str, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("ETUDE_SERVER_URL", raising=False)
    monkeypatch.delenv("ETUDE_SERVER_KEY", raising=False)
    monkeypatch.setenv("ETUDE_TEST_PYTHON", command_python)
    monkeypatch.setattr("tests.launch.tasks.RUNTIME", Runtime(python=command_python))


def _add_default_pool() -> None:
    client = server()
    client.add_pool(Pool(name="local"))
    client.set_default(Target(pool="local"))


JOB_FILE = r"""from etude.jobs import TrainingJob
from tests.launch.tasks import Command, RUNTIME, train_command

import sys
from etude.spec import RunRequest
from decimal import Decimal
from pathlib import Path
command = f"{sys.executable} {Path(__file__).parent / 'train.py'}"
here = Path(__file__).parent


def training_jobs(steps: int = 26000, seeds: int = 2) -> list[RunRequest]:
    return [run for arm in ("small", "large") for run in
            TrainingJob(train=train_command, runtime=RUNTIME, config=Command(command=command, text=(here / (arm + ".toml")).read_text()), max_hours=0.1, max_usd=Decimal(5), until=f"steps={steps}", name=arm, experiment="capacity", repo=None).runs(*range(1, seeds + 1))]


if __name__ == "__main__":
    raise SystemExit("the command must not run this block")
"""


# A tracked job: it resumes from the checkpoint its run, or its parent, recorded.
TRAIN = """
import os
from pathlib import Path
from etude.records import Clock
from etude.train.tracking import track
run = track(clocks=[Clock(name='steps', kind='step', meaning='training steps')])
latest = (run._checkpoint_here(_saved_checkpoint) if (_saved_checkpoint := run._latest_record()) is not None else None)
start = 0 if latest is None else int(latest.at["steps"])
target = int(os.environ["ETUDE_UNTIL_VALUE"])
config = Path(os.environ["ETUDE_CONFIG"]).read_text()
print(f"{config} seed {os.environ['ETUDE_SEED']} from {start} to {target}")
weights = Path(os.environ["ETUDE_OUTPUT_DIR"]) / "weights.pt"
weights.write_text("weights\\n")
run.log({"start": start, "seed": int(os.environ['ETUDE_SEED'])}, steps=target)
run.checkpoint(weights, steps=target)
run.finish()
"""


def run(capsys: pytest.CaptureFixture[str], *argv: str) -> list[str]:
    assert main(argv) == 0
    # Reads end with their snapshot time, which these assertions do not pin.
    return [
        line
        for line in capsys.readouterr().out.splitlines()
        if ": state from " not in line and not line.startswith("read at ")
    ]


@pytest.mark.parametrize(
    "argv",
    [
        ("source", "coin/coin@0"),
        ("cancel", "--job", "coin"),
        ("wait", "--experiment", "coin"),
    ],
)
def test_remote_selection_requires_a_server(
    argv: tuple[str, ...], capsys: pytest.CaptureFixture[str]
) -> None:
    assert main(argv) == 1
    assert "ETUDE_SERVER_URL is not set" in capsys.readouterr().err


@pytest.mark.parametrize(
    ("reference", "identity"),
    [
        (("coin-seed-0",), "coin-seed-0"),
        (("coin/coin-seed-0",), "coin/coin-seed-0"),
        (("coin-seed-0", "--experiment", "coin"), "coin/coin-seed-0"),
    ],
)
def test_continue_explains_how_to_read_or_change_a_local_run(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    reference: tuple[str, ...],
    identity: str,
) -> None:
    with operating(fresh_database(), monkeypatch):
        assert main(["continue", "--run", *reference, "--until", "updates=30"]) == 1
    error = capsys.readouterr().err
    assert f"no run named {identity!r}" in error
    assert "etude report FILE" in error
    assert "new --experiment" in error


def test_continue_help_explains_experiment_without_a_file(
    capsys: pytest.CaptureFixture[str],
) -> None:
    assert main(["continue", "--help"]) == 0
    help_text = " ".join(capsys.readouterr().out.split())
    assert "experiment label qualifying a bare run id" in help_text
    assert "defaults to this computer's tracking directory" in help_text
    assert "file stem" not in help_text


def test_a_job_file_launches_runs_and_continues_one_seed_on_its_host(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    for arm in ("small", "large"):
        (tmp_path / f"{arm}.toml").write_text(f"arm = {arm}")
    (tmp_path / "job.py").write_text(JOB_FILE)
    (tmp_path / "train.py").write_text(TRAIN)

    with served(tmp_path, monkeypatch) as live:
        launched = run(capsys, "launch", str(tmp_path / "job.py"), "--experiment", "capacity")
        # The provisioner can place a run between admission and the CLI's status read.
        ids = [
            line.split()[0]
            for line in launched
            if line.endswith(("  new, queued", "  new, running"))
        ]
        assert ids == [f"capacity/{arm}@{seed}" for arm in ("small", "large") for seed in (1, 2)]

        # History includes runs even if a quick one finished before the read.
        wait(ids[0], every=0.05, timeout=30)
        history = run(capsys, "runs")
        assert [line.split()[0] for line in history] == ids
        results = wait(*ids, every=0.05, timeout=30)
        for result in results:
            assert result.outcome == "succeeded", live.scheduler.logs(run=result.run)
        done = run(capsys, "wait", *ids)
        assert all("done: succeeded, steps 26000" in line for line in done[:4])
        logs = run(capsys, "logs", "--run", ids[3])
        assert any(line.startswith("launch ") and line.endswith(": admitted") for line in logs)
        assert logs.count("arm = large seed 2 from 0 to 26000") == 1

        assert run(capsys, "status") == []
        assert [
            line.split()[0] for line in run(capsys, "status", "--experiment", "capacity")
        ] == ids

        source = tmp_path / "machine" / "track"
        continued = run(
            capsys, "continue", "--run", ids[3], "--until", "steps=63000", "--source", str(source)
        )
        child = continued[0].split()[0]
        assert child != ids[3]
        (result,) = wait(child, every=0.05, timeout=30)
        assert result.outcome == "succeeded", live.scheduler.logs(run=child)
        assert result.clocks["steps"] == 63000
        followed = run(capsys, "logs", "--run", child, "--job-only", "--follow", "--timeout", "5")
        assert followed.count("arm = large seed 2 from 26000 to 63000") == 1
        assert any("collected final output" in line for line in followed)
        assert not any("incomplete" in line or "retrieval failed" in line for line in followed)
        tracked = read(source, "capacity", child)
        assert tracked.points("start", "steps").y.tolist() == [26000]
        assert tracked.points("seed", "steps").y.tolist() == [2]
        assert main(["fetch", child, "weights.pt", str(tmp_path / "out")]) == 1
        assert "ran on local-host without bucket storage" in capsys.readouterr().err


def test_an_experiment_file_launches_runs_of_its_experiment(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    (tmp_path / "train.py").write_text(
        """from etude.records import Clock
from etude.train.tracking import track
run = track(clocks=[Clock(name='steps', kind='step', meaning='training steps')])
run.log({"loss": 0.5}, steps=1)
run.finish()
"""
    )
    (tmp_path / "ppo.py").write_text(
        r"""from etude.jobs import TrainingJob
from tests.launch.tasks import Command, RUNTIME, train_command
import sys
from pathlib import Path
from etude.spec import Job
def training_jobs() -> Job:
    train = Path(__file__).parent / 'train.py'
    return TrainingJob(train=train_command, runtime=RUNTIME, config=Command(command=f'{sys.executable} {train}'), max_hours=0.1, name="base", repo=None)
def eval_jobs(state):
    return []
"""
    )
    with served(tmp_path, monkeypatch):
        launched = run(capsys, "launch", str(tmp_path / "ppo.py"))
        assert launched[0] in ("ppo/base@0  new, queued", "ppo/base@0  new, running")
        (result,) = wait("ppo/base@0", every=0.05, timeout=30)
        assert result.outcome == "succeeded"
        # What `etude eval ppo.py` reads from a source containing its tracked runs.
        assert [each.name for each in observe(tmp_path / "machine" / "track", "ppo").runs] == [
            "base@0"
        ]
        # An explicit launch label overrides the file and its job declaration.
        other = tmp_path / "league.py"
        named = (tmp_path / "ppo.py").read_text().replace(")\n", ", experiment='ppo')\n", 1)
        other.write_text(named)
        assert main(["launch", str(other), "--experiment", "league"]) == 0
        (stored,) = standing("league")
        assert stored.record.id == "league/base@0"
        wait(stored.record.id, every=0.05, timeout=30)


@pytest.mark.parametrize(
    "definition",
    [
        "def training_jobs(): return 42",
        "training_jobs = 42",
        "job = None",
    ],
)
def test_invalid_python_file_does_not_submit_work(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    definition: str,
) -> None:
    path = tmp_path / "job.py"
    path.write_text(definition)
    with operating(fresh_database(), monkeypatch):
        assert main(["launch", str(path)]) == 1
        assert "training_jobs()" in capsys.readouterr().err
        assert not standing()


def test_turning_off_the_default_pool_refuses_launches(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    (tmp_path / "job.py").write_text(
        r"""from etude.jobs import TrainingJob
from tests.launch.tasks import Command, RUNTIME, train_command
from etude.spec import Job, RunRequest
def training_jobs(): return TrainingJob(train=train_command, runtime=RUNTIME, config=Command(command="true"), max_hours=1, max_usd=1, name="base", repo=None)
"""
    )
    with served(tmp_path, monkeypatch):
        assert run(capsys, "pools") == ["local  local-host; files stay on each machine (default)"]
        assert run(capsys, "pool", "off", "local") == [
            "local  local-host; files stay on each machine (default) (off)"
        ]
        assert main(["launch", str(tmp_path / "job.py")]) == 1
        assert "pool 'local' is turned off" in capsys.readouterr().err
        assert run(capsys, "pools") == [
            "local  local-host; files stay on each machine (default) (off)"
        ]
        assert run(capsys, "machines")[0].startswith("local-host  local  unavailable, owned")


def test_default_target_and_owned_status(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    path = tmp_path / "free.py"
    path.write_text(
        r"""from etude.jobs import TrainingJob
from tests.launch.tasks import Command, RUNTIME, train_command
def training_jobs(): return TrainingJob(train=train_command, runtime=RUNTIME, config=Command(command="echo free"), name="base", max_hours=0.1, repo=None)
"""
    )
    with served(tmp_path, monkeypatch, pool="joined"):
        assert run(capsys, "default", "--pool", "joined") == ["default: pool joined, rent none"]
        assert main(["default"]) == 1
        assert "needs a pool, an on-demand or both" in capsys.readouterr().err
        identity = "free/base@0"
        launched = run(capsys, "launch", str(path))
        assert launched[0] in (f"{identity}  new, queued", f"{identity}  new, running")
        (result,) = wait(identity, every=0.05, timeout=30)
        assert result.outcome == "succeeded"
        line = run(capsys, "status", identity)[0]
        assert "machine joined-host" in line and "1 of 3 attempts used" in line
        assert run(capsys, "machines")[0].startswith("joined-host  joined  available, owned")
        for old in ("--on", "--reserve"):
            assert main(["launch", str(path), old]) == 2
            capsys.readouterr()


def test_a_second_bucket_or_place_is_a_second_pool_not_a_second_provider(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    with operating(fresh_database(), monkeypatch):
        image = "r/e@sha256:" + "a" * 64
        assert run(capsys, "providers") == []
        account = ["provider", "set", "runpod", "--kind", "runpod", "--registry", "r1", "--storage"]
        assert main([*account, "west"]) == 1
        assert "storage_not_found" in capsys.readouterr().err
        west = ["storage", "add", "west", "--bucket", "b-west", "--prefix", "etude"]
        assert main(west) == 1  # the provider is always stated
        assert "--provider" in capsys.readouterr().err
        west += ["--provider", "s3", "--region"]
        assert run(capsys, *west, "us-west-2") == ["west  s3://b-west/etude  us-west-2"]
        run(
            capsys,
            "storage",
            "add",
            "eu",
            "--bucket",
            "b-eu",
            "--prefix",
            "etude",
            "--provider",
            "s3",
            "--region",
            "eu-west-1",
        )
        assert run(capsys, *account, "west") == ["runpod  runpod  storage west"]

        l4 = ["--provider", "runpod", "--gpu", "NVIDIA L4", "--image", image]
        run(capsys, "ondemand", "add", "l4", *l4, "--max-usd-per-hour", "0.80")
        listed = run(
            capsys, "ondemand", "add", "l4-eu", *l4, "--data-center", "EU-RO-1", "--storage", "eu"
        )
        assert listed == [
            "l4  NVIDIA L4 on runpod; up to 1 at once under $0.80/hour; records in west",
            "l4-eu  NVIDIA L4 on runpod in EU-RO-1; up to 1 at once; records in eu",
        ]

        run(
            capsys, *account, "eu"
        )  # the provider's storage changes; an added on-demand keeps its own
        assert run(capsys, "ondemands")[0].endswith("records in west")
        assert main(["ondemand", "image", "local", image]) == 1
        assert "no on-demand named 'local'" in capsys.readouterr().err
        assert main(["ondemand", "image", "l4", "r/e@sha256:" + "b" * 64]) == 0


@pytest.mark.parametrize("cohort", [False, True])
def test_launch_makes_machines_that_start_themselves(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    cohort: bool,
) -> None:
    b = bench()
    path = tmp_path / "job.py"
    path.write_text(
        r"""from etude.jobs import TrainingJob
from tests.launch.tasks import Command, RUNTIME, train_command
from etude.spec import Job, RunRequest
def training_jobs(): return TrainingJob(train=train_command, runtime=RUNTIME, config=Command(command="train"), max_hours=1, max_usd=1, name="base", repo=None)"""
        + (".runs(1, 2)" if cohort else "")
    )
    with operating(b.url, monkeypatch):
        lines = run(
            capsys, "launch", str(path), "--rent", "l4", "--source", str(tmp_path / "track")
        )
        ids = [line.split()[0] for line in lines if "new, queued" in line]
        assert ids == (["job/base@1", "job/base@2"] if cohort else ["job/base@0"])
        assert not b.service.sessions  # Web admits, the provisioner rents.
        b.scheduler.tick()
        packets = [held.packet for held in b.service.sessions.values()]
        assert {work.run for packet in packets for work in packet.work} == set(ids)
        assert all(packet.autorun for packet in packets)


def test_explicit_rent_uses_the_same_startup_rule(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    b = bench()
    with operating(b.url, monkeypatch):
        assert run(capsys, "rent", "l4", "--hours", "1")[0].startswith(
            "asked to rent from l4 for 1 hours: "
        )
        assert not b.service.sessions
        rent_requested(b.store, b.scheduler, b.clock)
        (held,) = b.service.sessions.values()
        assert held.packet.autorun and held.packet.kept and not held.packet.work


def test_session_does_not_create_a_launcher_database(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("ETUDE_HOME", str(tmp_path / "launcher"))
    directory = tmp_path / "session"
    directory.mkdir()
    packet = Packet(
        session="r",
        deadline=datetime.now(UTC) + timedelta(seconds=1),
        work=(),
        kept=False,
        autorun=False,
        cap_usd=Decimal(0),
    )
    (directory / "packet.json").write_text(packet.model_dump_json())
    assert main(["worker", str(directory)]) == 0
    assert (directory / "ended").exists()
    assert not (tmp_path / "launcher").exists()


def test_bootstrap_session_carries_records_without_a_launcher(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("ETUDE_HOME", str(tmp_path / "launcher"))
    monkeypatch.delenv("RUNPOD_POD_ID", raising=False)
    uploads: list[bytes] = []
    bootstrap: bytes = b""

    class BucketHandler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            self.send_response(200)
            self.end_headers()
            self.wfile.write(bootstrap if self.path == "/bootstrap" else b'{"stop":[],"work":[]}')

        def do_POST(self) -> None:
            uploads.append(self.rfile.read(int(self.headers["Content-Length"])))
            self.send_response(204)
            self.end_headers()

        def log_message(self, format: str, *args: object) -> None:
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), BucketHandler)
    url = f"http://127.0.0.1:{server.server_port}"
    packet = Packet(
        session="r", deadline=datetime.now(UTC) + timedelta(seconds=10), work=(), kept=False
    )
    bootstrap = json.dumps(
        {
            "packet": packet.model_dump(mode="json"),
            "fetch": {},
            "inbox_url": url + "/inbox",
            "out": {"prefix": "out/", "form": {"url": url + "/upload", "fields": {}}},
        }
    ).encode()
    thread = Thread(target=server.serve_forever)
    thread.start()
    try:
        monkeypatch.setenv("ETUDE_BOOTSTRAP_URL", url + "/bootstrap")
        done = subprocess.run(
            [
                sys.executable,
                "-m",
                "etude",
                "worker",
                "--root",
                str(tmp_path / "sessions"),
            ],
            capture_output=True,
            timeout=15,
        )
        assert done.returncode == 0, done.stderr
        assert (tmp_path / "sessions/r/ended").exists()
        assert any(b"out/receipt" in upload for upload in uploads)
        assert any(b"out/ended" in upload for upload in uploads)
    finally:
        server.shutdown()
        server.server_close()
        thread.join()


def test_a_job_file_takes_parameters_and_records_them_on_each_run(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    path = tmp_path / "job.py"
    path.write_text(
        r"""from __future__ import annotations
from etude.jobs import TrainingJob
from tests.launch.tasks import Command, RUNTIME, train_command
from etude.spec import Job, RunRequest
def training_jobs(hidden: int = 256, seeds: int = 1, lr: float = 0.1, fast: bool = False,
         tag='x', shape: list[int] | None = None) -> list[RunRequest]:
    assert type(hidden) is int and type(lr) is float and type(fast) is bool
    job = TrainingJob(train=train_command, runtime=RUNTIME, config=Command(command=f'echo {hidden} {lr} {fast} {tag}'), max_hours=0.01, max_usd=1, name=f'h{hidden}', repo=None)
    return job.runs(*range(seeds))
"""
    )

    with operating(fresh_database(), monkeypatch):
        _add_default_pool()
        sent = run(capsys, "launch", str(path), "--hidden", "512", "--seeds", "2", "--fast")
        assert [line.split()[0] for line in sent if "new, queued" in line] == [
            "job/h512@0",
            "job/h512@1",
        ]
        records = [item.record for item in standing("job")]
        expected = {"hidden": 512, "seeds": 2, "lr": 0.1, "fast": True, "tag": "x"}
        assert [record.launch.params for record in records] == [expected, expected]
        # Identity comes from what runs, not from the arguments that led there.
        run(capsys, "launch", str(path), "--hidden", "512", "--fast", "--tag", "x")
        assert [item.record for item in standing("job")] == records

        for wrong in (("--width", "3"), ("hidden=512",), ("--hidden", "big")):
            assert main(["launch", str(path), *wrong]) != 0
            assert capsys.readouterr().err


def test_job_help_required_flags_mixed_order_and_collision(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setenv("ETUDE_HOME", str(tmp_path / "home"))
    path = tmp_path / "job.py"
    path.write_text(
        r'''from etude.jobs import TrainingJob
from tests.launch.tasks import Command, RUNTIME, train_command
from etude.spec import Job
def training_jobs(width: int, fast: bool = False):
    """Train a chosen width."""
    return TrainingJob(train=train_command, runtime=RUNTIME, config=Command(command="true"), name=f"width-{width}", max_hours=1, repo=None)
'''
    )
    assert main(["launch", str(path), "--help"]) == 0
    help = capsys.readouterr().out
    assert (
        "--pool" in help
        and "--width" in help
        and "<int>" in help
        and "Train a chosen width" in help
    )
    assert not (tmp_path / "home").exists()
    with operating(fresh_database(), monkeypatch):
        _add_default_pool()
        assert main(["launch", str(path), "--width", "32", "--pool", "local", "--fast"]) == 0
        (stored,) = standing("job")
        assert stored.record.launch.params == {"width": 32, "fast": True}
        assert main(["launch", str(path), "--width", "64", "--experiment", "wider"]) == 0
        (wider,) = standing("wider")
        assert wider.record.id == "wider/width-64@0"
    path.write_text(r"""def training_jobs(pool: str): return None
""")
    assert main(["launch", str(path), "--help"]) == 1
    assert "clashes" in capsys.readouterr().err


@pytest.mark.parametrize("command", ["status", "logs", "cancel"])
def test_missing_launcher_runs_offer_a_reading_remedy(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    command: str,
) -> None:
    arguments = {
        "status": ["coin-seed-0"],
        "logs": ["--run", "coin-seed-0"],
        "cancel": ["coin-seed-0"],
    }
    with operating(fresh_database(), monkeypatch):
        assert main([command, *arguments[command]]) == 1
    error = capsys.readouterr().err
    assert "no run named 'coin-seed-0'" in error
    assert "etude report FILE" in error
    assert "new --experiment" not in error


def test_several_seed_launch_needs_no_extra_flag(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    file = tmp_path / "job.py"
    file.write_text(
        r"""from etude.jobs import TrainingJob
from tests.launch.tasks import Command, RUNTIME, train_command
from etude.spec import Job
def training_jobs() -> Job:
    return TrainingJob(train=train_command, runtime=RUNTIME, config=Command(command="true"), seeds=(0, 1, 2), max_hours=1, name="base", repo=None)
"""
    )
    with operating(fresh_database(), monkeypatch):
        _add_default_pool()
        lines = run(capsys, "launch", str(file))
        assert [line.split()[0] for line in lines if "new, queued" in line] == [
            f"job/base@{seed}" for seed in (0, 1, 2)
        ]


@pytest.mark.parametrize("command", ["launch", "train", "smoke"])
@pytest.mark.parametrize("recipe", [False, True])
def test_legacy_declarations_refuse_before_training_or_submission(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    command: str,
    recipe: bool,
) -> None:
    home = tmp_path / "home"
    monkeypatch.setenv("ETUDE_HOME", str(home))
    path = tmp_path / "legacy.py"
    path.write_text(
        "from pathlib import Path\n"
        "def runs() -> object:\n"
        "    Path(__file__).with_suffix('.called').touch()\n"
        "    raise AssertionError('legacy declaration ran')\n"
        + (
            "from pydantic import BaseModel\n"
            "def train(config: BaseModel) -> None:\n"
            "    Path(__file__).with_suffix('.called').touch()\n"
            if recipe
            else ""
        )
    )
    assert main([command, str(path)]) == 1
    assert "rename runs() to training_jobs()" in capsys.readouterr().err
    assert not path.with_suffix(".called").exists()
    assert not home.exists()
    with pytest.raises(LauncherError, match=r"rename runs\(\) to training_jobs\(\)"):
        read_training_jobs(path)
    with pytest.raises(LauncherError, match=r"rename runs\(\) to training_jobs\(\)"):
        train(path)


def test_new_declaration_takes_precedence_and_help_does_not_invoke_it(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    home = tmp_path / "home"
    monkeypatch.setenv("ETUDE_HOME", str(home))
    path = tmp_path / "sweep.py"
    path.write_text(
        r"""from etude.jobs import TrainingJob
from tests.launch.tasks import Command, RUNTIME, train_command
from pathlib import Path
from etude.spec import Job
def runs() -> Job:
    raise AssertionError('legacy declaration ran')
def training_jobs(width: int = 32) -> list[Job]:
    Path(__file__).with_suffix('.called').touch()
    return [TrainingJob(train=train_command, runtime=RUNTIME, config=Command(command=f'echo {width}'), name=name, seeds=(0, 7), max_hours=1, repo=None) for name in ('small', 'wide')]
"""
    )
    assert main(["launch", str(path), "--help"]) == 1
    assert "rename runs()" in capsys.readouterr().err
    path.write_text(
        path.read_text().replace(
            "def runs() -> Job:\n    raise AssertionError('legacy declaration ran')\n", ""
        )
    )
    assert main(["launch", str(path), "--help"]) == 0
    assert "--width" in capsys.readouterr().out
    assert not path.with_suffix(".called").exists()
    assert not home.exists()
    requests = read_training_jobs(path, ["--width", "64"])
    assert [request.id for request in requests] == [
        "sweep/small@0",
        "sweep/small@7",
        "sweep/wide@0",
        "sweep/wide@7",
    ]
    assert all(request.params == {"width": 64} for request in requests)
    with operating(fresh_database(), monkeypatch):
        _add_default_pool()
        assert main(["launch", str(path), "--width", "64", "--job", "wide", "--seed", "7"]) == 0
        assert "sweep/wide@7  new, queued" in capsys.readouterr().out
        (stored,) = standing("sweep")
        assert (stored.record.id, stored.record.launch.params) == ("sweep/wide@7", {"width": 64})


def test_storage_failure_is_one_line(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    def fail(**kwargs: object) -> None:
        raise StorageUnavailable("storage request failed")

    monkeypatch.setattr("etude.cli.app", fail)
    assert main(["report"]) == 1
    assert capsys.readouterr().err == "etude: storage request failed\n"
