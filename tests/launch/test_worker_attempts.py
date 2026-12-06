"""Real processes on this pool: the session side, its journal and its limits."""

from __future__ import annotations

import hashlib
import json
import os
import shlex
import signal
import subprocess
import sys
import time
from contextlib import ExitStack
from decimal import Decimal
from pathlib import Path

import psycopg
import pytest

from etude import push
from etude.cache import Artifact, Cache, Fetched
from etude.carriage import put_back, restore_set
from etude.errors import LauncherError
from etude.jobs import checkpoint_inputs_for, continue_from
from etude.launch import client
from etude.launch.records import Pool, Status
from etude.launch.schemas import Packet, Work
from etude.launch.worker.attempts import remove_tree
from etude.push import MachineGrant
from etude.records import Clock
from etude.run import runs
from etude.server.store import ServerStore
from etude.spec import Input, Job, Preparation, Resources, RunRequest, Until, Variable, job_id
from etude.storage import DirectoryStorage
from etude.train.read import read
from etude.train.report import training
from tests.experiments import authored
from tests.launch.counting import job_text
from tests.launch.test_source import git
from tests.launch.test_source import repository as repository
from tests.postgres import fresh_database
from tests.run.storage import MeasuredStorage
from tests.served import Served, join_host, operating, pool_scheduler
from tests.train.tracking import open_run

TRAIN = """
test -f "$ETUDE_SOURCE_DIR/train.sh" || exit 3
echo "seed $ETUDE_SEED to $ETUDE_UNTIL_VALUE with $(cat "$ETUDE_CONFIG")"
echo "trained to $ETUDE_UNTIL_VALUE" > "$ETUDE_OUTPUT_DIR/weights.pt"
printf '{"clocks": {"%s": %s, "wall_time_ms": 1500}}' \\
  "$ETUDE_UNTIL_CLOCK" "$ETUDE_UNTIL_VALUE" > "$ETUDE_OUTPUT_DIR/etude-result.json"
"""


def until(job: str, phase: str) -> Status:
    for _ in range(300):
        status = client.status(job)
        if status.phase == phase:
            return status
        time.sleep(0.05)
    raise AssertionError(f"job never reached {phase}: {status}")


@pytest.fixture
def worker_work() -> Work:
    return Work(
        attempt="attempt",
        command="true",
        limit_seconds=20,
        limit_kind="out_of_time",
        seed=None,
        until=None,
        config=None,
        repo=None,
        commit=None,
        run="run",
    )


@pytest.mark.parametrize(
    ("resources", "expected"),
    [
        (
            Resources(vram_gb=1.5, ram_gb=4, vcpus=2),
            {
                "OPENBLAS_NUM_THREADS": "2",
                "MKL_NUM_THREADS": "2",
                "NUMEXPR_NUM_THREADS": "2",
                "VECLIB_MAXIMUM_THREADS": "2",
                "BLIS_NUM_THREADS": "2",
                "ETUDE_ALLOCATED_VCPUS": "2",
                "ETUDE_ALLOCATED_RAM_GB": "4.0",
                "ETUDE_ALLOCATED_VRAM_GB": "1.5",
            },
        ),
        (Resources(vram_gb=0.5), {"ETUDE_ALLOCATED_VRAM_GB": "0.5"}),
        (Resources(vram_gb=8, ram_gb=16, vcpus=4, exclusive=True), {}),
        (None, {}),
    ],
)
def test_worker_exports_only_the_attempts_reserved_resources(
    tmp_path: Path,
    worker_work: Work,
    resources: Resources | None,
    expected: dict[str, str],
) -> None:
    session = tmp_path / "machine" / "sessions" / "test"
    session.mkdir(parents=True)
    script = """\
import json
import os

print(json.dumps({k: v for k, v in os.environ.items() if
    k.startswith('ETUDE_ALLOCATED_') or k.endswith(('_NUM_THREADS', '_MAXIMUM_THREADS'))}))
"""
    work = worker_work.model_copy(
        update={
            "command": shlex.join([sys.executable, "-c", script]),
            "resources": resources,
            "environment": (
                Variable(name="OMP_NUM_THREADS", value="1"),
                Variable(name="ETUDE_ALLOCATED_VCPUS", value="999"),
                Variable(name="ETUDE_ALLOCATED_RAM_GB", value="999"),
                Variable(name="ETUDE_ALLOCATED_VRAM_GB", value="999"),
            ),
        }
    )
    Packet(session=session.name, deadline=None, work=(work,)).place(session, {})
    subprocess.run([sys.executable, "-m", "etude", "worker", str(session)], check=True, timeout=25)
    log = session / "attempts" / work.attempt / "log"
    assert json.loads(log.read_text()) == {"OMP_NUM_THREADS": "1", **expected}


def test_worker_sigterm_waits_for_attempt_cleanup_before_ending(
    tmp_path: Path, worker_work: Work
) -> None:
    session = tmp_path / "machine" / "sessions" / "test"
    (session / "sources").mkdir(parents=True)
    (session / "sources" / "sentinel").touch()
    work = worker_work.model_copy(
        update={
            "command": 'kill -TERM "$PPID"; exec sleep 5',
            "cleanup": (
                'test -f "$ETUDE_SOURCE_DIR/../../../sources/sentinel" && '
                'test ! -e "$ETUDE_SOURCE_DIR/../../../ended" && '
                'printf cleaned > "$ETUDE_OUTPUT_DIR/cleaned"'
            ),
            "cleanup_seconds": 3,
        }
    )
    Packet(session=session.name, deadline=None, work=(work,), kept=True).place(session, {})
    stopped = subprocess.run([sys.executable, "-m", "etude", "worker", str(session)], timeout=25)
    assert stopped.returncode == 128 + signal.SIGTERM
    assert (session / "attempts" / work.attempt / "outputs" / "cleaned").read_text() == "cleaned"
    assert (session / "ended").is_file() and not (session / "sources").exists()


@pytest.mark.parametrize("revision", ["HEAD", None])
def test_a_run_from_a_commit_reports_progress_and_keeps_its_outputs(
    tmp_path: Path, revision: str | None, joined_pool: Served, monkeypatch: pytest.MonkeyPatch
) -> None:
    # The archive exceeds this fixture's evidence cap, but the host fetches it in one request.
    monkeypatch.setattr(push, "MAX_FILE_BYTES", 32)
    source_reads = 0
    machine_source = ServerStore.machine_source

    def read_source(store: ServerStore, grant: MachineGrant, digest: str) -> bytes:
        nonlocal source_reads
        source_reads += 1
        return machine_source(store, grant, digest)

    monkeypatch.setattr(ServerStore, "machine_source", read_source)
    repo = tmp_path / "repo"
    repo.mkdir()
    (repo / "train.sh").write_text(TRAIN)
    for command in (
        ["init", "-q"],
        ["add", "train.sh"],
        ["-c", "user.name=t", "-c", "user.email=t@example.invalid", "commit", "-qm", "train"],
    ):
        subprocess.run(["git", "-C", str(repo), *command], check=True)
    # Explicit HEAD ignores edits; the default executes the working-tree snapshot.
    (repo / "train.sh").write_text("exit 1\n" if revision else TRAIN + "echo snapshot\n")

    spec = Job(
        experiment="capacity",
        command="sh train.sh",
        repo=str(repo),
        revision=revision,
        config="arm = large",
        until=Until.parse("agent_steps=26000"),
        max_hours=0.1,
        max_usd=Decimal(1),
    )
    (first,) = client.launch(RunRequest(job=spec, seed=3))
    (status,) = client.wait(first, every=0.05, timeout=30)
    assert (status.outcome, status.rental_ended) == ("succeeded", None)
    assert source_reads == 1
    assert status.clocks == {"agent_steps": 26_000, "wall_time_ms": 1500}
    suffix = "" if revision else "snapshot\n"
    assert job_text(client.logs(run=first)) == "seed 3 to 26000 with arm = large\n" + suffix
    (attempt,) = joined_pool.scheduler.attempts(first)
    outputs = (
        tmp_path / "machine" / "sessions" / attempt.session / "attempts" / attempt.id / "outputs"
    )
    assert (outputs / "weights.pt").read_text() == "trained to 26000\n"
    with pytest.raises(LauncherError, match="local-host"):
        client.fetch(first, "weights.pt", tmp_path / "out")


CONTINUED = """
import os
from pathlib import Path
from etude.records import Clock
from etude.train.tracking import track
run = track(clocks=[Clock(name='steps', kind='step', meaning='training steps')])
latest = (run._checkpoint_here(_saved_checkpoint) if (_saved_checkpoint := run._latest_record()) is not None else None)
start = 0 if latest is None else int(latest.at["steps"])
kept = "" if latest is None else latest.path.read_text()
target = int(os.environ["ETUDE_UNTIL_VALUE"])
for step in range(start + 1, target + 1):
    run.log({"loss": 1.0 / step}, steps=step)
weights = Path(os.environ["ETUDE_OUTPUT_DIR"]) / "weights.pt"
weights.write_text(kept + f"trained to {target}\\n")
run.checkpoint(weights, steps=target)
run.finish()
"""


def test_a_continuation_starts_from_its_parents_recorded_checkpoint(
    tmp_path: Path, joined_pool: Served
) -> None:
    (tmp_path / "train.py").write_text(CONTINUED)
    spec = Job(
        experiment="capacity",
        command=f"{sys.executable} {tmp_path / 'train.py'}",
        until=Until.parse("steps=2"),
        max_hours=0.1,
        max_usd=Decimal(1),
    )
    (first,) = client.launch(RunRequest(job=spec, seed=3))
    assert client.wait(first, every=0.05, timeout=30)[0].outcome == "succeeded"
    tracked = tmp_path / "machine" / "track"
    with pytest.raises(LauncherError, match="not beyond the checkpoint's steps=2"):
        continue_from(joined_pool.scheduler._store.run(first), "steps=2", source=tracked)
    with pytest.raises(
        LauncherError,
        match="a clock its checkpoint recorded: hours_since_start, running_hours, steps",
    ):
        continue_from(joined_pool.scheduler._store.run(first), "updates=9", source=tracked)

    # Tagging the parent's checkpoint later does not make the continuation another job.
    identity = job_id(
        continue_from(joined_pool.scheduler._store.run(first), "steps=5", source=tracked).job
    )
    parent = open_run(
        resume=True,
        seed=3,
        experiment="capacity",
        clocks=[Clock(name="steps", kind="step", meaning="training steps")],
        run=first,
        directory=tracked,
    )
    parent.tag(1, "best")
    parent.finish()
    assert read(tracked, "capacity", first).checkpoints[0].tags == ("best",)
    # A folder shaped like the run's, without a declaration, is not asked for one;
    # "-" lists it before the declared folder.
    (tracked / "-aside" / first).mkdir(parents=True)
    (tracked / "-aside" / first / "environment.json").write_text("{}")
    measured = MeasuredStorage(DirectoryStorage(tracked))
    continued = continue_from(joined_pool.scheduler._store.run(first), "steps=5", source=measured)
    assert job_id(continued.job) == identity
    assert {key for key in measured.got if key.endswith("run.json")} == {f"{first}/run.json"}

    (second,) = client.launch(continued)
    (status,) = client.wait(second, every=0.05, timeout=30)
    assert (status.outcome, authored(status.clocks)) == ("succeeded", {"steps": 5})
    data = read(tracked, "capacity", second)
    (checkpoint,) = data.checkpoints
    assert checkpoint.path.read_text() == ("trained to 2\ntrained to 5\n")
    assert data.file is not None and data.file.continues is not None
    continues = data.file.continues
    assert (continues.parent.source_id, continues.clock, continues.value) == (
        first.rsplit("/", 1)[-1],
        "steps",
        2,
    )
    assert joined_pool.scheduler._store.run(second).seed == 3


def test_runs_queue_through_one_machine_and_cancel_stops_the_running_one(
    joined_pool: Served,
) -> None:
    (running,) = client.launch(
        Job(experiment="capacity", command="sleep 30", max_hours=0.1, max_usd=Decimal(1))
    )
    (queued,) = client.launch(
        Job(experiment="capacity", command="echo next", max_hours=0.1, max_usd=Decimal(1))
    )
    until(running, "running")
    waiting = client.status(queued)
    assert waiting.phase == "queued" and not joined_pool.scheduler.attempts(queued)
    client.cancel(running)
    done = client.wait(running, queued, every=0.05, timeout=30)
    assert [s.outcome for s in done] == ["cancelled", "succeeded"]
    assert job_text(client.logs(run=queued)) == "next\n"


def test_a_run_past_its_hours_is_ended_on_the_machine_with_nobody_watching(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    postgres = fresh_database()
    with (
        operating(postgres, monkeypatch) as url,
        psycopg.connect(postgres, autocommit=True) as db,
        ExitStack() as cleanup,
    ):
        scheduler = pool_scheduler(db, url)
        scheduler.add_pool(Pool(name="lab"))
        host = join_host(postgres, url, "lab", tmp_path / "machine")
        cleanup.callback(host.close)
        (one,) = client.launch(
            Job(experiment="capacity", command="sleep 30", max_hours=1.5 / 3600),
            "lab",
        )
        scheduler.tick()
        host.heartbeat()
        (attempt,) = scheduler.attempts(one)
        finished = (
            tmp_path
            / "machine"
            / "sessions"
            / attempt.session
            / "attempts"
            / attempt.id
            / "finished.json"
        )
        for _ in range(200):
            if finished.exists():
                break
            time.sleep(0.05)
        assert finished.exists()  # No more heartbeats or scheduler passes were needed.
        host.heartbeat()
        scheduler.tick()
        status = client.status(one)
        assert (status.outcome, status.rental_ended) == ("out_of_time", None)


def test_a_killed_session_retries_its_run(tmp_path: Path, joined_pool: Served) -> None:
    (one,) = client.launch(
        Job(experiment="capacity", command="sleep 5", max_hours=0.1, max_usd=Decimal(1))
    )
    until(one, "running")
    session = joined_pool.scheduler.attempts(one)[0].session
    os.kill(
        int((tmp_path / "machine" / "sessions" / session / "pid").read_text()),
        signal.SIGKILL,
    )
    status = until(one, "done")
    assert (status.outcome, status.cause, status.attempts) == ("succeeded", None, 2)
    assert status.rental_ended is None
    client.wait(one, every=0.05, timeout=30)
    assert (
        joined_pool.scheduler._store.session(
            joined_pool.scheduler.attempts(one)[-1].session
        ).ended_at
        is not None
    )


def test_added_work_has_a_session_but_no_rental_or_session_deadline(
    tmp_path: Path, joined_pool: Served
) -> None:
    (first,) = client.launch(
        Job(experiment="capacity", command="sleep 2; echo one", max_hours=0.01, max_usd=Decimal(1))
    )
    until(first, "running")
    attempt = joined_pool.scheduler.attempts(first)[0]
    session = joined_pool.scheduler._store.session(attempt.session)
    assert (
        attempt.machine == "local-host" and joined_pool.scheduler._store.rental_for(session) is None
    )
    packet = json.loads(
        (tmp_path / "machine" / "sessions" / session.id / "packet.json").read_text()
    )
    assert packet["deadline"] is None
    assert joined_pool.scheduler.rentals() == ()
    assert client.wait(first, every=0.05, timeout=10)[0].outcome == "succeeded"
    assert job_text(client.logs(run=first)) == "one\n"
    with pytest.raises(LauncherError, match="no on-demand named 'local'"):
        joined_pool.scheduler.rent("local", hours=1)


TRACKED = """
import os
from etude.records import Clock
from etude.train.tracking import track
run = track(clocks=[Clock(name='steps', kind='step', meaning='training steps')])
for step in range(3):
    run.log({"loss": 1.0 / (step + 1)}, steps=step)
weights = os.path.join(os.environ["ETUDE_OUTPUT_DIR"], "weights.pt")
open(weights, "w").write("weights")
run.checkpoint(weights, steps=2)
open(weights, "w").write("the next training update")
run.finish()
"""


def test_a_launched_job_tracks_as_its_run_without_naming_itself(
    tmp_path: Path, joined_pool: Served
) -> None:
    (tmp_path / "train.py").write_text(TRACKED)
    job = Job(
        experiment="capacity",
        command=f"{sys.executable} {tmp_path / 'train.py'}",
        name="hidden256",
        max_hours=0.1,
        max_usd=Decimal(1),
    )
    ids = client.launch(job.runs(0, 1), "local")
    assert [status.outcome for status in client.wait(*ids, every=0.05, timeout=30)] == [
        "succeeded"
    ] * 2

    found = []
    for record in [joined_pool.scheduler._store.run(run) for run in ids]:
        (launched,) = joined_pool.scheduler._store.attempts(run=record.id)
        # One place on the machine for every run; the script named no directory.
        tracked = tmp_path / "machine" / "track"
        name = record.id.rsplit("/", 1)[-1]
        assert ("capacity", name) in runs(tracked)
        data = read(tracked, "capacity", name)
        found.append(data)
        assert data.file is not None and data.rows == 3
        declared = data.file
        assert (declared.job, declared.job_name, declared.seed, declared.cohort) == (
            record.job,
            "hidden256",
            record.seed,
            None,
        )
        (attempt,) = data.writers
        assert attempt.attempt == launched.id
        # The script never wrote etude-result.json; tracking reported its progress.
        # With Etude's hours, which a job's `until` may name as it may name its own clocks.
        assert authored(launched.clocks) == {"steps": 2}
        (checkpoint,) = data.checkpoints
        # Named for where its first clock stood; the launcher holds no copy of it.
        stored = tracked / record.id / "checkpoints" / "steps-2.pt"
        assert stored.read_bytes() == b"weights"
        assert checkpoint.artifact.sha256 == hashlib.sha256(b"weights").hexdigest()
        assert [o.name for o in launched.outputs] == ["weights.pt"]
    # The report labels the job as its author named it, with its seed count.
    (drawn,) = training(found).jobs
    assert drawn.name == "hidden256" and drawn.label.startswith("hidden256 · ")


class _Weights:
    """Bytes already on this machine, so a test needs no storage."""

    def __init__(self, body: bytes) -> None:
        self.body = body
        sha256 = hashlib.sha256(body).hexdigest()
        self.artifact = Artifact(
            location="https://lab.example/weights", sha256=sha256, size_bytes=len(body)
        )
        self.input = Input(name="weights", key="weights", sha256=sha256, size_bytes=len(body))

    def read(self, start: int, end: int | None, etag: str | None) -> Fetched:
        return Fetched(body=self.body[start : None if end is None else end + 1], etag=None)

    def changed(self, etag: str) -> Fetched | None:
        return None

    def reused(self, size_bytes: int, start: int | None, end: int | None) -> None:
        pass


def test_an_attempt_links_its_held_inputs_read_only_without_copying(
    tmp_path: Path, joined_pool: Served
) -> None:
    weights = _Weights(b"weights " * 1000)
    held = Cache().hold(weights.artifact, weights, holder="session", staging=tmp_path / "x")
    (one,) = client.launch(
        Job(
            experiment="capacity",
            command=(
                f"{sys.executable} -c "
                '\'import os, pathlib; p = pathlib.Path(os.environ["ETUDE_INPUTS_DIR"]) / "weights"; '
                "st = p.stat(); print(len(p.read_bytes()), st.st_ino, oct(st.st_mode & 0o777))'"
            ),
            inputs=(weights.input,),
            max_hours=0.1,
            max_usd=Decimal(1),
        )
    )
    (status,) = client.wait(one, every=0.05, timeout=30)
    assert status.outcome == "succeeded"
    size, inode, mode = job_text(client.logs(run=one)).splitlines()[-1].split()
    assert size == "8000"
    assert int(inode) == held.stat().st_ino  # one copy on this machine
    assert mode == oct(0o444)
    attempt = joined_pool.scheduler.attempts(one)[0]
    assert not (
        tmp_path / "machine" / "sessions" / attempt.session / "attempts" / attempt.id / "inputs"
    ).exists()


def test_a_corrupted_held_input_is_refused_before_the_job_starts(
    tmp_path: Path, joined_pool: Served
) -> None:
    weights = _Weights(b"weights " * 1000)
    held = Cache().hold(weights.artifact, weights, holder="session", staging=tmp_path / "x")
    held.chmod(0o644)
    held.write_bytes(b"W" + weights.body[1:])
    (one,) = client.launch(
        Job(
            experiment="capacity",
            command="touch started",
            inputs=(weights.input,),
            max_hours=0.1,
            max_usd=Decimal(1),
            max_attempts=1,
        )
    )
    (status,) = client.wait(one, every=0.05, timeout=30)
    assert (status.outcome, status.cause) == ("lost", "input_undelivered")
    assert joined_pool.scheduler.attempts(one)[0].started_at is None
    assert not held.exists()  # the corrupt copy is discarded, not trusted again


def test_a_folder_checkpoint_reaches_a_job_as_verified_nested_inputs(
    tmp_path: Path, joined_pool: Served
) -> None:
    with open_run(
        experiment="tiny",
        run="r",
        directory=tmp_path / "tracked",
        clocks=[Clock(name="updates", kind="step", meaning="updates")],
        strict=True,
    ) as run:

        def export(folder: Path) -> None:
            (folder / "nested").mkdir()
            (folder / "nested/policy").write_text("policy weights")
            (folder / "value").write_text("value weights")

        run.checkpoint(export, updates=1)
        (checkpoint,) = run.checkpoints()
    inputs = checkpoint_inputs_for(checkpoint, "start")
    # Put the parent where a machine holds tracked folders; no provider or bucket needed.
    put_back(tmp_path / "machine/track/tiny/r", restore_set(run.files.root))
    (one,) = client.launch(
        Job(
            experiment="capacity",
            command='cat "$ETUDE_INPUTS_DIR/start/nested/policy" "$ETUDE_INPUTS_DIR/start/value"',
            inputs=inputs,
            max_hours=0.1,
        )
    )
    (status,) = client.wait(one, every=0.05, timeout=30)
    assert status.outcome == "succeeded"
    assert "policy weightsvalue weights" in job_text(client.logs(run=one))


def test_finished_attempt_deletes_working_trees_and_keeps_outputs_and_logs(
    tmp_path: Path,
    repository: tuple[Path, Path],
    monkeypatch: pytest.MonkeyPatch,
    joined_pool: Served,
) -> None:
    monkeypatch.setenv("ETUDE_HOME", str(tmp_path / "home"))
    repo, _ = repository
    (repo / "marker.txt").write_text("source\n")
    git(repo, "add", "marker.txt")
    git(repo, "commit", "-q", "-m", "add marker")
    data = tmp_path / "input.bin"
    data.write_bytes(b"payload")
    given = Input(
        name="data.bin",
        key="data.bin",
        sha256=hashlib.sha256(b"payload").hexdigest(),
        size_bytes=7,
        uri=data.as_uri(),
    )
    (one,) = client.launch(
        Job(
            experiment="clean",
            repo=str(repo),
            inputs=(given,),
            prepare=Preparation(
                command='cp "$ETUDE_PREPARED_INPUTS/data.bin" "$ETUDE_PREPARED_DIR/ready"',
                paths=("marker.txt",),
                inputs=("data.bin",),
            ),
            command='cat "$ETUDE_INPUTS_DIR/data.bin" > "$ETUDE_OUTPUT_DIR/out.bin"; echo done',
            max_hours=0.1,
        )
    )
    (status,) = client.wait(one, every=0.05, timeout=30)
    assert status.outcome == "succeeded"
    (attempt,) = joined_pool.scheduler.attempts(one)
    attempt_dir = tmp_path / "machine" / "sessions" / attempt.session / "attempts" / attempt.id
    for scratch in ("src", "prepared-source", "prepared-inputs", "inputs"):
        assert not (attempt_dir / scratch).exists()
    assert not (tmp_path / "machine" / "sessions" / attempt.session / "sources").exists()
    assert (attempt_dir / "finished.json").is_file()
    assert (attempt_dir / "log").is_file()
    assert (attempt_dir / "outputs" / "out.bin").read_bytes() == b"payload"
    assert "done" in job_text(client.logs(run=one))


def test_remove_tree_preserves_symlink_target_and_shared_cache_hardlink_modes(
    tmp_path: Path,
) -> None:
    secret = tmp_path / "secret"
    secret.write_text("private")
    secret.chmod(0o600)

    cache_file = tmp_path / "cache-weight.pt"
    cache_file.write_bytes(b"weights")
    cache_file.chmod(0o444)

    outputs = tmp_path / "outputs"
    outputs_ro = outputs / "ro"
    outputs_ro.mkdir(parents=True)
    (outputs_ro / "link").symlink_to(secret)
    outputs_ro.chmod(0o555)

    inputs = tmp_path / "inputs"
    inputs_ro = inputs / "ro"
    inputs_ro.mkdir(parents=True)
    os.link(cache_file, inputs_ro / "weight.pt")
    inputs_ro.chmod(0o555)

    remove_tree(outputs)
    remove_tree(inputs)

    assert not outputs.exists()
    assert not inputs.exists()
    assert secret.read_text() == "private"
    assert secret.stat().st_mode & 0o777 == 0o600
    assert cache_file.stat().st_mode & 0o777 == 0o444
