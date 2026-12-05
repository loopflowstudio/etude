"""Exercise the attached command with real declarations, storage and scheduling."""

import shlex
import subprocess
import sys
from collections.abc import Mapping
from contextlib import nullcontext
from dataclasses import dataclass
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace

import pytest

from etude.cli import main
from etude.jobs import evaluation_group, hold_group
from etude.launch import client, database, remote_controller
from etude.launch.database import Database, launcher_file, migrations
from etude.launch.logs import snapshot_stream
from etude.launch.provisioner.providers.ec2.api import EC2API, EC2Offer
from etude.launch.provisioner.providers.runpod.api import RunPodAPI
from etude.launch.records import GPU, LogStream, MachineTemplate, Offer, OnDemand
from etude.launch.scheduler.loop import Reach, Scheduler
from etude.launch.schemas import Observation
from etude.spec import Job
from etude.storage import DirectoryStorage
from etude.storage_timeout import StorageUnavailable
from tests.launch.counting import Counting
from tests.launch.fake import L4, Bench, Clock, FakeService, bench
from tests.train.tracking import open_run

PROTOTYPE = Path(__file__).resolve().parents[1] / "examples" / "prototype.py"


@pytest.fixture(autouse=True)
def _merged_migrations(monkeypatch: pytest.MonkeyPatch) -> None:
    # Commands here initialize fresh homes; a branch's own migration counts as merged.
    # Provenance refusal is covered in tests/launch/test_migrations.py.
    monkeypatch.setattr(database, "_merged", lambda: {m.name: m.sha256 for m in migrations()})


def _coin_recipe(*, declared: bool = True) -> str:
    model = PROTOTYPE.with_name("coin_model.py").read_text().partition("\n\n")[2]
    recipe = PROTOTYPE.read_text().replace("from coin_model import Config, Counts, Rules\n\n", "")
    recipe = recipe.replace("import etude\n", f"import etude\n\n{model}")
    recipe = recipe.replace(
        "return etude.EvalJob(\n", 'return etude.EvalJob(\n        name="prediction",\n'
    )
    if declared:
        recipe += """

def training_jobs() -> etude.TrainingJob[Config]:
    return etude.TrainingJob(name="coin", train=train, config=Config(), seeds=(0,))
"""
    return recipe


IMPORTS = """from decimal import Decimal

from etude.eval.match import environment
from etude.eval.records import Benchmark, Code, Seating
from etude.jobs import EvalJob, TrainingJob
from tests.eval.games import play
from tests.launch.tasks import Command, train_command
"""

TRAINING = (
    IMPORTS
    + """
def training_jobs(*, seeds: int = 1):
    return [TrainingJob(name="base", train=train_command, config=Command(command="true"),
                        repo=None, seeds=tuple(range(seeds)), max_hours=1, max_usd=Decimal(1))]
"""
)

EVAL_BODY = """    return [EvalJob(
        tournament=Benchmark(name="duel", environment=environment("duels"), seatings=(
            Seating(name="match", players=(Code(name="a", config={"strength": 1}),
                Code(name="b", config={"strength": 0})), configs=({},), games=1),
        )),
        play=play, repo=None, max_hours=1, max_usd=Decimal(1),
    )]
"""


EVAL_ONLY = IMPORTS + "\ndef eval_jobs(state):\n" + EVAL_BODY
FILE = (
    TRAINING
    + """
def eval_jobs(state):
    if not any(run.state == "finished" for run in state.runs):
        return []
"""
    + EVAL_BODY
)


def _rental(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> tuple[Bench, list[str]]:
    file = tmp_path / "attached.py"
    file.write_text(FILE)
    b = bench(tmp_path, max_machines=1)
    b.service.seconds = 2
    b.service.finish_seconds = 5
    clock = SimpleNamespace(monotonic=lambda: b.clock().timestamp(), sleep=b.clock.advance)
    monkeypatch.setattr("etude.reconciler.complete.time", clock)
    monkeypatch.setattr("etude.deadline.time", clock)
    monkeypatch.setattr(client, "_client", lambda: b.scheduler)
    monkeypatch.setattr(client, "default", lambda: b.scheduler)
    monkeypatch.setattr(client, "standing", b.scheduler.standing)
    monkeypatch.setattr(client, "retained_scheduler", lambda: nullcontext(b.scheduler))
    monkeypatch.setenv("ETUDE_HOME", str(tmp_path))
    monkeypatch.chdir(tmp_path)
    return b, [str(file), "--rent", "l4", "--source", str(tmp_path / "source")]


def test_run_trains_and_evaluates_without_a_launcher(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    file = tmp_path / PROTOTYPE.name
    file.write_bytes(PROTOTYPE.read_bytes())
    model = PROTOTYPE.with_name("coin_model.py")
    file.with_name(model.name).write_bytes(model.read_bytes())
    home = tmp_path / "fresh"
    records = tmp_path / "records"
    records.mkdir()
    home.symlink_to(records, target_is_directory=True)
    monkeypatch.setenv("ETUDE_HOME", str(home))
    monkeypatch.setenv("ETUDE_STORAGE", "s3://does-not-exist/offline")
    assert main(["run", str(file)]) == 0
    out = capsys.readouterr().out
    assert "prototype\n" in out
    assert "8 played" in out
    assert shlex.split(out.splitlines()[-1]) == ["report:", "etude", "report", str(file), "--open"]
    assert not (home / "track/reports/prototype.html").exists()
    assert not (home / "launcher.sqlite").exists()
    assert main(["run", str(file)]) == 0
    assert "eval prototype: nothing to play" in capsys.readouterr().out


def test_a_piped_state_line_precedes_an_eval_diagnostic(tmp_path: Path) -> None:
    file = tmp_path / "broken.py"
    file.write_text("def eval_jobs(state):\n    raise ValueError('fixture broken eval')\n")
    result = subprocess.run(
        [sys.executable, "-m", "etude", "run", str(file), "--source", str(tmp_path / "records")],
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        timeout=15,
    )
    assert result.returncode == 1
    state, diagnostic, *_ = result.stdout.splitlines()
    assert state.startswith("broken: state from")
    assert "fixture broken eval" in diagnostic


def test_run_plays_an_eval_only_file(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr("etude.eval.pool.available_cpus", lambda: 1)
    file = tmp_path / "only_matches.py"
    file.write_text(EVAL_ONLY)
    assert main(["run", str(file)]) == 0
    output = capsys.readouterr().out
    assert "1 played" in output
    assert shlex.split(output.splitlines()[-1]) == [
        "report:",
        "etude",
        "report",
        str(file),
        "--open",
    ]


@pytest.mark.parametrize("fail_seed", [False, True])
def test_local_run_completes_a_stage_declared_after_its_inputs_are_saved(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], fail_seed: bool
) -> None:
    file = tmp_path / "local_stages.py"
    file.write_text("""from pydantic import BaseModel

from etude.jobs import ExperimentState, TrainingJob
from etude.train.tracking import track


class Config(BaseModel):
    learns: bool = False
    fail_seed: bool = False


def train(config: Config) -> None:
    with track(config=config) as run:
        run.log({"loss": 0.25}, updates=1)
        if config.fail_seed and run.seed == 1:
            raise RuntimeError("player failed")
        if config.learns:
            (run.out / "learned.pack").write_bytes(run.input("start").read_bytes())
        else:
            packs = run.out / "first.pack"
            packs.write_bytes(b"games")
            run.checkpoint(packs, updates=1)


def training_jobs(state: ExperimentState, *, fail_seed: bool = False) -> list[TrainingJob[Config]]:
    player = TrainingJob(name="player", train=train, config=Config(fail_seed=fail_seed),
                         seeds=(0, 1, 2))
    for run in state.runs:
        if run.launch == "player" and run.seed == 2 and run.final is not None:
            return [player, TrainingJob(name="belief", train=train, config=Config(learns=True),
                                        start=run.final)]
    return [player]
""")
    records = tmp_path / "records"
    args = ["run", str(file), "--source", str(records)]
    if fail_seed:
        args.append("--fail-seed")
    assert main(["train", *args[1:], "--job", "player", "--seed", "0"]) == 0
    capsys.readouterr()
    assert main(args) == int(fail_seed)
    out = capsys.readouterr()
    assert out.out.count("local_stages/player@0  finished") == 1
    assert (records / "local_stages/belief@0/out/learned.pack").read_bytes() == b"games"
    if fail_seed:
        assert "local_stages/player@1 failed: RuntimeError: player failed" in out.err
        (retry,) = [line for line in out.out.splitlines() if line.startswith("etude run ")]
        assert shlex.split(retry) == ["etude", *args, "--resume", "--job", "player", "--seed", "1"]
    assert not (records / "reports/local_stages.html").exists()


def test_local_run_does_not_repeat_a_recipe_without_tracking(tmp_path: Path) -> None:
    file = tmp_path / "untracked_recipe.py"
    file.write_text("""from pathlib import Path

from pydantic import BaseModel

from etude.jobs import TrainingJob


class Config(BaseModel):
    pass


def train(config: Config) -> None:
    with Path(__file__).with_suffix(".done").open("x"):
        pass


def training_jobs() -> list[TrainingJob[Config]]:
    return [TrainingJob(name="once", train=train, config=Config())]
""")
    assert main(["run", str(file), "--source", str(tmp_path / "records")]) == 0
    assert file.with_suffix(".done").is_file()


def test_local_source_keeps_training_and_eval_with_the_other_seeds(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    home = tmp_path / "fresh"
    monkeypatch.setenv("ETUDE_HOME", str(home))
    monkeypatch.setenv("ETUDE_STORAGE", "some-named-bucket")
    monkeypatch.setenv("TEST_SECRET", "fixture-sensitive-value")
    file = tmp_path / "local_seeds.py"
    file.write_text(
        _coin_recipe()
        .replace("seeds=(0,)", "seeds=(0, 1)")
        .replace(
            "        counts = run.resume",
            "        if run.seed == 0:\n"
            '            raise RuntimeError("fixture-sensitive-value")\n'
            "        counts = run.resume",
        )
    )
    records = tmp_path / "all records"
    args = ["run", str(file), "--source", records.as_uri()]
    assert main(args) == 1
    output = capsys.readouterr()
    assert "local_seeds/coin@0 failed: RuntimeError: [redacted]" in output.err
    assert "fixture-sensitive-value" not in output.err
    assert "4 played" in output.out
    assert shlex.split(output.out.splitlines()[-1]) == [
        "report:",
        "etude",
        "report",
        str(file),
        "--source",
        records.as_uri(),
        "--open",
    ]
    assert (records / "local_seeds/coin@0/run.json").is_file()
    assert (records / "local_seeds/coin@1/run.json").is_file()
    assert not (records / "reports/local_seeds.html").exists()
    assert not (home / "track").exists()
    assert not launcher_file(home).exists()
    assert main(args) == 1
    assert "eval prediction: nothing to play" in capsys.readouterr().out


@pytest.mark.parametrize("command", ["run", "train"])
def test_local_training_rejects_a_bucket_source(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
    command: str,
) -> None:
    monkeypatch.delenv("R2_ACCOUNT_ID", raising=False)
    file = tmp_path / "local.py"
    file.write_text(FILE)
    assert main([command, str(file), "--source", "r2://bucket/prefix"]) == 2
    assert "local training needs a directory" in capsys.readouterr().err


@pytest.mark.parametrize("declared", [False, True], ids=["recipe", "declared-seeds"])
@pytest.mark.parametrize("interrupts", [1, 2], ids=["saved-stop", "hard-interrupt"])
def test_local_interrupt_resumes_at_its_saved_step(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], declared: bool, interrupts: int
) -> None:
    file = tmp_path / "local_stop.py"
    text = _coin_recipe(declared=declared)
    file.write_text(
        "import os\nimport signal\n"
        + text.replace("seeds=(0,)", "seeds=(0, 1)").replace(
            "            run.save()",
            f"""            run.save()
            print(f"step {{run.seed}}:{{update}}")
            if run.seed == 0 and update == 2 and os.environ["ETUDE_RESUME"] == "0":
                for _ in range({interrupts}):
                    signal.raise_signal(signal.SIGINT)""",
        )
    )
    records = tmp_path / "records with spaces"
    args = ["run", str(file), "--source", str(records)]
    assert main(args) == 75
    out = capsys.readouterr().out
    assert "step 0:2" in out
    assert "step 0:3" not in out
    assert "local_stop/coin@1" not in out
    assert "eval prediction:" not in out
    if interrupts == 2:
        assert "continue with " not in out
        (follow,) = [line for line in out.splitlines() if line.startswith("etude run ")]
        assert "--resume" in shlex.split(follow)
    else:
        (resume_line,) = [line for line in out.splitlines() if line.startswith("continue with ")]
        follow = resume_line.removeprefix("continue with ")
        assert shlex.split(follow) == ["etude", *args]
    follow_args = shlex.split(follow)
    assert main(follow_args[1:]) == 0
    out = capsys.readouterr().out
    assert "step 0:3" in out and "step 0:1\n" not in out
    if declared:
        assert "step 1:1" in out and "8 played" in out
    report = records.resolve() / "reports/local_stop.html"
    assert shlex.split(out.splitlines()[-1]) == [
        "report:",
        "etude",
        "report",
        str(file),
        "--source",
        str(records),
        "--open",
    ]
    assert not report.exists()


def test_local_failed_seed_hint_resumes_from_its_records_directory(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)
    file = tmp_path / "my recipes" / "local_retry.py"
    file.parent.mkdir()
    file.write_text(
        "import os\n"
        + _coin_recipe()
        .replace("def training_jobs()", "def training_jobs(*, config: int)")
        .replace("seeds=(0,)", "seeds=tuple(range(config))")
        .replace(
            "            run.save()",
            """            run.save()
            if run.seed == 0 and update == 2 and os.environ["ETUDE_RESUME"] == "0":
                raise RuntimeError("fixture training failed")""",
        )
    )
    records = tmp_path / "records with spaces"
    alias = tmp_path / "this recipe.py"
    alias.symlink_to(file)
    relative_file = alias.name
    args = ["run", relative_file, "--source", records.name, "--retry-failed", "--config", "2"]
    assert main(args) == 1
    first = capsys.readouterr()
    assert "fixture training failed" in first.err and "4 played" in first.out
    assert main(args) == 1
    out = capsys.readouterr().out
    assert "local_retry/coin@0  failed" in out
    assert "resume with:\netude run " in out
    (resume,) = [line for line in out.splitlines() if line.startswith("etude run ")]
    resume_args = shlex.split(resume)[1:]
    assert resume_args == [*args, "--resume", "--job", "coin", "--seed", "0"]
    assert main(resume_args) == 0
    assert "4 played" in capsys.readouterr().out


def test_plain_recipe_resume_hint_retries_a_failure_before_tracking(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    file = tmp_path / "before_tracking.py"
    file.write_text(
        "from pathlib import Path\n"
        + _coin_recipe(declared=False)
        .replace("default=20", "default=2")
        .replace(
            "    with etude.track(config=config) as run:",
            """    marker = Path(__file__).with_suffix(".failed")
    if not marker.exists():
        marker.touch()
        raise RuntimeError("failed before tracking")
    with etude.track(config=config) as run:""",
        )
    )
    records = tmp_path / "records with spaces"
    args = [str(file), "--source", str(records)]
    assert main(["run", *args]) == 1
    first = capsys.readouterr()
    assert "failed before tracking" in first.err
    (resume,) = [line for line in first.out.splitlines() if line.startswith("etude run ")]
    resume_args = shlex.split(resume)[1:]
    assert resume_args == ["run", *args, "--resume", "--job", "before_tracking", "--seed", "0"]
    record = records / "before_tracking/run.json"
    assert not record.exists()
    assert main([*resume_args, "--until", "updates=4"]) == 1
    assert "run_not_found" in capsys.readouterr().err
    assert main(["train", *resume_args[1:]]) == 1
    assert "run_not_found" in capsys.readouterr().err
    assert main(resume_args) == 0
    assert record.is_file()
    assert not (records / "reports/before_tracking.html").exists()


def test_run_resumes_one_seed_to_an_absolute_target_then_evaluates(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    file = tmp_path / "local_until.py"
    file.write_text(
        _coin_recipe()
        .replace("default=20", "default=2")
        .replace("seeds=(0,)", "seeds=(0, 1)")
        .replace(
            "            run.save()",
            '            run.save()\n            print(f"step {run.seed}:{update}")',
        )
    )
    records = tmp_path / "records"
    args = ["run", str(file), "--source", str(records)]
    assert main(args) == 0
    capsys.readouterr()
    out_dir = records / "local_until/coin@1/out"
    prior = (out_dir / "coin-2.json").read_bytes()
    assert main([*args, "--resume", "--job", "coin", "--until", "updates=4"]) == 1
    assert "select one run" in capsys.readouterr().err
    assert main([*args, "--resume", "--job", "coin", "--seed", "1", "--until", "updates=4"]) == 0
    out = capsys.readouterr().out
    assert "step 1:3\nstep 1:4" in out
    assert "step 1:2" not in out and "step 0:" not in out
    assert "eval prediction:" in out and "4 played" in out
    assert (out_dir / "coin-2.json").read_bytes() == prior
    assert (out_dir / "coin-4.json").is_file()


@pytest.mark.parametrize("declared", [False, True], ids=["plain-recipe", "declared-seed"])
def test_local_run_gives_a_resume_hint_without_entering_a_possibly_live_run(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], declared: bool
) -> None:
    file = tmp_path / "live_recipe.py"
    recipe = (
        "from etude.jobs import TrainingJob\n"
        "from pydantic import BaseModel\n"
        "class Config(BaseModel):\n"
        "    pass\n"
        "def train(config: Config) -> None:\n"
        "    raise RuntimeError('called a possibly live run')\n"
    )
    if declared:
        recipe += (
            "\ndef training_jobs() -> list[TrainingJob[Config]]:\n"
            "    return [TrainingJob(name='base', train=train, config=Config(), seeds=(0,))]\n"
        )
    file.write_text(recipe)
    job = "base" if declared else "live_recipe"
    run = "base@0" if declared else "live_recipe"
    address = "live_recipe/base@0" if declared else "live_recipe"
    records = tmp_path / "records with spaces"
    with open_run(experiment="live_recipe", run=run, directory=records, job=job, seed=0):
        assert main(["run", str(file), "--source", str(records)]) == 75
        out = capsys.readouterr()
        assert f"{address}  running" in out.out
        assert "resume only after the previous training process exits" in out.out
        assert "continue with" not in out.out
        (resume,) = [
            shlex.split(line) for line in out.out.splitlines() if line.startswith("etude run ")
        ]
        assert resume[:5] == ["etude", "run", str(file), "--source", str(records)]
        assert "--resume" in resume
        assert resume[-4:] == ["--job", job, "--seed", "0"]
        assert "called a possibly live run" not in out.err


def test_local_run_cannot_detach(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    file = tmp_path / "local.py"
    file.write_text(FILE)
    assert main(["run", str(file), "--detach"]) == 2
    assert "--detach needs --gpu, --rent or --pool" in capsys.readouterr().err


def test_configured_detach_submits_once_and_wait_finishes_the_rental(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    b, args = _rental(tmp_path, monkeypatch)
    file = Path(args[0]).rename(tmp_path / "file with spaces.py")
    args[0] = str(file)
    command = ["run", *args, "--experiment", "attached", "--seeds", "2"]
    assert main([*command, "--detach"]) == 75
    output = capsys.readouterr().out
    assert "attached: detached" in output
    resume = next(line for line in output.splitlines() if line.startswith("continue with "))
    assert shlex.split(resume.removeprefix("continue with ")) == [
        "etude",
        *command,
    ]
    assert "etude wait --experiment attached" in output
    assert "until their deadlines" in output
    assert "report: " not in output
    rows = b.scheduler.standing("attached")
    assert [row.status.phase for row in rows] == ["setting_up", "queued"]
    assert b.service.creates == 1
    calls = b.service.calls.copy()
    assert main([*command, "--detach"]) == 75
    assert b.service.calls == calls
    assert len(b.scheduler.standing("attached")) == 2
    assert main(["wait", "--experiment", "attached"]) == 0
    assert all(row.status.rental_ended for row in b.scheduler.standing("attached"))
    assert len(b.scheduler.standing("attached")) == 2


@pytest.mark.parametrize("timeout", [1, 60], ids=["deadline-expires", "slot-frees"])
def test_detach_waits_for_rental_deletion_before_its_first_pass(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    timeout: int,
) -> None:
    b, args = _rental(tmp_path, monkeypatch)
    Path(args[0]).write_text(TRAINING)
    assert main(["launch", *args]) == 0
    b.run(0)
    b.run(b.service.seconds)
    (before,) = b.scheduler.standing("attached")
    assert before.status.done and before.status.rental_ended is False
    capsys.readouterr()

    command = ["run", *args, "--seeds", "2"]
    assert main([*command, "--detach", "--timeout", str(timeout)]) == 75
    rows = b.scheduler.standing("attached")
    output = capsys.readouterr().out
    assert shlex.split(
        next(line for line in output.splitlines() if line.startswith("continue with "))
    )[2:] == ["etude", *command]
    if timeout == 1:
        assert "no new runs submitted" in output
        assert "detached" not in output
        assert len(rows) == b.service.creates == 1
    else:
        assert "attached: detached" in output
        assert rows[0].status.rental_ended is True
        assert rows[1].record.id == "attached/base@1" and not rows[1].status.done
        assert b.service.creates == 2 and b.service.most_live == 1


@pytest.mark.parametrize(
    "selection", [(), ("--job", "base", "--seed", "1", "--resume", "--until", "updates=4")]
)
def test_automatic_detach_leaves_pool_active_work_without_submitting(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    selection: tuple[str, ...],
) -> None:
    b, args = _rental(tmp_path, monkeypatch)
    file, _, _, _, directory = args
    Path(file).write_text(TRAINING)
    b.scheduler.add_machine("shared", "owned")
    assert main(["launch", file, "--pool", "shared", "--source", directory]) == 0
    (before,) = b.scheduler.standing("attached")
    assert not before.status.done and before.record.launch.pool == "shared"
    (stored,) = b.scheduler.storages()
    records = {(stored.uri, stored.region): DirectoryStorage(directory)}
    monkeypatch.setattr(
        "etude.storage.storage_from_uri", lambda uri, *, region=None: records[uri, region]
    )
    capsys.readouterr()

    command = ["run", file, "--gpu", "L4", "--source", stored.name, *selection, "--seeds", "2"]
    counting = Counting(b.store, b.service)
    with counting.record():
        assert main([*command, "--detach", "--timeout", "1"]) == 75
    counts = counting.snapshot()
    assert (counts.provider, counts.bucket, counts.ssh) == (0, 0, 0)
    assert b.scheduler.standing("attached") == (before,)
    assert b.service.creates == 0
    output = capsys.readouterr().out
    assert "attached: detached" in output and "no new runs submitted" in output
    (reattach,) = [line for line in output.splitlines() if line.startswith("continue with ")]
    assert shlex.split(reattach)[2:] == ["etude", *command]


def test_configured_rental_uses_its_own_storage_and_leaves_a_stored_limit(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    b, args = _rental(tmp_path, monkeypatch)
    (stored,) = b.scheduler.storages()
    records = {(stored.uri, stored.region): DirectoryStorage(tmp_path / "delivery")}
    monkeypatch.setattr(
        "etude.storage.storage_from_uri",
        lambda uri, *, region=None: records[uri, region],
    )
    monkeypatch.setenv("ETUDE_STORAGE", "r2://unrelated/bucket")
    ceiling = b.scheduler.set_limit("attached", Decimal(1))
    command = ["run", *args[:-2]]
    assert main([*command, "--quote"]) == 0
    assert "would launch" in capsys.readouterr().out
    assert b.scheduler.limit("attached") == ceiling
    b.service.refuse = 1
    assert main(command) == 1
    assert "no capacity" in capsys.readouterr().err
    assert b.scheduler.standing("attached") == ()
    assert b.scheduler.limit("attached") == ceiling

    assert main([*command, "--detach"]) == 75
    (reattach,) = [
        line.removeprefix("continue with ")
        for line in capsys.readouterr().out.splitlines()
        if line.startswith("continue with ")
    ]
    assert shlex.split(reattach) == ["etude", *command]
    assert (limit := b.scheduler.limit("attached")) is not None
    assert limit.max_usd == limit.committed_usd == 1
    assert limit.set_at == ceiling.set_at
    assert b.service.creates == 2
    assert main(["wait", "--experiment", "attached"]) == 0


@pytest.mark.parametrize("mode", ["run", "refused-seed", "launch-wait"])
def test_run_streams_and_waits_for_a_second_rental_after_delayed_cleanup(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    mode: str,
) -> None:
    b, args = _rental(tmp_path, monkeypatch)
    if mode == "refused-seed":
        file = Path(args[0])
        file.write_text(
            FILE.replace(
                "max_usd=Decimal(1))]",
                """max_usd=Decimal(1)),
                    TrainingJob(name="extra", train=train_command, config=Command(command="true"),
                                repo=None, max_hours=1, max_usd=Decimal(3))]""",
                1,
            )
        )
        _set_limit("attached")
    root = tmp_path / "source"
    storage = DirectoryStorage(root)
    observe = b.service.observe
    delivered: set[str] = set()
    monkeypatch.setattr("etude.eval.pool.available_cpus", lambda: 1)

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
                    uid=record.uid,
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
        if mode == "launch-wait":
            for _ in range(2):
                assert main(["launch", *args]) == 0
                assert main(["wait"]) == 0
        else:
            assert main(["run", *args]) == int(mode == "refused-seed")
    counts = counting.snapshot()
    captured = capsys.readouterr()
    output = captured.out
    assert b.service.creates == 2, captured.err
    assert b.service.most_live == 1
    assert len(delivered) == 2
    assert all(item.status.rental_ended for item in b.scheduler.standing("attached"))
    billing_requests = 1 if mode == "launch-wait" else 0
    assert len(b.service.billing_requests) == billing_requests
    assert (counts.provider, counts.bucket, counts.ssh) == (20 + billing_requests, 32, 0)
    if mode == "launch-wait":
        return
    assert output.count("attached/base@0 | log of ") == 1
    assert "eval duel: 1 new, 0 running, 0 failed, running attached/evals-" in output
    assert shlex.split(output.splitlines()[-1]) == [
        "report:",
        "etude",
        "report",
        Path(args[0]).name,
        "--source",
        str(root),
        "--open",
    ]
    assert "rented machines deleted" in output
    assert not (root / "reports/attached.html").exists()
    if mode == "refused-seed":
        assert "attached/extra@0  new, not queued: limit" in output
        assert all(item.record.id != "attached/extra@0" for item in b.scheduler.standing())
        return
    with counting.record():
        assert main(["run", *args]) == 0
    reread = counting.snapshot()
    assert (reread.provider, reread.bucket, reread.ssh) == (0, 0, 0)
    assert b.service.creates == 2


def test_cli_shows_subcent_spend_when_a_late_finish_revises_the_estimate(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    b, args = _rental(tmp_path, monkeypatch)
    Path(args[0]).write_text(TRAINING)
    b.service.seconds = 18
    b.service.finish_seconds = 24
    b.scheduler.set_limit("attached", Decimal(1))
    monkeypatch.setattr("etude.launch.cli.default", lambda: b.scheduler)
    assert main(["launch", *args]) == 0
    b.run(1)
    b.clock.advance(34)  # The job has finished, but the launcher has not seen it yet.
    run = "attached/base@0"
    capsys.readouterr()
    assert main(["status", run]) == 0
    assert f"{run}  base@0  running, ~$0.00574," in capsys.readouterr().out
    assert main(["machines"]) == 0
    assert "~$0.00574" in capsys.readouterr().out
    assert main(["limits"]) == 0
    assert "attached  $1.00 of $1.00 committed" in capsys.readouterr().out

    assert main(["run", *args]) == 0
    output = capsys.readouterr().out
    assert f"{run}  running, ~$0.00574, machine" in output
    assert f"{run}  done: succeeded, ~$0.00295, machine" in output
    assert "attached: ~$0.00295 of $1.00 committed, rented machines deleted" in output
    assert main(["status", run]) == 0
    assert "done: succeeded, ~$0.00295, machine" in capsys.readouterr().out
    assert main(["machines", "--all"]) == 0
    assert "~$0.00967" in capsys.readouterr().out  # The rental ended at 59 seconds.
    assert main(["limits"]) == 0
    assert "attached  ~$0.00295 of $1.00 committed" in capsys.readouterr().out


@pytest.mark.parametrize("during_training", [False, True], ids=["admission", "queued"])
def test_run_reports_an_underfunded_eval_after_training_cleanup(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    during_training: bool,
) -> None:
    b, args = _rental(tmp_path, monkeypatch)
    file = Path(args[0])
    text = FILE.replace(
        "play=play, repo=None, max_hours=1, max_usd=Decimal(1)",
        'play=play, repo=None, max_hours=1, max_usd=Decimal("0.00001")',
    )
    if during_training:
        text = text.replace('run.state == "finished"', 'run.state in {"running", "finished"}')
        b.service.seconds = 15
        monkeypatch.setattr("etude.reconciler.complete._PASS_SECONDS", 2)
    file.write_text(text)
    assert main(["run", *args, "--timeout", "90"]) == 1
    output = capsys.readouterr()
    assert "max_usd 0.00001 does not cover the requested rental at $0.59/hour" in output.err
    rows = b.scheduler.standing("attached")
    assert rows[0].status.rental_ended
    assert b.service.creates == 1
    if during_training:
        assert "queued attached/evals-" in output.out
        assert len(rows) == 2 and rows[1].status.phase == "queued"
        assert f"etude cancel {rows[1].record.id}" in output.err
    else:
        assert len(rows) == 1


def test_run_waits_for_a_rental_occupied_by_another_experiment(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    b, args = _rental(tmp_path, monkeypatch)
    Path(args[0]).write_text(TRAINING)
    b.service.seconds = 15
    (other,) = b.scheduler.launch(
        Job(command="true", experiment="other", max_hours=1, max_usd=Decimal(1)), rent="l4"
    )
    assert main(["queue", *args]) == 0
    capsys.readouterr()
    assert main(["run", *args, "--timeout", "90"]) == 0
    assert b.scheduler.read(other).outcome == "succeeded"
    (row,) = b.scheduler.standing("attached")
    assert row.status.outcome == "succeeded" and row.status.rental_ended
    out = capsys.readouterr()
    assert out.out.count("queued (waiting for l4: at its machine limit)") == 1
    assert "cancel with" not in out.err


def test_run_waits_for_a_busy_pool_when_the_rental_fallback_is_disabled(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    b, args = _rental(tmp_path, monkeypatch)
    Path(args[0]).write_text(TRAINING)
    b.scheduler.add_machine("shared", "owned")
    b.scheduler.set_ondemand_max("l4", 0)
    b.scheduler.launch(Job(command="true", experiment="other", max_hours=1), pool="shared")
    args.extend(("--pool", "shared"))
    assert main(["queue", *args]) == 0
    capsys.readouterr()
    assert main(["run", *args, "--timeout", "1300"]) == 0
    (row,) = b.scheduler.standing("attached")
    assert row.status.outcome == "succeeded" and row.status.machine == "shared"
    assert b.service.creates == 0
    out = capsys.readouterr()
    assert out.out.count("waiting for shared: no free machine; l4: at its machine limit") == 1
    assert "cancel with" not in out.err


def test_run_waits_through_a_spot_capacity_backoff(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    b, args = _rental(tmp_path, monkeypatch)
    Path(args[0]).write_text(TRAINING)
    b.scheduler.add_ondemand(OnDemand(name="spot", template=L4.model_copy(update={"spot": True})))
    args[2] = "spot"
    assert main(["queue", *args]) == 0
    b.service.refuse = 1
    b.scheduler.tick()
    assert main(["run", *args, "--timeout", "120"]) == 0
    (row,) = b.scheduler.standing("attached")
    assert row.status.outcome == "succeeded" and row.status.rental_ended
    assert len(b.scheduler.attempts(row.record.id)) == 2
    out = capsys.readouterr()
    assert out.out.count("queued (provider refused: no capacity)") == 1
    assert "cancel with" not in out.err


def test_run_exits_when_its_queued_rental_is_disabled(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    b, args = _rental(tmp_path, monkeypatch)
    assert main(["queue", *args]) == 0
    b.scheduler.set_ondemand_max("l4", 0)
    assert main(["run", *args, "--timeout", "90"]) == 1
    assert b.service.creates == 0
    out = capsys.readouterr()
    assert "at its machine limit" in out.err
    assert "cancel with etude cancel attached/base@0" in out.err


@pytest.mark.parametrize(("elapsed", "status"), [(0, 1), (2, 75)], ids=["outage", "expiry"])
def test_run_distinguishes_a_storage_failure_from_caller_expiry(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    elapsed: int,
    status: int,
) -> None:
    b, args = _rental(tmp_path, monkeypatch)

    def unavailable(storage: DirectoryStorage, prefix: str) -> dict[str, str]:
        b.clock.advance(elapsed)
        raise StorageUnavailable("bucket did not answer")

    monkeypatch.setattr(DirectoryStorage, "versions", unavailable)
    assert main(["run", *args, "--timeout", "1"]) == status
    out = capsys.readouterr()
    if status == 75:
        assert "operation time limit reached; work was left in place" in out.out
        assert f"continue with etude run {args[0]} --rent l4 --source {args[-1]}" in out.out
    else:
        assert "bucket did not answer" in out.err
    assert not b.scheduler.runs()


def test_run_timeout_keeps_work_and_reattachment_does_not_cancel_it(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    b, args = _rental(tmp_path, monkeypatch)
    alias = tmp_path / "alias.py"
    alias.symlink_to(args[0])
    args[0] = str(alias)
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

    monkeypatch.setattr("etude.reconciler.complete.time.sleep", interrupt)
    assert main(["run", *args, "--seeds", "2"]) == 75
    assert "etude cancel --experiment attached" in capsys.readouterr().out
    assert all(item.record.launch.cancel_requested_at is None for item in b.scheduler.standing())
    assert b.service.creates == 1


def test_run_interrupt_cancels_only_its_own_admissions(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    b, args = _rental(tmp_path, monkeypatch)
    Path(args[0]).write_text(TRAINING)
    b.service.seconds = 300
    assert main(["launch", *args]) == 0

    def interrupt(seconds: float) -> None:
        raise KeyboardInterrupt

    with monkeypatch.context() as patch:
        patch.setattr("etude.reconciler.complete.time.sleep", interrupt)
        assert main(["run", *args, "--seeds", "2"]) == 75
    rows = {item.record.id: item for item in b.scheduler.standing()}
    assert rows["attached/base@0"].record.launch.cancel_requested_at is None
    assert rows["attached/base@1"].status.outcome == "cancelled"
    output = capsys.readouterr().out
    assert "cancelling attached/base@1 and waiting for cleanup" in output
    assert "resume with:\netude run " in output
    b.service.seconds = 1
    (resume,) = [line for line in output.splitlines() if line.startswith("etude run ")]
    assert "--resume" in shlex.split(resume)
    assert main([*shlex.split(resume)[1:], "--timeout", "600"]) == 0
    assert b.scheduler.read("attached/base@1").outcome == "succeeded"


@pytest.mark.parametrize("setup_failure", [False, True], ids=["job", "setup"])
def test_run_resume_streams_only_new_attempts_after_a_failure(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    setup_failure: bool,
) -> None:
    b, args = _rental(tmp_path, monkeypatch)
    Path(args[0]).write_text(TRAINING)
    args[0] = Path(args[0]).name
    args[-1] = str(tmp_path / "records with spaces")
    observe, logs = b.service.observe, b.service.logs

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

    with monkeypatch.context() as patch:
        patch.setattr(b.service, "outcome", lambda work: "failed")
        if setup_failure:
            patch.setattr(b.service, "observe", before_job_started)
            patch.setattr(b.service, "logs", logs_without_job)
        assert main(["run", *args, "--experiment", "study", "--seeds", "1", "--timeout", "90"]) == 1
    (run,) = b.scheduler.standing("study")
    assert run.status.rental_ended
    address = run.record.id
    (failed,) = b.scheduler.attempts(address)
    output = capsys.readouterr().out
    old_lines = (
        ["bootstrap | startup", "worker | startup"] if setup_failure else [f"log of {failed.id}"]
    )
    assert all(f"{address} | {line}" in output for line in old_lines)
    (resume,) = [line for line in output.splitlines() if line.startswith("etude run ")]
    assert shlex.split(resume) == [
        "etude",
        "run",
        *args,
        "--experiment",
        "study",
        "--seeds",
        "1",
        "--resume",
        "--job",
        "base",
        "--seed",
        "0",
    ]
    assert main([*shlex.split(resume)[1:], "--timeout", "90"]) == 0
    output = capsys.readouterr().out
    _, retried = b.scheduler.attempts(address)
    assert retried.outcome == "succeeded"
    assert f"{address} | log of {retried.id}" in output
    assert all(f"{address} | {line}" not in output for line in old_lines)
    history = {
        s.producer: s.text
        for s in b.scheduler.logs(run=address).streams
        if s.session == failed.session
    }
    if setup_failure:
        assert history["bootstrap"] == history["worker"] == "startup\n"
    else:
        assert f"log of {failed.id}" in history["job"]


def test_failed_bucket_run_keeps_the_invoked_rental_in_its_recovery_hint(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    b, args = _rental(tmp_path, monkeypatch)
    (stored,) = b.scheduler.storages()
    records = DirectoryStorage(tmp_path / "delivery")
    sources = {(stored.uri, None): records}
    monkeypatch.setattr(
        "etude.storage.storage_from_uri", lambda uri, *, region=None: sources[uri, region]
    )
    args[-1] = stored.uri
    with (
        pytest.raises(RuntimeError, match="failed on the original launcher"),
        open_run(experiment="attached", run="base@0", job="base", seed=0, directory=records.root),
    ):
        raise RuntimeError("failed on the original launcher")
    assert main(["run", *args]) == 1
    assert b.scheduler.standing("attached") == ()
    assert b.service.creates == 0
    output = capsys.readouterr().out
    assert "Resume attached/base@0 on the launcher that holds its run record" in output
    (resume,) = [line for line in output.splitlines() if line.startswith("etude run ")]
    assert shlex.split(resume) == [
        "etude",
        "run",
        *args,
        "--resume",
        "--job",
        "base",
        "--seed",
        "0",
    ]


@dataclass(frozen=True)
class _Automatic:
    home: Path
    args: list[str]
    offers: list[tuple[str, bool]]
    service: FakeService


@pytest.fixture
def automatic(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> _Automatic:
    frontier = {migration.name: migration.sha256 for migration in migrations()}
    monkeypatch.setattr(database, "_merged", lambda: frontier)
    home = tmp_path / "fresh"
    bucket = tmp_path / "delivery"
    file = tmp_path / "automatic.py"
    file.write_text(TRAINING)
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("ETUDE_HOME", str(home))
    monkeypatch.setenv("ETUDE_STORAGE", "s3://bucket/prefix")
    monkeypatch.delenv("AWS_REGION", raising=False)
    monkeypatch.setenv("AWS_DEFAULT_REGION", "us-west-2")
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "fixture")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "fixture")
    monkeypatch.setenv("RUNPOD_API_KEY", "fixture")
    monkeypatch.delenv("VAST_API_KEY", raising=False)
    monkeypatch.setattr(
        "etude.storage.storage_from_uri",
        lambda uri, *, region=None: DirectoryStorage(bucket),
    )
    offers: list[tuple[str, bool]] = []

    def runpod(
        api: RunPodAPI,
        *,
        gpu: str | None,
        vcpus: int,
        memory_gb: int,
        data_center: str | None = None,
        gpu_count: int = 1,
    ) -> Offer:
        assert gpu is not None
        offers.append((gpu, False))
        return Offer(hardware=GPU(id=gpu), usd_per_hour=Decimal("0.59"), available=True)

    def ec2(api: EC2API, template: MachineTemplate, zone: str | None) -> EC2Offer:
        assert template.gpu is not None
        offers.append((template.gpu, template.spot))
        return EC2Offer(
            hardware=GPU(id=template.gpu),
            usd_per_hour=Decimal("0.39"),
            available=True,
        )

    monkeypatch.setattr(RunPodAPI, "quote", runpod)
    monkeypatch.setattr(EC2API, "offer", ec2)
    clock = Clock()
    service = FakeService(clock, "0.39", seconds=2)
    timer = SimpleNamespace(monotonic=lambda: clock().timestamp(), sleep=clock.advance)
    monkeypatch.setattr("etude.reconciler.complete.time", timer)
    monkeypatch.setattr("etude.deadline.time", timer)
    monkeypatch.setattr(client, "Executor", lambda machines, control, journal: service)

    def scheduler(store: Database, services: Mapping[str, Reach]) -> Scheduler:
        return Scheduler(store, services, clock=clock, sleep=clock.advance)

    monkeypatch.setattr(client, "Scheduler", scheduler)
    observe = service.observe
    delivered: set[str] = set()

    def with_delivery(session: str) -> Observation:
        observation = observe(session)
        for progress in observation.progress:
            if progress.outcome != "succeeded" or progress.attempt in delivered:
                continue
            work = next(
                w for w, _ in service.sessions[session].work() if w.attempt == progress.attempt
            )
            record = client.default().record(work.run)
            with open_run(
                experiment="automatic",
                run=record.name,
                uid=record.uid,
                job="base",
                seed=record.seed,
                directory=bucket,
                clocks=["updates"],
            ) as run:
                run.log({"value": 1}, updates=1)
            delivered.add(progress.attempt)
        return observation

    monkeypatch.setattr(service, "observe", with_delivery)
    return _Automatic(home, ["run", str(file), "--gpu", "l-4"], offers, service)


def _set_limit(experiment: str, amount: str = "2") -> None:
    assert main(["limit", "set", experiment, "--max-usd", amount]) == 0


def _save_bucket() -> None:
    assert (
        main(
            [
                "storage",
                "add",
                "saved",
                "--provider",
                "s3",
                "--bucket",
                "bucket",
                "--prefix",
                "prefix",
                "--region",
                "us-west-2",
            ]
        )
        == 0
    )


@pytest.mark.parametrize(
    "command",
    [
        ("run", "--gpu", "L4"),
        ("run", "--pool", "local"),
        ("launch",),
        ("queue",),
        ("report",),
        ("eval",),
    ],
)
def test_source_rejects_a_name_shared_by_local_path_and_stored_bucket(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    command: tuple[str, ...],
) -> None:
    monkeypatch.chdir(tmp_path)
    file = tmp_path / "source_collision.py"
    file.write_text(FILE)
    (tmp_path / "saved").mkdir()
    _save_bucket()
    capsys.readouterr()

    assert main([*command, str(file), "--source", "saved"]) == 1
    error = capsys.readouterr().err
    assert "stored storage s3://bucket/prefix" in error
    assert f"local path {tmp_path / 'saved'}" in error


def test_eval_and_run_open_a_named_bucket_using_its_region(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.chdir(tmp_path)
    file = tmp_path / "named_source.py"
    file.write_text(EVAL_ONLY)
    _save_bucket()
    records = {("s3://bucket/prefix", "us-west-2"): DirectoryStorage(tmp_path / "delivery")}
    monkeypatch.setenv("AWS_REGION", "us-east-1")
    monkeypatch.setattr(
        "etude.storage.storage_from_uri",
        lambda uri, *, region=None: records[uri, region],
    )
    capsys.readouterr()

    assert main(["eval", str(file), "--source", "saved"]) == 0
    assert "1 played" in capsys.readouterr().out
    assert main(["run", str(file), "--source", "saved", "--experiment", "eval_only"]) == 0
    assert "1 played" in capsys.readouterr().out
    assert not (tmp_path / "delivery/reports/eval_only.html").exists()
    assert main(["smoke", str(file), "--step", "eval", "--source", "saved"]) == 0
    assert "smoke eval duel: passed" in capsys.readouterr().err

    with open_run(
        experiment="named_source", run="training", directory=tmp_path / "delivery"
    ) as run:
        weights = tmp_path / "model.pt"
        weights.write_bytes(b"weights")
        run.checkpoint(weights)
    assert main(["checkpoints", "--source", "saved"]) == 0
    assert "named_source/training\t" in capsys.readouterr().out


@pytest.mark.parametrize("command", ["check", "train", "run"])
def test_directory_source_takes_precedence_for_directory_only_commands(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, command: str
) -> None:
    monkeypatch.chdir(tmp_path)
    file = tmp_path / "local_source.py"
    file.write_text(TRAINING)
    (tmp_path / "saved").mkdir()
    _save_bucket()
    assert main([command, str(file), "--source", "saved"]) == 0


@pytest.mark.parametrize(
    ("command", "source"),
    [(command, source) for command in ("check", "train", "run") for source in ("runs", ".")]
    + [("train", None), ("report", "."), ("report", "..")],
)
def test_local_source_paths_stay_offline_with_a_selected_server(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, command: str, source: str | None
) -> None:
    home = tmp_path / "home"
    home.mkdir()
    (home / "server").write_text("unreachable.invalid")
    monkeypatch.setenv("ETUDE_HOME", str(home))
    monkeypatch.delenv("ETUDE_CONTROLLER_LOCAL", raising=False)
    work = tmp_path / "work"
    work.mkdir()
    monkeypatch.chdir(work)
    (work / "runs").mkdir()
    file = work / "offline_source.py"
    file.write_text("""from pydantic import BaseModel

from etude.jobs import TrainingJob
from etude.train.tracking import track


class Config(BaseModel):
    pass


def train(config: Config) -> None:
    with track(config=config) as run:
        run.log({"loss": 0.25}, updates=1)


def training_jobs() -> list[TrainingJob[Config]]:
    return [TrainingJob(name="base", train=train, config=Config(), max_hours=1)]
""")
    records = home / "track" if source is None else work / source
    if command == "check":
        (work / ".git").mkdir()
    elif command == "report":
        with open_run(experiment="offline_source", run="offline_source", directory=records):
            pass
    exchanges = 0

    def unreachable(
        address: str, argv: list[str], **options: object
    ) -> subprocess.CompletedProcess[bytes]:
        nonlocal exchanges
        exchanges += 1
        return subprocess.CompletedProcess(argv, 255, stderr=b"server unreachable")

    monkeypatch.setattr(remote_controller, "_ssh", unreachable)
    source_args = [] if source is None else ["--source", source]
    status = main([command, str(file), *source_args])
    assert exchanges == 0
    assert status == 0
    if command in ("train", "run"):
        assert (records / "offline_source/base@0/run.json").is_file()
    if command == "run":
        assert not (records / "reports/offline_source.html").exists()
    assert not launcher_file(home).exists()


def test_launched_commands_refuse_an_unknown_source_before_provider_or_storage_calls(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    b, args = _rental(tmp_path, monkeypatch)
    counting = Counting(b.store, b.service)
    args[-1] = "tset"
    for command in (("run", "--detach"), ("launch",), ("queue",)):
        with counting.record():
            assert main([*command, *args]) == 1
        counts = counting.snapshot()
        assert (counts.provider, counts.bucket, counts.ssh) == (0, 0, 0)
        error = capsys.readouterr().err
        assert "--source 'tset' names no storage or existing runs directory" in error
        assert "fix: use a name from etude storages" in error
    assert b.scheduler.standing() == ()
    Path("tset").mkdir()
    assert main(["queue", *args]) == 0
    assert b.scheduler.read("attached/base@0").phase == "queued"


def test_gpu_run_refuses_an_unknown_source_before_probing(
    automatic: _Automatic, capsys: pytest.CaptureFixture[str]
) -> None:
    assert main([*automatic.args, "--source", "missing"]) == 1
    assert "--source 'missing' names no storage" in capsys.readouterr().err
    assert automatic.offers == [] and automatic.service.creates == 0
    assert not launcher_file(automatic.home).exists()


def test_gpu_run_explains_how_to_set_the_bucket_region(
    automatic: _Automatic,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.delenv("AWS_DEFAULT_REGION")

    assert main(automatic.args) == 1
    assert "set AWS_REGION to the bucket's region" in capsys.readouterr().err
    assert not automatic.offers
    assert not launcher_file(automatic.home).exists()


def test_gpu_quote_reads_offers_and_prices_the_wave_without_initializing(
    automatic: _Automatic,
    capsys: pytest.CaptureFixture[str],
) -> None:
    assert main([*automatic.args, "--quote", "--seeds", "2"]) == 0
    assert automatic.offers == [("NVIDIA L4", False), ("L4", False)]
    output = capsys.readouterr().out
    assert "runpod  NVIDIA L4  $0.59/hour  rentable now" in output
    assert "ec2     L4         $0.39/hour  rentable now" in output
    assert "automatic/base@0  new, would launch" in output
    assert "automatic/base@1  new, would queue" in output
    assert "planned first-wave rental cost: $0.88; nothing rented" in output
    assert not launcher_file(automatic.home).exists()
    assert automatic.service.creates == 0


@pytest.mark.parametrize(
    ("declaration", "address_prefix"),
    [(TRAINING, "automatic/base@0  "), (EVAL_ONLY, "automatic/evals-")],
    ids=["training", "evaluation"],
)
def test_gpu_quote_funds_dollar_only_jobs_including_startup(
    automatic: _Automatic,
    capsys: pytest.CaptureFixture[str],
    declaration: str,
    address_prefix: str,
) -> None:
    file = Path(automatic.args[1])
    # The cap buys less than the default 15-minute startup reserve at $0.39/hour.
    file.write_text(
        declaration.replace("max_hours=1, max_usd=Decimal(1)", 'max_usd=Decimal("0.08")')
    )

    assert main([*automatic.args, "--quote"]) == 0
    output = capsys.readouterr().out
    assert any(
        line.startswith(address_prefix)
        and line.endswith("  rent L4 at $0.39/hour  planned rental cost $0.08, up to 0.205 hours")
        for line in output.splitlines()
    )
    assert "planned first-wave rental cost: $0.08; nothing rented" in output
    assert "job rental budget: $0.08" in output
    assert not launcher_file(automatic.home).exists()
    assert automatic.service.creates == 0


@pytest.mark.parametrize("selection", [("--job", "base"), ("--seed", "0")])
@pytest.mark.parametrize("quote", [False, True], ids=["run", "quote"])
def test_gpu_run_selection_requires_resume_before_probing(
    automatic: _Automatic,
    capsys: pytest.CaptureFixture[str],
    selection: tuple[str, str],
    quote: bool,
) -> None:
    args = [*automatic.args, "--seeds", "2", *selection]
    if quote:
        args.append("--quote")
    assert main(args) == 2
    assert "--job, --seed and --until need --resume" in capsys.readouterr().err
    assert not automatic.offers
    assert automatic.service.creates == 0
    assert not launcher_file(automatic.home).exists()


@pytest.mark.parametrize("detach", [False, True], ids=["attached", "detached"])
def test_gpu_run_persists_only_the_winner_and_reopens_without_probing(
    automatic: _Automatic,
    capsys: pytest.CaptureFixture[str],
    detach: bool,
) -> None:
    _set_limit("automatic")
    capsys.readouterr()
    first = automatic.args
    if detach:
        assert main([*first, "--detach"]) == 75
        output = capsys.readouterr().out
        assert f"etude {' '.join(automatic.args)} --source s3://bucket/prefix" in output
        assert "--max-usd" not in output
        (item,) = client.standing("automatic")
        assert item.status.phase == "setting_up"
        assert main(automatic.args) == 0
        output += capsys.readouterr().out
    else:
        assert main(first) == 0
        output = capsys.readouterr().out
    assert automatic.offers == [("NVIDIA L4", False), ("L4", False)]
    assert "renting from ec2 at $0.39/hour; records in s3://bucket/prefix" in output
    assert "automatic/base@0 | log of " in output
    assert output.splitlines()[-1] == (
        "report: etude report automatic.py --source s3://bucket/prefix --open"
    )
    assert automatic.service.creates == 1
    scheduler = client.default()
    (storage,) = scheduler.storages()
    assert (storage.name, storage.uri, storage.region) == (
        "bucket-prefix",
        "s3://bucket/prefix",
        "us-west-2",
    )
    (provider,) = scheduler.providers()
    assert provider.kind == "ec2"
    (ondemand,) = scheduler.ondemands()
    assert (ondemand.name, ondemand.storage, ondemand.max_machines) == ("ec2-l4", storage.name, 1)
    (item,) = scheduler.standing("automatic")
    assert item.record.launch.rent == ondemand.name
    assert item.status.done and item.status.rental_ended
    limit = scheduler.limit("automatic")
    assert limit is not None and limit.max_usd == Decimal(2)
    calls = automatic.service.calls.copy()
    automatic.offers.clear()
    assert main(automatic.args) == 0
    assert main([*automatic.args, "--detach"]) == 0
    assert automatic.offers == []
    assert automatic.service.calls == calls


def test_spot_probe_skips_on_demand_only_providers(
    automatic: _Automatic,
    capsys: pytest.CaptureFixture[str],
) -> None:
    assert main([*automatic.args, "--spot", "--quote"]) == 0
    assert automatic.offers == [("L4", True)]
    output = capsys.readouterr().out
    assert "runpod  spot unavailable" in output
    assert "rent L4 at $0.39/hour, spot" in output
    assert not launcher_file(automatic.home).exists()


def test_gpu_without_rentable_offers_leaves_no_rental_settings(
    automatic: _Automatic,
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("RUNPOD_API_KEY")
    _set_limit("automatic")
    assert main([*automatic.args, "--provider", "runpod"]) == 1
    captured = capsys.readouterr()
    assert "runpod  no key: RUNPOD_API_KEY is not set" in captured.out
    assert "ec2" not in captured.out
    assert "no provider can rent L4 now" in captured.err
    scheduler = client.default()
    assert not (scheduler.storages() or scheduler.providers() or scheduler.ondemands())
    assert automatic.offers == []


def test_gpu_create_refusal_keeps_the_winning_settings_without_a_run(
    automatic: _Automatic, capsys: pytest.CaptureFixture[str]
) -> None:
    _set_limit("automatic")
    automatic.service.refuse = 1
    assert main([*automatic.args, "--provider", "runpod"]) == 1
    assert "no capacity" in capsys.readouterr().err
    scheduler = client.default()
    assert [storage.name for storage in scheduler.storages()] == ["bucket-prefix"]
    assert [provider.name for provider in scheduler.providers()] == ["runpod"]
    assert [ondemand.name for ondemand in scheduler.ondemands()] == ["runpod-l4"]
    assert scheduler.standing("automatic") == ()
    assert automatic.service.creates == 1


def test_gpu_reselects_for_a_new_seed_after_its_previous_provider_loses_credentials(
    automatic: _Automatic,
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _set_limit("automatic")
    assert main([*automatic.args, "--provider", "runpod"]) == 0
    capsys.readouterr()
    monkeypatch.delenv("RUNPOD_API_KEY")
    automatic.offers.clear()
    args = [*automatic.args, "--seeds", "2"]
    assert main([*args, "--quote"]) == 0
    quote = capsys.readouterr().out
    assert "runpod  no key: RUNPOD_API_KEY is not set" in quote
    assert "automatic/base@1  new, would launch" in quote
    assert automatic.offers == [("L4", False)]
    automatic.offers.clear()
    assert main(args) == 0
    assert automatic.offers == [("L4", False)]
    rows = client.standing("automatic")
    assert [row.record.launch.rent for row in rows] == ["runpod-l4", "ec2-l4"]
    assert all(row.status.rental_ended for row in rows)


def test_gpu_probe_names_the_occupied_supply(
    automatic: _Automatic, capsys: pytest.CaptureFixture[str]
) -> None:
    args = [*automatic.args, "--provider", "runpod"]
    _set_limit("automatic")
    assert main([*args, "--detach"]) == 75
    capsys.readouterr()
    automatic.offers.clear()
    assert main([*args, "--experiment", "another", "--quote"]) == 1
    assert "at its machine limit (runpod-l4, 1/1 in use)" in capsys.readouterr().out
    assert automatic.offers == []


def test_gpu_queues_new_work_on_the_live_target_without_probing(automatic: _Automatic) -> None:
    _set_limit("automatic")
    args = [*automatic.args, "--detach"]
    assert main([*args, "--provider", "runpod"]) == 75
    automatic.offers.clear()
    assert main([*args, "--seeds", "2"]) == 75
    assert automatic.offers == []
    rows = client.standing("automatic")
    assert [row.record.launch.rent for row in rows] == ["runpod-l4", "runpod-l4"]
    assert rows[1].status.phase == "queued"
    assert automatic.service.creates == 1


def test_gpu_preflight_without_r2_grant_credentials_leaves_no_rental_settings(
    automatic: _Automatic,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.setenv("R2_ACCOUNT_ID", "fixture")
    monkeypatch.setenv("R2_ACCESS_KEY_ID", "fixture")
    monkeypatch.setenv("R2_SECRET_ACCESS_KEY", "fixture")
    monkeypatch.delenv("R2_API_TOKEN", raising=False)
    args = [*automatic.args, "--provider", "runpod", "--source", "r2://bucket/prefix"]
    _set_limit("automatic")
    assert main(args) == 1
    assert "R2_API_TOKEN is not set" in capsys.readouterr().err
    scheduler = client.default()
    assert not (scheduler.storages() or scheduler.providers() or scheduler.ondemands())
    assert automatic.service.creates == 0
    assert automatic.offers == []


@pytest.mark.parametrize("target", ["gpu", "default"])
def test_run_source_freeze_failure_leaves_no_rental_settings(
    automatic: _Automatic,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    target: str,
) -> None:
    subprocess.run(["git", "init", "-q", str(tmp_path)], check=True, capture_output=True)
    file = Path(automatic.args[1])
    file.write_text(file.read_text().replace("repo=None", f"repo={str(tmp_path)!r}"))
    if target == "gpu":
        _set_limit("automatic")
    command = (
        automatic.args
        if target == "gpu"
        else ["launch", str(file), "--source", str(tmp_path / "source")]
    )
    assert main(command) == 1
    assert "HEAD" in capsys.readouterr().err
    if target == "gpu":
        assert client.default().ondemands() == ()
    else:
        assert not launcher_file(automatic.home).exists()
    assert automatic.service.creates == 0


def test_run_requires_existing_named_rental_before_creating_launcher(
    automatic: _Automatic, capsys: pytest.CaptureFixture[str]
) -> None:
    _, file, *_ = automatic.args
    for command in ("run", "launch"):
        assert main([command, file, "--rent", "missing", "--source", "s3://bucket/prefix"]) == 1
        assert "no on-demand 'missing'" in capsys.readouterr().err
        assert not launcher_file(automatic.home).exists()


def test_gpu_needs_a_stored_limit_before_probing_or_creating(
    automatic: _Automatic,
    capsys: pytest.CaptureFixture[str],
) -> None:
    assert main(automatic.args) == 1
    error = capsys.readouterr().err
    assert "renting with --gpu requires a spending limit" in error
    assert "etude limit set automatic --max-usd D" in error
    assert not launcher_file(automatic.home).exists()
    _set_limit("automatic", "0.50")
    assert main(automatic.args) == 1
    assert "new, not queued: limit $0.50" in capsys.readouterr().out
    assert client.default().runs() == ()
    assert automatic.offers == []


def test_gpu_reattachment_checks_the_ceiling_again_when_reserving(
    automatic: _Automatic,
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _set_limit("automatic")
    assert main(automatic.args) == 0
    scheduler = client.default()
    capsys.readouterr()

    def after_limit_removal() -> Scheduler:
        scheduler.unset_limit("automatic")
        return scheduler

    monkeypatch.setattr(client, "writable", after_limit_removal)
    assert main([*automatic.args, "--seeds", "2"]) == 1
    assert "renting with --gpu requires a spending limit" in capsys.readouterr().err
    assert [row.record.id for row in scheduler.standing("automatic")] == ["automatic/base@0"]
    assert scheduler.limit("automatic") is None
    assert automatic.service.creates == 1


def test_detach_reports_a_spending_refusal_when_some_work_was_submitted(
    automatic: _Automatic,
    capsys: pytest.CaptureFixture[str],
) -> None:
    _set_limit("automatic", "1")
    assert main([*automatic.args, "--detach", "--seeds", "2"]) == 1
    output = capsys.readouterr().out
    assert "automatic/base@1  new, not queued: limit" in output
    assert "continue with etude run" in output
    (item,) = client.standing("automatic")
    assert item.record.id == "automatic/base@0"
    assert not item.status.done


def test_run_exits_successfully_if_a_refused_seed_is_admitted_on_a_later_pass(
    automatic: _Automatic, capsys: pytest.CaptureFixture[str]
) -> None:
    _set_limit("automatic", "1.1")
    assert main([*automatic.args, "--seeds", "2"]) == 0
    assert "automatic/base@1  new, not queued: limit" in capsys.readouterr().out
    assert [row.status.outcome for row in client.standing("automatic")] == [
        "succeeded",
        "succeeded",
    ]


@pytest.mark.parametrize("use_environment", [False, True], ids=["implicit", "environment-uri"])
def test_gpu_resume_hint_preserves_target_storage(
    automatic: _Automatic,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    use_environment: bool,
) -> None:
    _save_bucket()
    _set_limit("automatic")
    if not use_environment:
        monkeypatch.delenv("ETUDE_STORAGE")
    automatic.service.outcome = lambda work: "failed"
    assert main(automatic.args) == 1
    out = capsys.readouterr().out
    (resume,) = [
        shlex.split(line)[1:] for line in out.splitlines() if line.startswith("etude run ")
    ]
    target = ["--source", "s3://bucket/prefix"] if use_environment else []
    assert resume == [*automatic.args, *target, "--resume", "--job", "base", "--seed", "0"]
    automatic.offers.clear()
    automatic.service.outcome = lambda work: "succeeded"
    assert main(resume) == 0
    (row,) = client.standing("automatic")
    assert row.status.outcome == "succeeded" and row.status.rental_ended
    assert automatic.offers


def test_gpu_resume_retries_two_failed_seeds_with_one_streaming_command(
    automatic: _Automatic, capsys: pytest.CaptureFixture[str]
) -> None:
    _set_limit("automatic", "5")
    args = [*automatic.args, "--provider", "runpod", "--seeds", "2"]
    automatic.service.outcome = lambda work: "failed"
    assert main(args) == 1
    rows = client.standing("automatic")
    assert [(row.record.launch.rent, row.status.outcome) for row in rows] == [
        ("runpod-l4", "failed"),
        ("runpod-l4", "failed"),
    ]
    output = capsys.readouterr().out
    (resume,) = [
        shlex.split(line)[1:] for line in output.splitlines() if line.startswith("etude run ")
    ]
    assert resume == [
        *automatic.args,
        "--provider",
        "runpod",
        "--source",
        "s3://bucket/prefix",
        "--seeds",
        "2",
        "--resume",
    ]
    automatic.service.outcome = lambda work: "succeeded"
    report = automatic.home.parent / "delivery/reports/automatic.html"
    assert main(resume) == 0
    assert not report.exists()
    rows = client.standing("automatic")
    assert [row.status.outcome for row in rows] == ["succeeded", "succeeded"]
    assert all(row.status.rental_ended for row in rows)


def test_a_first_limit_command_initializes_but_a_read_does_not(
    automatic: _Automatic,
    capsys: pytest.CaptureFixture[str],
) -> None:
    assert main(["limits"]) == 1
    assert "not initialized" in capsys.readouterr().err
    assert not launcher_file(automatic.home).exists()
    assert main(["limit", "set", "automatic", "--max-usd", "2"]) == 0
    assert "initialized " in capsys.readouterr().out
    assert launcher_file(automatic.home).exists()
    assert main(["limit", "set", "automatic", "--max-usd", "3"]) == 0
    assert "initialized " not in capsys.readouterr().out


def test_terminate_does_not_initialize_a_fresh_launcher(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    home = tmp_path / "fresh"
    monkeypatch.setenv("ETUDE_HOME", str(home))
    assert main(["terminate", "pod-1"]) == 1
    assert "not initialized" in capsys.readouterr().err
    assert not launcher_file(home).exists()


def test_gpu_reuses_named_storage_and_matched_on_demand(
    automatic: _Automatic,
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _save_bucket()
    assert main(["provider", "set", "aws", "--kind", "ec2", "--storage", "saved"]) == 0
    assert main(["ondemand", "add", "existing", "--provider", "aws", "--gpu", "L4"]) == 0
    capsys.readouterr()
    monkeypatch.delenv("ETUDE_STORAGE")
    path = launcher_file(automatic.home)
    files = (path, path.with_name(path.name + "-wal"))
    before = {file: file.read_bytes() for file in files if file.exists()}
    args = [*automatic.args, "--provider", "ec2"]
    assert main([*args, "--quote", "--source", "saved"]) == 0
    assert {file: file.read_bytes() for file in files if file.exists()} == before
    assert "first-wave rental cost:" in capsys.readouterr().out
    assert automatic.offers == [("L4", False)]
    assert automatic.service.creates == 0
    automatic.offers.clear()
    _set_limit("automatic")
    assert main(args) == 0
    assert automatic.offers == [("L4", False)]
    scheduler = client.default()
    assert [item.name for item in scheduler.storages()] == ["saved"]
    assert [item.name for item in scheduler.providers()] == ["aws"]
    assert [item.name for item in scheduler.ondemands()] == ["existing"]
    assert scheduler.standing("automatic")[0].record.launch.rent == "existing"


def test_gpu_run_leaves_no_settings_when_job_dollars_cannot_fund_placement(
    automatic: _Automatic,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    file = tmp_path / "underfunded.py"
    file.write_text(TRAINING.replace("max_usd=Decimal(1)", 'max_usd=Decimal("0.10")'))
    args = ["run", str(file), "--gpu", "L4"]
    assert main([*args, "--quote"]) == 1
    assert "cannot rent a GPU: max_usd 0.10 does not cover" in capsys.readouterr().err
    assert not launcher_file(automatic.home).exists()
    automatic.offers.clear()
    _set_limit("underfunded")
    assert main(args) == 1
    assert "cannot rent a GPU: max_usd 0.10 does not cover" in capsys.readouterr().err
    assert automatic.offers == [("NVIDIA L4", False), ("L4", False)]
    assert automatic.service.creates == 0
    scheduler = client.default()
    assert not (scheduler.storages() or scheduler.providers() or scheduler.ondemands())


def test_gpu_does_not_adopt_an_eight_gpu_on_demand_with_the_canonical_name(
    automatic: _Automatic,
) -> None:
    _save_bucket()
    assert main(["provider", "set", "runpod", "--kind", "runpod", "--storage", "saved"]) == 0
    assert (
        main(
            [
                "ondemand",
                "add",
                "runpod-l4",
                "--provider",
                "runpod",
                "--gpu",
                "NVIDIA L4",
                "--gpu-count",
                "8",
            ]
        )
        == 0
    )
    _set_limit("automatic")
    assert main([*automatic.args, "--provider", "runpod"]) == 0
    scheduler = client.default()
    assert {item.name: item.template.gpu_count for item in scheduler.ondemands()} == {
        "runpod-l4": 8,
        "runpod-l4-saved": 1,
    }
    assert scheduler.standing("automatic")[0].record.launch.rent == "runpod-l4-saved"
