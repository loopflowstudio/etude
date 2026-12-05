"""Compact run addresses survive selection, storage, delivery and historical reads."""

import json
from pathlib import Path

import pytest

from etude.cli import main
from etude.jobs import checkpoint_inputs_for
from etude.launch.records import Pool
from etude.reconciler.declarations import read_training_jobs, select_runs
from etude.records import Clock, Continuation, RunRecord, SourceKey
from etude.run import declare, run_directories, runs, sync
from etude.spec import Job, expand_runs
from etude.storage import DirectoryStorage
from etude.train.read import read
from tests.run.storage import MeasuredStorage
from tests.served import served
from tests.train.tracking import open_run


@pytest.mark.parametrize(
    ("names", "seeds", "expected"),
    [
        (("wide",), (7,), ["sweep/wide@7"]),
        (("wide",), (0, 7), ["sweep/wide@0", "sweep/wide@7"]),
        (("small", "wide"), (7,), ["sweep/small@7", "sweep/wide@7"]),
        (
            ("sweep", "wide"),
            (0, 7),
            ["sweep/sweep@0", "sweep/sweep@7", "sweep/wide@0", "sweep/wide@7"],
        ),
    ],
)
def test_file_and_python_addresses_use_the_full_declaration_before_selection(
    tmp_path: Path, names: tuple[str, ...], seeds: tuple[int, ...], expected: list[str]
) -> None:
    jobs = [
        Job(command="true", max_hours=1, name=name, experiment="sweep", seeds=seeds)
        for name in names
    ]
    file = tmp_path / "sweep.py"
    file.write_text(
        "from etude.jobs import TrainingJob\nfrom tests.launch.tasks import Command, train_command\n"
        "def training_jobs():\n"
        f"    return [TrainingJob(name=n, train=train_command, config=Command(command='true'), repo=None, seeds={seeds!r}, max_hours=1) for n in {names!r}]\n"
    )
    requests = read_training_jobs(file)
    assert [run.id for run in requests] == expected
    assert [run.id for run in expand_runs(jobs)] == expected
    assert [run.id for run in select_runs(requests, job=names[-1], seed=seeds[-1])] == [
        expected[-1]
    ]


def test_local_selection_resumes_current_source_and_refuses_changed_config(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setenv("ETUDE_HOME", str(tmp_path / "home"))
    file = tmp_path / "selection.py"
    recipe = """from pathlib import Path
from pydantic import BaseModel
from etude.jobs import TrainingJob
from etude.train.tracking import track
from etude.records import Clock
class Config(BaseModel):
    rate: float = 0.1

def train(config: Config) -> None:
    with track(clocks=[Clock(name='updates', kind='step', meaning='updates')], config=config) as run:
        run.resume(extra=Config())
        for update in run.steps("updates", to=1, save_every=1):
            run.log({"revision": 1})
            run.save()

def training_jobs():
    return [TrainingJob(train=train, config=Config(), name=name, seeds=(0, 7),
                     repo=str(Path(__file__).parent), max_hours=1) for name in ("small", "wide")]
"""
    file.write_text(recipe)
    args = ["train", str(file), "--job", "wide", "--seed", "7"]
    assert main([*args, "--json"]) == 0
    assert json.loads(capsys.readouterr().out)["run"] == "selection/wide@7"
    source = tmp_path / "home/track"
    assert runs(source) == [("selection", "wide@7")]
    outcome = (source / "selection/wide@7/outcome.json").read_bytes()
    assert main([*args, "--config", '{"rate":0.2}']) == 1
    error = capsys.readouterr().err
    assert "rate was 0.1, is 0.2" in error
    assert "--resume --until CLOCK=TARGET" in error and "--experiment NAME" in error
    assert main([*args, "--resume", "--config", '{"rate":0.2}']) == 1
    resumed_error = capsys.readouterr().err
    assert "rate was 0.1, is 0.2" in resumed_error
    assert "--resume --until CLOCK=TARGET" in resumed_error and "--experiment NAME" in resumed_error
    assert (source / "selection/wide@7/outcome.json").read_bytes() == outcome
    file.write_text(recipe.replace('"revision": 1', '"revision": 2'))
    assert main([*args, "--resume", "--until", "updates=2"]) == 0
    data = read(source, "selection", "wide@7")
    assert data.points("revision", "updates").y.tolist() == [1, 2]
    assert {writer.run for writer in data.writers} == {"selection/wide@7"}
    assert main(["train", str(file), "--job", "absent"]) == 1
    assert "no runs match" in capsys.readouterr().err


def test_compact_parent_and_nested_runs_are_discovered_and_delivered_once(tmp_path: Path) -> None:
    source, target = tmp_path / "source", tmp_path / "target"
    with open_run(
        experiment="league",
        run="league",
        clocks=[Clock(name="updates", kind="step", meaning="updates")],
        directory=source,
    ) as active:
        active.log({"score": 3}, updates=1)
    declare(experiment="league", run="eval", clocks=[], kind="evaluation", directory=source)
    # A state file resembling a declaration remains the training run's data.
    decoy = source / "league/out/embedded/run.json"
    decoy.parent.mkdir(parents=True)
    decoy.write_text(RunRecord(id="decoy", experiment="league").model_dump_json())
    measured = MeasuredStorage(DirectoryStorage(source))
    assert runs(measured) == [("league", "eval"), ("league", "league")]
    assert (measured.listings, measured.requests) == (1, 2)
    assert set(run_directories(source)) == {source / "league", source / "league/eval"}
    assert sync(source, storages=[DirectoryStorage(target)], stopped=True) == {}
    assert runs(target) == [("league", "eval"), ("league", "league")]
    assert read(target, "league", "league").points("score", "updates").y.tolist() == [3]


def test_delivery_keeps_historical_qualified_addresses(tmp_path: Path) -> None:
    source = tmp_path / "source"
    historical = source / "old/old"
    historical.mkdir(parents=True)
    record = RunRecord(id="old/old", experiment="old")
    (historical / "run.json").write_text(record.model_dump_json())
    target = tmp_path / "target"
    assert sync(source, storages=[DirectoryStorage(target)], stopped=True) == {}
    assert RunRecord.read(target / "old/old") == record
    assert runs(target) == [("old", "old")]


def test_queue_status_and_logs_use_the_selected_address(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    with served(tmp_path, monkeypatch) as server:
        # A pool with no machine keeps the run queued.
        server.scheduler.add_pool(Pool(name="parked"))
        server.scheduler.set_default("parked")
        file = tmp_path / "sweep.py"
        file.write_text(
            r"""from etude.jobs import TrainingJob
from tests.launch.tasks import Command, RUNTIME, train_command
from etude.spec import Job
def training_jobs():
    return [TrainingJob(train=train_command, runtime=RUNTIME, config=Command(command='true'), name=name, seeds=(0, 7), max_hours=1, repo=None) for name in ('small', 'wide')]
"""
        )
        assert main(["queue", str(file), "--job", "wide", "--seed", "7"]) == 0
        assert "sweep/wide@7  new, queued" in capsys.readouterr().out
        assert main(["status", "sweep/wide@7"]) == 0
        assert "queued" in capsys.readouterr().out
        assert main(["logs", "--run", "sweep/wide@7"]) == 0
        assert main(["queue", str(file), "--job", "wide", "--seed", "7"]) == 0
        assert "wide@7  queued" in capsys.readouterr().out
        assert main(["status", "sweep@7"]) == 1
        assert "no run named 'sweep@7'" in capsys.readouterr().err


def test_a_job_named_for_its_experiment_keeps_its_qualified_address(tmp_path: Path) -> None:
    with open_run(
        experiment="league", run="league/league", clocks=["updates"], directory=tmp_path
    ) as active:
        active.log({"score": 1}, updates=1)
        assert active.address == "league/league"
        weights = tmp_path / "weights.pt"
        weights.write_bytes(b"weights")
        active.checkpoint(weights, updates=1)
    checkpoint = read(tmp_path, "league", "league").checkpoints[0]
    assert {item.run for item in checkpoint_inputs_for(checkpoint, "start")} == {"league/league"}
    stored = RunRecord.read(tmp_path / "league/league")
    assert stored is not None and stored.id == "league/league"
    assert read(tmp_path, "league", "league").writers[0].run == "league/league"


SELECTION = """from pydantic import BaseModel
from etude.jobs import TrainingJob
from etude.train.tracking import track
from etude.stopping import Stopped
class Config(BaseModel):
    updates: int = 4
    rate: float = 0.1

def train(config: Config) -> None:
    with track(config=config) as run:
        run.resume(extra=Config())
        for update in run.steps("updates", to=config.updates, save_every=1):
            run.log({"score": update})
            run.save()
            if run.seed == 1 and update == 2 and not (run.out / "stopped").exists():
                (run.out / "stopped").touch()
                raise Stopped()

def training_jobs():
    return [TrainingJob(train=train, config=Config(), name=name, seeds=(0, 1, 2))
            for name in ("small", "wide")]
"""


def test_local_train_keeps_a_file_only_continuation_out_of_declared_run_lookup(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    local = tmp_path / "home"
    monkeypatch.setenv("ETUDE_HOME", str(local))
    file = tmp_path / "sweep.py"
    file.write_text(SELECTION)
    source = local / "track"
    with open_run(
        experiment="sweep",
        run="child",
        job="small",
        seed=0,
        clocks=["updates"],
        continues=Continuation(
            parent=SourceKey(namespace="local", kind="run", source_id="small@0"),
            clock="updates",
            value=4,
        ),
        directory=source,
    ) as writer:
        writer.log({"score": 7}, updates=5)
    assert main(["train", str(file), "--job", "small", "--seed", "0"]) == 0
    assert read(source, "sweep", "small@0").points("score", "updates").x.tolist() == [1, 2, 3, 4]
    assert read(source, "sweep", "child").points("score", "updates").x.tolist() == [5]


def test_selection_preflight_refuses_every_conflict_without_training_any_member(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setenv("ETUDE_HOME", str(tmp_path / "home"))
    file = tmp_path / "sweep.py"
    file.write_text(SELECTION)
    args = ["train", str(file), "--job", "small"]
    source = tmp_path / "home/track"
    assert main(args) == 75
    capsys.readouterr()
    before = {path: path.read_bytes() for path in source.rglob("*") if path.is_file()}
    # A later missing member refuses before extending either earlier member.
    assert main([*args, "--resume", "--until", "updates=6"]) == 1
    assert "sweep/small@2: run_not_found" in capsys.readouterr().err
    assert {path: path.read_bytes() for path in source.rglob("*") if path.is_file()} == before
    # A selection holding taken addresses trains none of its new members.
    assert main(args) == 1
    error = capsys.readouterr().err
    assert "sweep/small@0: run_name_taken" in error
    assert "sweep/small@1: run_name_taken" in error
    assert runs(source) == [("sweep", "small@0"), ("sweep", "small@1")]
    assert main([*args, "--seed", "2"]) == 0
    capsys.readouterr()
    # Finished members emit their outcome without running; the stopped member carries on.
    assert main([*args, "--resume", "--json"]) == 0
    output = capsys.readouterr()
    assert "sweep/small@0 finished at updates=4" in output.err
    assert "sweep/small@2 finished at updates=4" in output.err
    assert [json.loads(line) for line in output.out.splitlines()] == [
        {"run": f"sweep/small@{seed}", "experiment": "sweep", "outcome": "finished"}
        for seed in range(3)
    ]
    assert (source / "sweep/small@0/outcome.json").read_bytes() == before[
        source / "sweep/small@0/outcome.json"
    ]
    assert len(read(source, "sweep", "small@0").writers) == 1
    assert read(source, "sweep", "small@1").points("score", "updates").y.tolist() == [1, 2, 3, 4]
    assert main([*args, "--resume", "--until", "updates=6", "--json"]) == 0
    output = capsys.readouterr()
    assert [json.loads(line)["run"] for line in output.out.splitlines()] == [
        "sweep/small@0",
        "sweep/small@1",
        "sweep/small@2",
    ]
    for seed in range(3):
        assert read(source, "sweep", f"small@{seed}").reached["updates"] == 6


@pytest.mark.parametrize("packaged", [False, True])
def test_local_declarations_need_no_hours_or_git_but_submission_and_smoke_do(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    packaged: bool,
) -> None:
    monkeypatch.setenv("ETUDE_HOME", str(tmp_path / "home"))
    file = tmp_path / "sweep.py"
    file.write_text(SELECTION)
    if packaged:
        package = tmp_path / "local_recipe"
        package.mkdir()
        (package / "__init__.py").touch()
        (package / "loop.py").write_text(SELECTION.split("def training_jobs():")[0])
        file.write_text(
            "from local_recipe.loop import train, Config\nfrom etude.jobs import TrainingJob\n\n"
            + "def training_jobs():"
            + SELECTION.split("def training_jobs():")[1]
        )
    args = [str(file), "--job", "wide", "--seed", "0"]
    assert main(["train", *args]) == 0
    data = read(tmp_path / "home/track", "sweep", "wide@0")
    assert data.rows == 4
    assert all(writer.commit is None for writer in data.writers)
    for command in ("launch", "queue", "smoke"):
        assert main([command, str(file)]) == 1
        assert "needs max_hours" in capsys.readouterr().err
    file.write_text(SELECTION.replace("name=name, seeds=", "max_hours=1, name=name, seeds="))
    for command in ("launch", "queue", "smoke"):
        assert main([command, str(file)]) == 1
        assert "no git checkout" in capsys.readouterr().err


def test_checkpoint_listing_preserves_compact_and_historical_stored_addresses(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    weights = tmp_path / "weights.pt"
    weights.write_bytes(b"weights")
    for address in ("coin", "old/old", "league/league"):
        experiment = address.split("/")[0]
        with open_run(experiment=experiment, run=address, directory=tmp_path) as run:
            run.log({"score": 1}, updates=1)
            run.checkpoint(weights, updates=1)
    assert main(["checkpoints", "--source", str(tmp_path)]) == 0
    assert {line.split("\t")[0] for line in capsys.readouterr().out.splitlines()} == {
        "coin",
        "old/old",
        "league/league",
    }


def test_local_training_uses_new_declaration_when_both_names_exist(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setenv("ETUDE_HOME", str(tmp_path / "home"))
    file = tmp_path / "sweep.py"
    file.write_text(
        SELECTION + "\ndef runs() -> object:\n    raise AssertionError('legacy declaration ran')\n"
    )
    assert main(["train", str(file), "--job", "wide", "--seed", "0", "--json"]) == 1
    assert "rename runs()" in capsys.readouterr().err
    assert not (tmp_path / "home/track").exists()
