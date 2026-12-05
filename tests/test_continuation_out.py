"""Typed recipes continue from full state while the parent keeps its own files."""

import json
import sys
from hashlib import sha256
from importlib import import_module
from pathlib import Path

import pytest

from etude.cli import main
from etude.errors import EtudeError, LauncherError
from etude.experiment_state import stored_state
from etude.jobs import continue_from, continued_config
from etude.out import MEMBERSHIP, OutFiles
from etude.reconciler.declarations import read_training_jobs
from etude.records import Clock, RunRecord, RunWriter
from etude.run import RunListing, sync
from etude.spec import Input, Job
from etude.storage import DirectoryStorage
from etude.train.read import read, read_all
from etude.train.records import ParentRun, Time
from etude.train.report import training
from tests.experiments import authored
from tests.launch.counting import job_text
from tests.launch.test_worker_attempts import local
from tests.run.storage import MeasuredStorage
from tests.test_jobs import checkout, job_python
from tests.train.tracking import open_run

__all__ = ["job_python"]  # fixture shared with typed-job tests

RECIPE = """
from pydantic import BaseModel
from etude.stopping import Stopped
from etude.train.tracking import track
from etude.records import Clock

class Config(BaseModel):
    updates: int = 2
    rate: float = 0.125

def train(config: Config) -> None:
    with track(clocks=[Clock(name='updates', kind='step', meaning='updates')], config=config.model_dump()) as run:
        updates = int(run.until("updates", default=config.updates))
        state = run.out / "state.json"
        if not state.exists():
            state.write_text('1')
            run.log({"loss": 1}, updates=1)
            raise Stopped
        previous = int(state.read_text())
        print(f"restored {previous} to {updates}, rate {config.rate}")
        state.write_text(str(updates))
        model = run.out / f"model-{updates}.pt"
        model.write_bytes(b"weights")
        run.log({"loss": 0}, updates=updates)
        run.checkpoint(model, updates=updates)
"""


def _assign_parent(env: pytest.MonkeyPatch, parent: RunRecord, source: Path) -> None:
    assert parent.uid is not None
    env.setenv("ETUDE_RUN_UID", parent.uid)
    env.setenv("ETUDE_OUT", str(source / parent.id / "out"))


def test_implicit_continuation_keeps_clock_kinds_and_can_add_clocks(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    scheduler = local(tmp_path)
    (parent,) = scheduler.queue(Job(command="train", max_hours=1, experiment="recipe"), "local")
    source = tmp_path / "track"
    _assign_parent(monkeypatch, scheduler.record(parent), source)
    with open_run(
        experiment="recipe",
        run=parent,
        directory=source,
        clocks=["updates", Time("simulation_seconds", "simulated time")],
    ) as run:
        (run.out / "payload").write_bytes(b"state")
        run.log({"loss": 1}, updates=1, simulation_seconds=3)
    child = continue_from(scheduler.record(parent), "updates=2", source=source)
    monkeypatch.delenv("ETUDE_RUN_UID")
    monkeypatch.delenv("ETUDE_OUT")
    for variable in child.job.environment:
        monkeypatch.setenv(variable.name, variable.value)
    with open_run(experiment="recipe", run="child", directory=source) as run:
        run.log({"loss": 0.5}, updates=2, simulation_seconds=4, frames=10)
    with open_run(experiment="recipe", run="child", directory=source, resume=True) as run:
        run.log({"loss": 0.25}, updates=3, simulation_seconds=5, frames=20)
    data = read(source, "recipe", "child")
    assert [(clock.name, clock.kind, clock.meaning) for clock in data.clocks] == [
        ("updates", "step", "updates"),
        ("simulation_seconds", "time", "simulated time"),
        ("frames", "step", "frames"),
    ]
    assert data.points("loss", "updates").x.tolist() == [2, 3]


@pytest.mark.parametrize("historical", [False, True])
@pytest.mark.parametrize("carried", [False, True])
def test_continuation_and_report_use_the_same_position_after_an_empty_attempt(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, historical: bool, carried: bool
) -> None:
    scheduler = local(tmp_path)
    (parent,) = scheduler.queue(Job(command="train", max_hours=1, experiment="recipe"), "local")
    source = tmp_path / "track"
    _assign_parent(monkeypatch, scheduler.record(parent), source)
    with open_run(
        experiment="recipe",
        run=parent,
        clocks=[Clock(name="updates", kind="step", meaning="updates")],
        directory=source,
    ) as run:
        (run.out / "state").write_bytes(b"optimizer state")
        (run.out / "model").write_bytes(b"weights")
        run.checkpoint(run.out / "model", updates=6, tags=["best"])
        run.log({"loss": 1}, updates=6)
    data = read(source, "recipe", parent)
    # Old records can declare a resume point before logging; new empty attempts cannot.
    attempt = RunWriter(
        writer="abcdef123456",
        host="fixture",
        started_ms=data.writers[-1].started_ms + 1,
        resumed_at={"updates": 4} if historical else {},
        first_row=not historical,
    )
    (source / parent / "metrics/abcdef123456.json").write_text(attempt.model_dump_json())
    position = 4 if historical else 6
    destination = DirectoryStorage(tmp_path / "bucket" if carried else source)
    if carried:
        assert sync(source, storages=[destination]) == {}
    storage = MeasuredStorage(destination)
    child = continue_from(scheduler.record(parent), f"updates={position + 1}", source=storage)
    (lineage,) = child.job.environment
    handed = ParentRun.model_validate_json(lineage.value)
    assert authored(handed.at) == {"updates": position}
    assert data.file is not None and handed.parent_uid == data.file.uid
    assert storage.listings == 1
    assert storage.got.count(f"{parent}/run.json") == 1
    assert storage.got.count(f"{parent}/out.json") == int(carried)
    out_reads = [key for key in storage.got if key.startswith(f"{parent}/out/")]
    assert out_reads == ([] if carried else [f"{parent}/out/model", f"{parent}/out/state"])
    assert {i.key: (i.sha256, i.size_bytes) for i in child.job.inputs} == {
        "out/model": (sha256(b"weights").hexdigest(), len(b"weights")),
        "out/state": (sha256(b"optimizer state").hexdigest(), len(b"optimizer state")),
    }
    assert authored(training([read(source, "recipe", parent)]).runs[0].at) == {"updates": position}
    # A checkpoint reader sees the inherited model in this child's out,
    # without a second checkpoint input or the parent's mutable tags.
    child_out = source / "child/out"
    child_out.mkdir(parents=True)
    (child_out / "model").write_bytes(b"weights")
    monkeypatch.setenv("ETUDE_CONTINUES", lineage.value)
    monkeypatch.delenv("ETUDE_RUN_UID")
    monkeypatch.setenv("ETUDE_OUT", str(child_out))
    with open_run(experiment="recipe", run="child", directory=source) as resumed:
        checkpoint = (
            resumed._checkpoint_here(_saved_checkpoint)
            if (_saved_checkpoint := resumed._latest_record()) is not None
            else None
        )
        assert checkpoint is not None
        assert authored(checkpoint.at) == {"updates": 6} and checkpoint.tags == ()
        assert checkpoint.path == child_out / "model"
        assert checkpoint.path.read_bytes() == b"weights"
    child_data = read(source, "recipe", "child")
    assert child_data.clocks == data.clocks
    assert child_data.file is not None and child_data.file.continues is not None
    assert child_data.file.continues.parent_uid == data.file.uid


def test_repeated_seed_reads_and_checkpoint_selection_use_the_producer_uid(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    address = "recipe/fit@0"
    scheduler = local(tmp_path)
    (parent,) = scheduler.queue(
        Job(command="train", name="fit", max_hours=1, experiment="recipe").runs()[0], "local"
    )
    assert parent == address
    for directory, score in (("one", 1), ("two", 2)):
        with open_run(
            experiment="recipe",
            run=address,
            directory=tmp_path / directory,
            job="fit",
            seed=0,
            clocks=["updates"],
        ) as run:
            run.log({"loss": score}, updates=1)
            weights = run.out / "model"
            weights.write_text(directory)
            run.checkpoint(weights, updates=1)
    chosen = read(tmp_path / "one", "recipe", "fit@0").file
    assert chosen is not None and chosen.uid is not None
    assert sync(tmp_path / "one", storages=[DirectoryStorage(tmp_path / "copy")]) == {}
    data = read_all(tmp_path, "recipe")
    assert len(data) == 2
    with pytest.raises(EtudeError, match="choose a source or UID"):
        read(tmp_path, "recipe", "fit@0")
    assert read(tmp_path, "recipe", "fit@0", uid=chosen.uid).points(
        "loss", "updates"
    ).y.tolist() == [1]
    report = training(data)
    assert [(job.label, set(job.runs)) for job in report.jobs] == [
        ("fit · 2 runs", {run.key for run in data})
    ]
    assert {trace.mean[0] for trace in report.series["updates"]["loss"]} == {1, 2}
    state = stored_state(RunListing.read(DirectoryStorage(tmp_path)), "recipe")
    with pytest.raises(EtudeError, match="choose a source or UID"):
        state.run(address)
    selected = state.run(chosen.uid)
    assert selected.checkpoints.last is not None
    with pytest.raises(EtudeError, match="choose a source or UID"):
        state.checkpoint(selected.checkpoints.last.key)
    assert (
        state.checkpoint(selected.checkpoints.last.key, uid=chosen.uid) == selected.checkpoints.last
    )
    assert main(["checkpoints", "--source", str(tmp_path), "--experiment", "recipe"]) == 0
    displayed = [line for line in capsys.readouterr().out.splitlines() if line.startswith(address)]
    assert len(displayed) == 2
    submission = scheduler.record(parent).model_copy(update={"uid": None})
    with pytest.raises(LauncherError, match="choose a source"):
        continue_from(submission, "updates=2", ordinal=1, source=tmp_path)
    request = continue_from(
        submission.model_copy(update={"uid": chosen.uid}), "updates=2", ordinal=1, source=tmp_path
    )
    handoff = ParentRun.model_validate_json(request.job.environment[-1].value)
    assert handoff.parent_uid == chosen.uid
    assert {item.sha256 for item in request.job.inputs} == {sha256(b"one").hexdigest()}


@pytest.mark.parametrize(
    ("populated", "later_metrics"), [(False, True), (True, False), (True, True)]
)
@pytest.mark.parametrize("carried", [False, True])
def test_out_carries_copied_latest_checkpoint(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    populated: bool,
    later_metrics: bool,
    carried: bool,
) -> None:
    scheduler = local(tmp_path)
    (parent,) = scheduler.queue(Job(command="train", max_hours=1, experiment="recipe"), "local")
    source = tmp_path / "track"
    _assign_parent(monkeypatch, scheduler.record(parent), source)
    weights = tmp_path / "weights.pt"
    weights.write_bytes(b"saved at 2")
    with open_run(
        experiment="recipe",
        run=parent,
        clocks=[Clock(name="updates", kind="step", meaning="updates")],
        directory=source,
    ) as run:
        if populated:
            (run.out / "samples.txt").write_bytes(b"samples")
        run.checkpoint(weights, updates=2, tags=["best"])
        if later_metrics:
            run.log({"loss": 0}, updates=4)
    position = 4 if populated and later_metrics else 2
    destination = DirectoryStorage(tmp_path / "bucket" if carried else source)
    if carried:
        assert sync(source, storages=[destination]) == {}
        # An earlier machine may have delivered only the declaration.
        destination.put(f"first/{parent}/run.json", destination.get(f"{parent}/run.json"))
    storage = MeasuredStorage(destination)
    child = continue_from(scheduler.record(parent), f"updates={position + 1}", source=storage)
    (lineage,) = child.job.environment
    handed = ParentRun.model_validate_json(lineage.value)
    assert authored(handed.at) == {"updates": position}
    assert handed.checkpoint is not None
    assert authored(handed.checkpoint.at) == {"updates": 2} and handed.checkpoint.tags == ()
    assert handed.checkpoint.artifact.uri == "checkpoints/updates-2.pt"
    *out_inputs, checkpoint_input = child.job.inputs
    assert [(given.key, given.out, given.sha256, given.size_bytes) for given in out_inputs] == (
        [("out/samples.txt", "samples.txt", sha256(b"samples").hexdigest(), 7)] if populated else []
    )
    if carried and not populated:
        assert OutFiles.model_validate_json(destination.get(f"{parent}/{MEMBERSHIP}")).files == ()
    assert (checkpoint_input.key, checkpoint_input.out, handed.input) == (
        "checkpoints/updates-2.pt",
        None,
        checkpoint_input.name,
    )
    assert (checkpoint_input.sha256, checkpoint_input.size_bytes) == (
        sha256(b"saved at 2").hexdigest(),
        10,
    )
    assert all(given.uri == destination.uri(f"{parent}/{given.key}") for given in child.job.inputs)
    assert all(given.run == parent for given in child.job.inputs)
    assert storage.listings == 1
    assert storage.got.count(f"{parent}/{MEMBERSHIP}") == int(carried)
    assert [key for key in storage.got if key.startswith(f"{parent}/out/")] == (
        [] if carried or not populated else [f"{parent}/out/samples.txt"]
    )
    assert not any(key.endswith(".pt") for key in storage.got)
    origin = "parent" if populated else "checkpoint"
    with pytest.raises(LauncherError, match=f"not beyond the {origin}'s"):
        continue_from(scheduler.record(parent), f"updates={position}", source=destination)

    # An ordinal selects only the checkpoint, without reading out membership or bytes.
    selected = MeasuredStorage(destination)
    explicit = continue_from(scheduler.record(parent), "updates=3", source=selected, ordinal=1)
    assert explicit.job.inputs == (checkpoint_input,)
    assert authored(ParentRun.model_validate_json(explicit.job.environment[0].value).at) == {
        "updates": 2
    }
    assert selected.listings == 1
    assert f"{parent}/{MEMBERSHIP}" not in selected.got
    assert not any(key.startswith(f"{parent}/out/") for key in selected.got)

    child_out = source / "child/out"
    child_out.mkdir(parents=True)
    inputs = tmp_path / "inputs"
    inputs.mkdir()
    for given in child.job.inputs:
        target = child_out / given.out if given.out is not None else inputs / given.name
        target.write_bytes(destination.get(f"{parent}/{given.key}"))
    monkeypatch.setenv("ETUDE_CONTINUES", lineage.value)
    monkeypatch.delenv("ETUDE_RUN_UID")
    monkeypatch.setenv("ETUDE_OUT", str(child_out))
    monkeypatch.setenv("ETUDE_INPUTS_DIR", str(inputs))
    with open_run(
        experiment="recipe",
        run="child",
        clocks=[Clock(name="updates", kind="step", meaning="updates")],
        directory=source,
    ) as resumed:
        checkpoint = (
            resumed._checkpoint_here(_saved_checkpoint)
            if (_saved_checkpoint := resumed._latest_record()) is not None
            else None
        )
        assert checkpoint is not None and authored(checkpoint.at) == {"updates": 2}
        assert checkpoint.path.read_bytes() == b"saved at 2"
        if populated:
            assert (resumed.out / "samples.txt").read_bytes() == b"samples"
        else:
            assert list(resumed.out.iterdir()) == []


@pytest.mark.parametrize("removed_checkpoint", [False, True])
@pytest.mark.parametrize("populated", [False, True])
@pytest.mark.parametrize("carried", [False, True])
def test_continuation_requires_saved_out_or_its_latest_checkpoint(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    removed_checkpoint: bool,
    populated: bool,
    carried: bool,
) -> None:
    scheduler = local(tmp_path)
    (parent,) = scheduler.queue(Job(command="train", max_hours=1, experiment="recipe"), "local")
    source = tmp_path / "track"
    _assign_parent(monkeypatch, scheduler.record(parent), source)
    position = 2 if removed_checkpoint else 5
    with open_run(
        experiment="recipe",
        run=parent,
        clocks=[Clock(name="updates", kind="step", meaning="updates")],
        directory=source,
    ) as run:
        if removed_checkpoint:
            older = tmp_path / "older.pt"
            older.write_bytes(b"old weights")
            run.checkpoint(older, updates=1)
            latest = run.out / "final.pt"
            latest.write_bytes(b"latest weights")
            run.checkpoint(latest, updates=position)
        else:
            run.log({"loss": 0}, updates=position)
        if populated:
            (run.out / "state").write_bytes(b"state")
    destination = DirectoryStorage(tmp_path / "bucket" if carried else source)
    if carried:
        assert sync(source, storages=[destination]) == {}
    if removed_checkpoint:
        (run.out / "final.pt").unlink()
        if carried:
            assert sync(source, storages=[destination]) == {}
    error = (
        "latest checkpoint's out file was removed; use --ordinal N"
        if removed_checkpoint
        else "no saved state: out is empty and no checkpoint was recorded"
    )
    storage = MeasuredStorage(destination)
    if populated:
        child = continue_from(scheduler.record(parent), "updates=9", source=storage)
        handed = ParentRun.model_validate_json(child.job.environment[0].value)
        assert authored(handed.at) == {"updates": position}
        assert handed.checkpoint is None and handed.input is None
        assert [given.out for given in child.job.inputs] == ["state"]
    else:
        with pytest.raises(LauncherError, match=error):
            continue_from(scheduler.record(parent), "updates=9", source=storage)
    assert storage.listings == 1
    assert storage.got.count(f"{parent}/{MEMBERSHIP}") == int(carried)
    assert [key for key in storage.got if key.startswith(f"{parent}/out/")] == (
        [] if carried or not populated else [f"{parent}/out/state"]
    )
    assert not any(key.endswith(".pt") for key in storage.got)
    if not populated:
        monkeypatch.setattr(import_module("etude.launch.cli"), "default", lambda: scheduler)
        monkeypatch.setattr(import_module("etude.launch.client"), "default", lambda: scheduler)
        monkeypatch.setattr(
            "etude.launch.client.standing", lambda experiment: scheduler.standing(experiment)
        )
        monkeypatch.setattr(import_module("etude.launch.client"), "_client", lambda: scheduler)
        capsys.readouterr()
        assert (
            main(
                [
                    "continue",
                    "--run",
                    parent,
                    "--until",
                    "updates=9",
                    "--source",
                    str(destination.root),
                ]
            )
            == 1
        )
        assert error in capsys.readouterr().err
        assert [record.id for record in scheduler.runs()] == [parent]

    if removed_checkpoint:
        # Older checkpoints remain available only by explicit selection.
        selected = MeasuredStorage(destination)
        explicit = continue_from(scheduler.record(parent), "updates=9", source=selected, ordinal=1)
        assert [given.key for given in explicit.job.inputs] == ["checkpoints/updates-1.pt"]
        assert authored(ParentRun.model_validate_json(explicit.job.environment[0].value).at) == {
            "updates": 1
        }
        assert selected.listings == 1
        assert f"{parent}/{MEMBERSHIP}" not in selected.got
        assert not any(
            key.startswith(f"{parent}/out/") or key.endswith(".pt") for key in selected.got
        )


def test_typed_stop_and_continuation_restore_full_state_and_only_change_target(
    tmp_path: Path,
    job_python: str,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    repo = checkout(
        tmp_path / "repo",
        {
            "recipe_continuation.py": RECIPE,
            "job.py": """
from etude.jobs import TrainingJob
from etude.spec import Job, Runtime
from recipe_continuation import Config, train

def training_jobs(python: str) -> Job:
    return TrainingJob(name="base", train=train, config=Config(), repo=None, max_hours=0.1,
                    runtime=Runtime(python=python))
""",
        },
    )
    # The file reader imports the recipe; include its source in the launched job.
    monkeypatch.setattr(sys, "path", list(sys.path))
    (given,) = read_training_jobs(repo / "job.py", ["--python", job_python])
    spec = given.job.model_copy(
        update={"repo": str(repo), "experiment": "recipe", "until": "updates=3"}
    )
    scheduler = local(tmp_path)
    (parent,) = scheduler.launch(spec)
    status = scheduler.wait(parent, every=0.05, timeout=30)[0]
    assert status.outcome == "succeeded", job_text(scheduler.logs(refresh=True, run=parent))
    assert [a.outcome for a in scheduler.attempts(parent)] == ["stopped", "succeeded"]
    tracked = tmp_path / "track"
    source = MeasuredStorage(DirectoryStorage(tracked))
    record = scheduler.record(parent)
    config = continued_config(record, '{"rate":0.25}')
    assert json.loads(config.model_dump_json()) == {"updates": 2, "rate": 0.25}
    with pytest.raises(LauncherError, match="unknown config fields: typo"):
        continued_config(record, '{"typo":4}')
    with pytest.raises(
        LauncherError, match="invalid config:\nupdates: Input should be a valid integer"
    ):
        continued_config(record, '{"updates":"no"}')
    for changes in ("[]", '{"updates":', "", "rate=0.25"):
        with pytest.raises(LauncherError, match="expected a JSON object"):
            continued_config(record, changes)
    next_run = continue_from(record, "updates=4", source=source)
    assert next_run.job.config == record.launch.spec.config
    assert source.listings == 1
    assert source.got.count(f"{parent}/out/state.json") == 1
    assert source.got.count(f"{parent}/out/model-3.pt") == 1
    assert len([i for i in next_run.job.inputs if i.out is not None]) == 2
    (child,) = scheduler.launch(next_run)
    status = scheduler.wait(child, every=0.05, timeout=30)[0]
    assert status.outcome == "succeeded", job_text(scheduler.logs(refresh=True, run=child))
    assert (tracked / parent / "out/state.json").read_text() == "3"
    assert (tracked / child / "out/state.json").read_text() == "4"
    data = read(tracked, "recipe", child)
    assert authored(data.reached) == {"updates": 4}
    assert data.file is not None and data.file.continues is not None
    assert data.file.continues.parent.source_id == parent.rsplit("/", 1)[-1]
    assert data.file.continues.value == 3
    changed = continue_from(record, "updates=5", source=tracked, config=config)
    assert json.loads(changed.job.config or "{}") == {"updates": 2, "rate": 0.25}
    chosen = continue_from(record, "updates=5", source=tracked, ordinal=1)
    assert len(chosen.job.inputs) == 1
    assert chosen.job.inputs[0].key == "out/model-3.pt"
    assert chosen.job.inputs[0].out is None
    original = (
        Input(name="parent-out-0", key="data", sha256="0" * 64, size_bytes=0),
        Input(name="parent-checkpoint.pt", key="more-data", sha256="1" * 64, size_bytes=0),
    )
    named = record.model_copy(
        update={
            "submission": record.launch.model_copy(
                update={"spec": record.launch.spec.model_copy(update={"inputs": original})}
            )
        }
    )
    for ordinal in (None, 1):
        again = continue_from(named, "updates=6", source=tracked, ordinal=ordinal)
        assert again.job.inputs[:2] == original
        assert len({i.name for i in again.job.inputs}) == len(again.job.inputs)
    monkeypatch.setattr(import_module("etude.launch.cli"), "default", lambda: scheduler)
    monkeypatch.setattr(import_module("etude.launch.client"), "default", lambda: scheduler)
    monkeypatch.setattr(
        "etude.launch.client.standing", lambda experiment: scheduler.standing(experiment)
    )
    monkeypatch.setattr(import_module("etude.launch.client"), "_client", lambda: scheduler)
    capsys.readouterr()
    assert (
        main(
            [
                "continue",
                "--run",
                parent,
                "--until",
                "updates=6",
                "--source",
                str(tracked),
            ]
        )
        == 0
    )
    queued = capsys.readouterr().out.split()[0]
    assert scheduler.record(queued).launch.spec.config == record.launch.spec.config
    assert scheduler.read(queued).phase == "queued"
    status = scheduler.wait(queued, every=0.05, timeout=30)[0]
    assert status.outcome == "succeeded", job_text(scheduler.logs(refresh=True, run=queued))
    assert authored(read(tracked, "recipe", queued).reached) == {"updates": 6}
    assert (tracked / queued / "out/state.json").read_text() == "6"
    assert (tracked / parent / "out/state.json").read_text() == "3"


def test_an_explicit_folder_checkpoint_continuation_names_every_member(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    scheduler = local(tmp_path)
    (parent,) = scheduler.queue(Job(command="train", max_hours=1, experiment="recipe"), "local")
    source = tmp_path / "track"
    _assign_parent(monkeypatch, scheduler.record(parent), source)
    with open_run(
        experiment="recipe",
        run=parent,
        clocks=[Clock(name="updates", kind="step", meaning="updates")],
        directory=source,
        strict=True,
    ) as run:

        def export(folder: Path) -> None:
            (folder / "policy").write_bytes(b"weights")
            (folder / "value").write_bytes(b"value weights")

        run.checkpoint(export, updates=2)
    # Imported runs retain the producer's namespace and source kind in a handoff.
    stored = DirectoryStorage(source)
    key = parent + "/run.json"
    original = RunRecord.model_validate_json(stored.get(key))
    imported = original.model_copy(update={"namespace": "archive", "source_kind": "learner"})
    stored.put(key, imported.model_dump_json().encode())
    counted = MeasuredStorage(stored)
    child = continue_from(scheduler.record(parent), "updates=3", source=counted, ordinal=1)
    handed = ParentRun.model_validate_json(child.job.environment[-1].value)
    assert handed.checkpoint is not None and handed.input is not None
    assert handed.parent == imported.source_key
    assert authored(handed.at) == {"updates": 2}
    assert {given.name for given in child.job.inputs} == {
        handed.input + "/" + name for name in ("checkpoint.json", "policy", "value")
    }
    assert counted.listings == 1
    assert not any("/out/" in key for key in counted.got)
