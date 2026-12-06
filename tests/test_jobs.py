"""Typed jobs end to end: Etude decides the command, and the function gets its typed config."""

from __future__ import annotations

import hashlib
import importlib
import json
import subprocess
import sys
import sysconfig
from decimal import Decimal
from pathlib import Path

import pytest

from etude.cache import Content
from etude.checkpoints import CheckpointRecord
from etude.cli import main
from etude.errors import LauncherError
from etude.eval.match import environment
from etude.eval.query import statsdb
from etude.eval.records import Benchmark, CheckpointSlot, Code, Match, RoundRobin, checkpoint_player
from etude.eval.result import Tables
from etude.experiment import observe
from etude.jobs import (
    EvalJob,
    EvalRunSummary,
    ExperimentState,
    JobOptions,
    TrainingJob,
    checkpoint_inputs,
    evaluation_group,
)
from etude.launch import client
from etude.launch.smoke import tiny
from etude.reconciler.declarations import read_training_jobs
from etude.records import ArtifactRef
from etude.spec import (
    Input,
    Job,
    Preparation,
    Resources,
    Runtime,
    SmokeForm,
    Until,
    Variable,
    job_id,
)
from etude.storage import DirectoryStorage
from etude.train.read import read
from tests.eval.arithmetic import checkpoint
from tests.eval.games import play
from tests.experiments import authored
from tests.launch.counting import job_text
from tests.launch.fake import submit
from tests.launch.tasks import Command, train_command
from tests.launch.test_runpod_machines import cloud
from tests.served import Served
from tests.train.tracking import open_run


def test_eval_run_summary_keeps_its_published_match_field() -> None:
    summary = EvalRunSummary("trial", "running", ("one", "two"), "running")
    assert summary.matches == ("one", "two")
    assert summary.file_state == "running"
    assert summary == EvalRunSummary(
        name="trial", state="running", matches=("one", "two"), file_state="running"
    )


def test_short_eval_job_names_the_benchmark_when_it_knows_the_experiment() -> None:
    unnamed = EvalJob(play=play, vs=Code(name="fair"), games=1, repo=None)
    assert unnamed.tournament is None
    assert unnamed.recorded("experiment").tournament.name == "experiment"
    (lowered,) = evaluation_group(unnamed.plain()).evaluations
    assert isinstance(lowered.definition, Benchmark)
    assert lowered.definition.name == "games"
    assert [seating.name for seating in lowered.definition.seatings] == ["fair"]
    named = EvalJob(play=play, vs=Code(name="fair"), games=1, name="comparison")
    assert isinstance(named.tournament, Benchmark)
    assert named.recorded("experiment").tournament.name == "comparison"
    assert named.tournament.environment == environment(play)


def test_short_eval_job_sets_process_variables_and_names_self_play() -> None:
    state = ExperimentState(experiment="coin")
    variables = (Variable(name="SEAT_RULES", value="second"),)
    authored = EvalJob(play=play, vs=CheckpointSlot(), games=2, environment=variables, repo=None)
    assert authored.environment == variables
    lowered = authored.lower(state)
    (spec,) = evaluation_group(lowered).evaluations
    benchmark = spec.definition
    assert isinstance(benchmark, Benchmark)
    assert benchmark.environment == environment("tests.eval.games")
    (seating,) = benchmark.seatings
    assert seating.name == "self"
    model = checkpoint("model")
    matches = seating.matches(model.checkpoint)
    assert [tuple(player.key for player in match.players) for match in matches] == [
        (model.key, model.key),
        (model.key, model.key),
    ]
    assert lowered.environment == variables


def test_explicit_eval_job_sets_game_environment_on_the_benchmark() -> None:
    state = ExperimentState(experiment="coin")
    short = EvalJob(play=play, vs=CheckpointSlot(), games=1)
    default = short.recorded("duel").tournament
    assert isinstance(default, Benchmark)
    given = environment("duel", files=(Path(__file__),), config={"rules": "second"})
    benchmark = default.model_copy(update={"environment": given})
    variables = (Variable(name="SEAT_RULES", value="second"),)
    for process_variables in (None, variables):
        job = EvalJob(
            play=play,
            tournament=benchmark,
            environment=process_variables,
            config=None,
            base_seed=None,
            games=None,
            name=None,
            vs=None,
            repo=None,
        )
        lowered = job.lower(state)
        (spec,) = evaluation_group(lowered).evaluations
        assert spec.definition.environment == given
        assert lowered.environment == (process_variables or ())
    with pytest.raises(LauncherError, match="tournament= already sets the name and seatings"):
        EvalJob(play=play, tournament=benchmark, base_seed=0)

    for form in ({"vs": CheckpointSlot(), "games": 1}, {"tournament": benchmark}):
        with pytest.raises(LauncherError, match="environment= sets process variables") as refused:
            EvalJob.model_validate({"play": play, "environment": given, **form})
        assert refused.value.fix is not None and "Benchmark(environment=...)" in refused.value.fix


TRAIN = """
from pydantic import BaseModel


class TrainConfig(BaseModel):
    lr: float
    layers: tuple[int, ...] = (64, 64)


class OtherConfig(BaseModel):
    lr: float = 1.0


def train(config: TrainConfig) -> None:
    print(f"{type(config).__name__} lr={config.lr} layers={config.layers}")
"""

JOB = """
from etude.jobs import TrainingJob
from etude.spec import Job, Runtime

from {module} import OtherConfig, TrainConfig, train


def training_jobs(python: str) -> Job:
    return TrainingJob(name="base", train=train, config={config}, max_hours=0.1, runtime=Runtime(python=python))
"""

PLAY = """
import json
from pathlib import Path

from etude.eval.result import Tables
from etude.eval.records import CheckpointSlot, Match, CheckpointPlayer, checkpoint_player


def weights(checkpoint: Path) -> bytes:
    if checkpoint.is_dir():
        files = json.loads((checkpoint / "checkpoint.json").read_text())["files"]
        checkpoint = checkpoint / files["policy"]
    return checkpoint.read_bytes()


def play(match: Match) -> Tables:
    # A model's checkpoint is on this machine; the row says how big its weights are.
    sizes = [
        len(weights(seated.checkpoint.path)) if isinstance(seated, CheckpointPlayer) else 0
        for seated in match.players
    ]
    return {"plays": [{"game": 0, "seat": seat, "bytes": size} for seat, size in enumerate(sizes)]}
"""


@pytest.fixture
def job_python(tmp_path: Path) -> str:
    """A job environment of its own that can import Etude and its test dependencies."""
    directory = tmp_path / "job-env"
    subprocess.run(
        ["uv", "venv", "--offline", "--python", sys.executable, str(directory)],
        check=True,
        capture_output=True,
    )
    (site,) = directory.glob("lib/python*/site-packages")
    (site / "client.pth").write_text(
        f"import site; site.addsitedir({sysconfig.get_paths()['purelib']!r})\n"
    )
    return str(directory / "bin" / "python")


def checkout(folder: Path, files: dict[str, str]) -> Path:
    for name, text in files.items():
        (folder / name).parent.mkdir(parents=True, exist_ok=True)
        (folder / name).write_text(text)
    for command in (
        ["init", "-q"],
        ["add", "."],
        ["-c", "user.name=t", "-c", "user.email=t@example.invalid", "commit", "-qm", "work"],
    ):
        subprocess.run(["git", "-C", str(folder), *command], check=True)
    return folder


@pytest.fixture(autouse=True)
def _restore_imports(monkeypatch: pytest.MonkeyPatch) -> None:
    # Job files put their folder on the import path; each test keeps its own.
    monkeypatch.setattr(sys, "path", list(sys.path))


def test_a_training_job_calls_its_function_with_its_typed_config(
    tmp_path: Path, job_python: str, joined_pool: Served
) -> None:
    # The experiment file sits beside its training code, below the checkout's root.
    repo = checkout(
        tmp_path / "lab",
        {
            "experiments/lab_train.py": TRAIN,
            "experiments/job.py": JOB.format(module="lab_train", config="TrainConfig(lr=0.25)"),
        },
    )
    (run,) = read_training_jobs(repo / "experiments" / "job.py", ["--python", job_python])
    assert run.job.repo == str(repo)
    (launched,) = client.launch(run)
    (status,) = client.wait(launched, every=0.05, timeout=60)
    text = job_text(client.logs(run=launched))
    assert status.outcome == "succeeded", text
    # The tuple crossed as JSON and arrived as the function's own type again.
    assert "TrainConfig lr=0.25 layers=(64, 64)" in text


@pytest.mark.parametrize("experiment", [None, "existing-study"])
def test_a_plain_training_file_supplies_the_recipes_experiment(
    tmp_path: Path,
    job_python: str,
    monkeypatch: pytest.MonkeyPatch,
    experiment: str | None,
    joined_pool: Served,
) -> None:
    module = "plain_" + (experiment or "unnamed").replace("-", "_")
    repo = checkout(
        tmp_path / "lab",
        {
            f"{module}.py": """
from pydantic import BaseModel
from etude.records import Clock
from etude.train.tracking import track

class Config(BaseModel):
    value: int = 7

def train(config: Config) -> None:
    with track(clocks=[Clock(name='updates', kind='step', meaning='optimizer updates')], strict=True) as run:
        saved = run.out / "final.txt"
        saved.write_text(str(config.value))
        run.log({"value": config.value}, updates=1)
        run.checkpoint(saved, updates=1)
""",
            "plain.py": f"""
from etude.jobs import TrainingJob
from etude.spec import Job, Runtime
from {module} import Config, train

def training_jobs(python: str) -> Job:
    job = TrainingJob(name="base", train=train, config=Config(), max_hours=0.01, max_attempts=1,
                   runtime=Runtime(python=python))
    return job.model_copy(update={{"experiment": {experiment!r}}})
""",
        },
    )
    assert main(["launch", str(repo / "plain.py"), "--python", job_python]) == 0
    (record,) = joined_pool.scheduler.runs()
    (status,) = client.wait(record.id, every=0.05, timeout=30)
    assert status.outcome == "succeeded", job_text(client.logs(run=record.id))
    assert record.launch.spec.experiment == "plain"
    assert len(joined_pool.scheduler.attempts(record.id)) == 1
    tracked = tmp_path / "machine" / "track"
    data = read(tracked, "plain", record.id)
    assert authored(data.reached) == {"updates": 1}
    assert len(data.checkpoints) == 1
    assert (tracked / record.id / "out/final.txt").read_text() == "7"


def test_a_launch_names_trained_runs_whose_checkpoints_stay_on_a_storageless_pool(
    tmp_path: Path,
    job_python: str,
    capsys: pytest.CaptureFixture[str],
    joined_pool: Served,
) -> None:
    repo = checkout(
        tmp_path / "lab",
        {
            "kept_train.py": """
from pydantic import BaseModel
from etude.records import Clock
from etude.train.tracking import track

class Config(BaseModel):
    value: int = 7

def train(config: Config) -> None:
    with track(clocks=[Clock(name='updates', kind='step', meaning='optimizer updates')], strict=True) as run:
        saved = run.out / "final.txt"
        saved.write_text(str(config.value))
        run.checkpoint(saved, updates=1)
""",
            "kept.py": """
from etude.eval.records import Code
from etude.jobs import EvalJob, ExperimentState, TrainingJob
from etude.spec import Runtime
from kept_train import Config, train
from tests.eval.games import play

def training_jobs(python: str) -> TrainingJob[Config]:
    return TrainingJob(name="base", train=train, config=Config(), max_hours=0.01, max_attempts=1,
                       runtime=Runtime(python=python))

def eval_jobs(state: ExperimentState) -> EvalJob:
    return EvalJob(play=play, checkpoints=state.checkpoints, vs=Code(name="fair"), games=1,
                   max_hours=0.01)
""",
        },
    )
    file = str(repo / "kept.py")
    assert main(["launch", file, "--python", job_python, "--source", str(tmp_path / "laptop")]) == 0
    (record,) = joined_pool.scheduler.runs()
    (status,) = client.wait(record.id, every=0.05, timeout=30)
    assert status.outcome == "succeeded", job_text(client.logs(run=record.id))
    capsys.readouterr()
    # The checkpoint stayed on the host: the laptop says why it evaluates nothing.
    assert main(["launch", file, "--python", job_python, "--source", str(tmp_path / "laptop")]) == 0
    said = capsys.readouterr().out
    assert f"{record.id} ended without records in this source" in said
    assert "eval kept: nothing to play" in said


@pytest.mark.filterwarnings("ignore:Pydantic serializer warnings")
@pytest.mark.parametrize(
    ("config", "refusal"),
    [
        ("OtherConfig()", "train takes a TrainConfig config, not OtherConfig"),
        ('TrainConfig.model_construct(lr="fast")', "would not validate on the machine"),
        ("TrainConfig(lr=1), smoke=OtherConfig()", "train takes a TrainConfig config, not Other"),
    ],
)
def test_a_config_the_function_cannot_take_is_refused_before_anything_launches(
    tmp_path: Path, config: str, refusal: str
) -> None:
    module = f"refused_{len(config)}"
    repo = checkout(
        tmp_path / "lab",
        {f"{module}.py": TRAIN, "job.py": JOB.format(module=module, config=config)},
    )
    with pytest.raises(LauncherError, match=refusal):
        read_training_jobs(repo / "job.py", ["--python", "python3.12"])


def test_a_training_jobs_smoke_form_is_its_smoke_config(tmp_path: Path) -> None:
    config = "TrainConfig(lr=0.25), smoke=TrainConfig(lr=0.5, layers=(8,))"
    repo = checkout(
        tmp_path / "lab",
        {"tiny_train.py": TRAIN, "job.py": JOB.format(module="tiny_train", config=config)},
    )
    (run,) = read_training_jobs(repo / "job.py", ["--python", "python3.12"])
    small = tiny(run.job)
    assert small is not None and small.smoke is None
    assert (small.command, small.config) == (run.job.command, '{"lr":0.5,"layers":[8]}')
    # The smoke form is not part of what makes the job itself.
    assert job_id(run.job) == job_id(run.job.model_copy(update={"smoke": None}))


def test_a_target_is_read_once_and_one_job_has_one_id_however_it_is_written() -> None:
    # Written as text, as an experiment file does.
    written = Job.model_validate({"command": "train", "max_hours": 1, "until": "steps=26000.0"})
    assert written.until == Until(clock="steps", value=26000)
    assert str(written.until) == "steps=26000" and written.model_dump()["until"] == "steps=26000"
    whole = Job(command="train", max_hours=1, until=Until.parse("steps=26000"))
    assert job_id(written) == job_id(whole)
    smoked = written.model_copy(update={"smoke": SmokeForm(until=Until.parse("steps=2"))})
    small = tiny(smoked)
    assert small is not None and small.until == Until(clock="steps", value=2)
    with pytest.raises(LauncherError, match="not a target"):
        Until.parse("steps")


def test_a_job_file_names_its_own_top_level_function(tmp_path: Path) -> None:
    repo = checkout(
        tmp_path / "lab",
        {
            "job.py": TRAIN
            + r"""
from etude.jobs import TrainingJob


def training_jobs() -> object:
"""
            + "    return TrainingJob(name='base', train=train, config=TrainConfig(lr=1), max_hours=0.1)\n"
        },
    )
    (request,) = read_training_jobs(repo / "job.py")
    assert "--function job:train" in request.job.command
    assert request.job.repo == str(repo)


UNPACKAGED = '[project]\nname = "lab"\nversion = "0"\ndependencies = []\n'
PACKAGED = (
    UNPACKAGED + '[build-system]\nrequires = ["hatchling"]\nbuild-backend = "hatchling.build"\n'
)
TYPED = """
from etude.jobs import TrainingJob

from {module} import TrainConfig, train


def training_jobs() -> object:
    return TrainingJob(name="base", train=train, config=TrainConfig(lr=1), max_hours=0.1{options})
"""


@pytest.mark.parametrize(
    ("project", "options", "derived"),
    [
        (UNPACKAGED, "", True),
        (PACKAGED, "", False),  # building the project needs more than its lock
        (UNPACKAGED, ", prepare=None", False),  # an explicit None opts out
    ],
)
def test_an_unpackaged_uv_project_prepares_its_environment_once_per_lock(
    tmp_path: Path, project: str, options: str, derived: bool
) -> None:
    module = f"uv_lab_{tmp_path.name}".replace("-", "_")  # each checkout's own import
    repo = checkout(
        tmp_path / "lab",
        {
            "pyproject.toml": project,
            "uv.lock": "version = 1\n",
            ".python-version": "3.12\n",
            f"{module}.py": TRAIN,
            "job.py": TYPED.format(module=module, options=options),
        },
    )
    (run,) = read_training_jobs(repo / "job.py")
    prepare = run.job.prepare
    if derived:
        assert prepare is not None
        assert prepare.paths == ("pyproject.toml", "uv.lock", ".python-version")
        assert prepare.python == ".venv/bin/python"
        assert run.job.command.startswith('"$ETUDE_PYTHON" -m etude.call')
    else:
        assert prepare is None and run.job.command.startswith("uv run python -m etude.call")


def test_typed_jobs_take_every_job_field_but_what_they_derive() -> None:
    # The experiment is the launched file's, or an evaluation's own `experiment`; a
    # training job's smoke form is its `smoke` config, and an evaluation's is Etude's.
    derived = {"command", "config", "experiment", "smoke"}
    assert set(JobOptions.__annotations__) == set(Job.model_fields) - derived


@pytest.mark.parametrize("form", ["input", "file", "folder"])
def test_an_evaluation_job_holds_a_benchmark_for_the_checkpoint_it_is_given(
    tmp_path: Path, job_python: str, monkeypatch: pytest.MonkeyPatch, form: str
) -> None:
    repo = checkout(
        tmp_path / "arena",
        {
            f"arena_duel_{form}.py": """from pydantic import BaseModel
from etude.eval.match import environment
from etude.eval.records import CheckpointSlot, Benchmark, Code, Seating, checkpoint_player
"""
            + PLAY
            + """
class ArenaConfig(BaseModel):
    games: int = 2

def arena(config: ArenaConfig) -> Benchmark:
    return Benchmark(name="anchors", environment=environment("duel"), seatings=(
        Seating(name="model vs fixed", players=(CheckpointSlot(), Code(name="fixed")),
                configs=({"deal": 1}, {"deal": 2}), games=config.games),))
"""
        },
    )
    monkeypatch.syspath_prepend(str(repo))
    duel = importlib.import_module(f"arena_duel_{form}")
    c = cloud(tmp_path)
    weights = b"weights at updates 100\n"
    key = "etude/t/ppo-1/checkpoints/updates-100"
    members = (
        {
            "checkpoint.json": json.dumps({"files": {"policy": "policy.pt"}}).encode(),
            "policy.pt": weights,
        }
        if form == "folder"
        else {"": weights}
    )
    for name, body in members.items():
        c.storage.objects[key + ("/" + name if name else "")] = body
    legacy = Input(
        name="updates-100",
        key="checkpoints/updates-100",
        sha256=hashlib.sha256(weights).hexdigest(),
        size_bytes=len(weights),
        run="ppo-1",
    )
    record = CheckpointRecord(
        run="ppo-1",
        ordinal=1,
        at={"updates": 100},
        file="checkpoints/updates-100",
        artifact=ArtifactRef(
            uri="s3://bucket/" + key,
            sha256=legacy.sha256,
            size_bytes=legacy.size_bytes,
            members={
                name: Content(sha256=hashlib.sha256(body).hexdigest(), size_bytes=len(body))
                for name, body in members.items()
            }
            if form == "folder"
            else {},
        ),
    )
    given = legacy if form == "input" else record
    job = EvalJob(
        tournament=duel.arena(duel.ArenaConfig()),
        play=duel.play,
        checkpoint=given,
        max_hours=0.1,
        max_usd=Decimal(1),
        max_attempts=1,
        runtime=Runtime(python=job_python),
    )
    executable = job.lower(ExperimentState(experiment="ppo"))
    assert len(job.plain().inputs) == len(members)
    assert {each.key for each in job.plain().inputs} == {
        "checkpoints/updates-100" + ("/" + name if name else "") for name in members
    }
    (run,) = submit(c.scheduler, executable, rent="l4", place=True)
    (status,) = c.scheduler.wait(run, every=0.05, timeout=60)
    assert status.outcome == "succeeded", job_text(c.scheduler.logs(refresh=True, run=run))
    assert c.provider.creates == 1
    reads = [k for m, k in c.storage.asked if m == "GET" and k.startswith(key)]
    assert len(reads) == len(members)  # each member arrives once; playing reads local files

    # The eval run is the launched run, delivered to the bucket like any other.
    folder = f"etude/t/{run}/"
    delivered = tmp_path / "delivered"
    for key, body in c.storage.objects.items():
        if key.startswith(folder):
            (delivered / run / key.removeprefix(folder)).parent.mkdir(parents=True, exist_ok=True)
            (delivered / run / key.removeprefix(folder)).write_bytes(body)
    db = statsdb("ppo", delivered)
    assert db.sql("select distinct checkpoint from players where kind = 'model'").fetchall() == [
        ("ppo/" + record.key,)
    ]
    assert (
        db.sql(
            "select a.name, p.bytes from plays p join seats s using (run, match, seat)"
            " join players a using (player) where p.seat = 0"
        ).fetchall()
        == [("updates-100", len(weights))] * 2
    )


def test_an_evaluation_holds_what_its_tournament_takes() -> None:
    def noop(match: Match) -> Tables:
        return {}

    progress = Benchmark(name="anchors", environment=environment("duel"))
    entrant = Code(name="fixed", source=[Path(__file__)])
    with pytest.raises(LauncherError, match="a benchmark takes checkpoints"):
        EvalJob(
            tournament=progress,
            play=noop,
            enter=[entrant],
            max_hours=0.1,
            repo=None,
        )
    weights = Input(name="w", key="w", sha256="0" * 64, size_bytes=1)
    local = EvalJob(tournament=progress, play=noop, checkpoint=weights, repo=None)
    assert local.max_hours is None
    with pytest.raises(
        LauncherError, match="needs max_hours: the most hours it may hold a machine"
    ) as missing:
        local.require_hours()
    assert missing.value.fix == "max_hours=1"
    league: RoundRobin = RoundRobin(
        name="league", environment=environment("duel"), configs=({},), games=1
    )
    with pytest.raises(LauncherError, match="give it entrants"):
        EvalJob(tournament=league, play=noop, max_hours=0.1, repo=None)


def test_the_job_command_starts_by_importing_no_other_part_of_etude() -> None:
    loaded = subprocess.run(
        [
            sys.executable,
            "-c",
            "import sys, etude.call; print(sorted(m for m in sys.modules if m.startswith('etude')))",
        ],
        check=True,
        capture_output=True,
        text=True,
    ).stdout
    assert loaded.strip() == "['etude', 'etude.call', 'etude.errors']"


def test_job_seeds_expand_to_named_requests_without_changing_job_identity(tmp_path: Path) -> None:
    file = tmp_path / "job.py"
    file.write_text(
        r"""from etude.jobs import TrainingJob
from tests.launch.tasks import Command, RUNTIME, train_command
from etude.spec import Job
def training_jobs():
    return TrainingJob(train=train_command, runtime=RUNTIME, config=Command(command="true"), max_hours=1, name="baseline", seeds=(0, 7), repo=None)
"""
    )
    requests = read_training_jobs(file, experiment="chosen")
    assert [(run.id, run.seed, run.job.experiment) for run in requests] == [
        ("chosen/baseline@0", 0, "chosen"),
        ("chosen/baseline@7", 7, "chosen"),
    ]
    first = requests[0].job
    assert [(run.id, run.seed) for run in first.runs()] == [
        ("chosen/baseline@0", 0),
        ("chosen/baseline@7", 7),
    ]
    assert [(run.id, run.seed, run.params) for run in first.runs(42, params={"width": 64})] == [
        (None, 42, {"width": 64})  # a given seed is named at admission, so it can repeat
    ]
    assert job_id(first) == job_id(first.model_copy(update={"seeds": (42,)}))
    file.write_text(
        r"""from etude.jobs import TrainingJob
from tests.launch.tasks import Command, RUNTIME, train_command
from etude.spec import Job
def training_jobs():
    return [TrainingJob(train=train_command, runtime=RUNTIME, config=Command(command="true"), max_hours=1, name="first", repo=None), TrainingJob(train=train_command, runtime=RUNTIME, config=Command(command="true"), max_hours=1, name="other", repo=None)]
"""
    )
    assert [run.id for run in read_training_jobs(file)] == ["job/first@0", "job/other@0"]


def test_one_allocation_owns_many_writers_without_changing_its_limits(
    tmp_path: Path, job_python: str, monkeypatch: pytest.MonkeyPatch, joined_pool: Served
) -> None:
    source = (
        """from etude.records import Clock
from etude.train.tracking import track
"""
        + TRAIN
        + '\ndef write(config: TrainConfig) -> None:\n    clocks = [Clock(name="updates", kind="step", meaning="optimizer updates")]\n    with track(clocks=clocks) as run:\n        run.log({"loss": 10}, updates=1)\n        run.log({"loss": 20}, updates=2)\n        run.log({"loss": 30}, updates=3)\n    with track(clocks=clocks) as run:\n        run.log({"loss": 200}, updates=2)\n        run.log({"loss": 300}, updates=3)\n    with track(clocks=clocks):\n        pass\n'
    )
    repo = checkout(tmp_path / "writers", {"allocation_writers.py": source})
    monkeypatch.syspath_prepend(str(repo))
    author = importlib.import_module("allocation_writers")
    job = TrainingJob(
        name="base",
        train=author.write,
        config=author.TrainConfig(lr=0.1),
        max_hours=0.01,
        max_attempts=1,
        runtime=Runtime(python=job_python),
    )
    (run,) = client.launch(job.model_copy(update={"experiment": "pilot"}))
    (status,) = client.wait(run, every=0.05, timeout=30)
    assert (status.outcome, status.attempts, status.usd) == ("succeeded", 1, Decimal(0)), str(
        client.logs(run=run)
    )
    (attempt,) = joined_pool.scheduler.attempts(run)
    assert len(attempt.writers) == 3
    assert len({writer.writer for writer in attempt.writers}) == 3
    assert {writer.attempt for writer in attempt.writers} == {attempt.id}
    assert {writer.run for writer in attempt.writers} == {run}
    data = read(tmp_path / "machine" / "track", "pilot", run.removeprefix("pilot/"))
    points = data.points("loss", "updates")
    assert list(points.x) == [1, 2, 3]
    assert list(points.y) == [10, 200, 300]
    assert [bool(writer.resumed_at) for writer in data.writers] == [True, True, False]


@pytest.mark.parametrize("declared", [False, True])
def test_a_seated_artifact_keeps_its_experiment_when_a_local_run_has_the_same_name(
    tmp_path: Path,
    declared: bool,
) -> None:
    source = DirectoryStorage(tmp_path)
    for experiment, body in (("producer", b"earlier weights"), ("review", b"local weights")):
        with open_run(
            experiment=experiment, run="base@0", directory=tmp_path, clocks=["updates"], strict=True
        ) as run:
            path = run.out / "weights.pt"
            path.write_bytes(body)
            run.checkpoint(path, updates=1)
    checkpoint = observe(source, "producer").runs[0].final
    assert checkpoint is not None
    state = observe(source, "review")
    assert state.checkpoint(checkpoint.key) is None
    match = Match(players=(checkpoint_player(checkpoint.ref), Code(name="fixed")), games=1)
    saved = checkpoint_inputs([match], state, [checkpoint] if declared else [])
    assert saved[checkpoint.key].artifact == checkpoint.artifact


def test_typed_jobs_declare_uv_extras(tmp_path: Path) -> None:
    module = f"extras_{tmp_path.name}".replace("-", "_")
    repo = checkout(
        tmp_path / "lab",
        {
            "pyproject.toml": UNPACKAGED,
            "uv.lock": "version = 1\n",
            f"{module}.py": TRAIN,
            "job.py": TYPED.format(module=module, options=", extras=('eval',)"),
        },
    )
    (run,) = read_training_jobs(repo / "job.py")
    assert run.job.prepare is not None
    assert "--extra eval" in run.job.prepare.command
    assert '"$ETUDE_PYTHON" -m etude.call' in run.job.command
    evaluation = EvalJob(
        tournament=Benchmark(name="b", environment=environment("duel")),
        play=play,
        max_hours=1,
        repo=str(repo),
        extras=("eval",),
    ).plain()
    assert evaluation.prepare is not None
    assert "--extra eval" in evaluation.prepare.command
    other = EvalJob(
        tournament=Benchmark(name="b", environment=environment("duel")),
        play=play,
        max_hours=1,
        repo=str(repo),
        extras=("train",),
    ).plain()
    assert job_id(other) != job_id(evaluation)
    packaged = TrainingJob(
        name="b",
        train=train_command,
        config=Command(command="true"),
        max_hours=1,
        repo=None,
        extras=("eval",),
    ).plain()
    assert packaged.command.startswith("uv run --extra eval python -m etude.call")


def test_typed_jobs_refuse_extras_a_named_preparation_would_drop() -> None:
    prepared = Preparation(command="make env", paths=("pyproject.toml",), python=".venv/bin/python")
    with pytest.raises(LauncherError, match="extras= is not used when prepare="):
        TrainingJob(
            name="base",
            train=train_command,
            config=Command(command="true"),
            max_hours=1,
            prepare=prepared,
            extras=("eval",),
        )
    with pytest.raises(LauncherError, match="extras= is not used when prepare="):
        EvalJob(
            tournament=Benchmark(name="b", environment=environment("duel")),
            play=play,
            max_hours=1,
            prepare=prepared,
            extras=("eval",),
        )


@pytest.mark.parametrize("command", ["", "true"])
def test_typed_jobs_refuse_command_overrides(command: str) -> None:
    with pytest.raises(LauncherError, match="typed jobs derive command"):
        TrainingJob(
            name="base",
            train=train_command,
            config=Command(command="true"),
            max_hours=1,
            command=command,
        )
    with pytest.raises(LauncherError, match="typed jobs derive command"):
        EvalJob(  # type: ignore[call-arg]  # Exercise the runtime diagnostic for command=.
            tournament=Benchmark(name="b", environment=environment("duel")),
            play=play,
            max_hours=1,
            command=command,
        )


def test_training_resources_lower_and_round_trip_without_changing_job_identity() -> None:
    request = Resources(vram_gb=10, vcpus=3)
    authored = TrainingJob(
        name="student",
        train=train_command,
        config=Command(command="true"),
        repo=None,
        resources=request,
    )
    lowered = authored.plain()
    assert lowered.resources == request
    assert Job.model_validate_json(lowered.model_dump_json()) == lowered
    historical = Job.model_validate_json(lowered.model_dump_json(exclude={"resources"}))
    assert historical.resources is None
    assert job_id(lowered) == job_id(historical)


def test_training_job_lowers_named_parents_and_rejects_collisions() -> None:
    base = checkpoint("base").checkpoint
    teacher = checkpoint("teacher").checkpoint
    job = TrainingJob(
        name="student",
        train=train_command,
        config=Command(command="true"),
        max_hours=1,
        repo=None,
        start=base,
        parents={"teacher": teacher},
    ).plain()
    variables = {item.name: item.value for item in job.environment}
    assert variables["ETUDE_START"] == base.key
    assert json.loads(variables["ETUDE_PARENTS"]) == {"teacher": teacher.key}
    assert {item.name for item in job.inputs} == {"start", "teacher"}

    with pytest.raises(LauncherError, match="pass start= or parents"):
        TrainingJob(
            name="dup",
            train=train_command,
            config=Command(command="true"),
            max_hours=1,
            repo=None,
            start=base,
            parents={"start": teacher},
        ).plain()

    with pytest.raises(LauncherError, match="collides with inputs="):
        TrainingJob(
            name="clash",
            train=train_command,
            config=Command(command="true"),
            max_hours=1,
            repo=None,
            parents={"teacher": teacher},
            inputs=(
                Input(
                    name="teacher",
                    key="checkpoints/teacher.bin",
                    uri=teacher.artifact.uri,
                    sha256="a" * 64,
                    size_bytes=1,
                ),
            ),
        ).plain()

    with pytest.raises(LauncherError, match="invalid parent role"):
        TrainingJob(
            name="bad",
            train=train_command,
            config=Command(command="true"),
            max_hours=1,
            repo=None,
            parents={"bad/role": teacher},
        ).plain()
