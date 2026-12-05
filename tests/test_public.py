"""Pin supported defining-module imports independently of their declarations."""

import ast
import re
import subprocess
import sys
from pathlib import Path

from etude.report import Scorecard

ROOT = Path(__file__).resolve().parents[1]

# Changing support is a deliberate API decision, separate from adding a definition.
SURFACE: dict[str, tuple[str, ...]] = {
    "etude": tuple(
        "AdaptivePairing AdmissionReceipt Benchmark BradleyTerry CheckpointPlayer "
        "CheckpointRecord CheckpointRef CheckpointSlot Code Composition ContainerRuntime "
        "DrainResult Emit Entrant EntrantChannel EntrantFault EntrantMetadata "
        "EntrantRuntime EntrantUsage Environment Estimate EvalJob ExperimentState "
        "Ladder Leaderboard Match MatchOutcome MatchupCell PairingPolicy Panel "
        "PinnedArtifact Qualifying RatedPlayer RatingTable Record Report ResourceLimits "
        "Result RetryRequested RoundRobin RoundRobinPairing Scenario Scenarios Score "
        "Seat Seating Stopped Submission SubmissionStatus Tables TrainingJob "
        "TrainingRunSummary Until UvRuntime check_entrant checkpoint_player compare "
        "compose continue_from drain_ladder environment fit_bradley_terry open_entrants "
        "plan_ladder publish_checkpoint push_experiment push_run restore statsdb track".split()
    ),
    "etude.reconciler.declarations": ("push_experiment",),
    "etude.jobs": tuple(
        "TrainingJob EvalJob ExperimentState continue_from TrainingRunSummary "
        "EvalRunSummary Policy Checkpoints OutMembers".split()
    ),
    "etude.experiment": ("observe",),
    "etude.train.tracking": tuple("EtudeWarning TrainingRun seal_runs track".split()),
    "etude.train.records": ("Time",),
    "etude.train.read": tuple("read read_all RunData Points buckets Buckets lines".split()),
    "etude.checkpoints": tuple("CheckpointRef CheckpointRecord PolicyKey".split()),
    "etude.records": tuple("Record ArtifactRef Clock SourceKey".split()),
    "etude.storage": tuple(
        "default_root storage_from_uri Storage DirectoryStorage S3Storage ObjectVersion".split()
    ),
    "etude.stopping": ("Stopped",),
    "etude.errors": tuple("EtudeError LauncherError RetryRequested".split()),
    "etude.deadline": ("limit_time",),
    "etude.eval.records": tuple(
        "CheckpointPlayer Code PinnedArtifact UvRuntime ContainerRuntime EntrantRuntime "
        "EntrantMetadata Entrant ResourceLimits Qualifying Panel RoundRobinPairing "
        "AdaptivePairing PairingPolicy Ladder SubmissionStatus AdmissionReceipt Submission "
        "CheckpointSlot checkpoint_player Composition compose "
        "restore Benchmark RoundRobin Seating Seat Earlier Fraction At Final Aligned "
        "Match Environment Scenario Scenarios Player Rollup".split()
    ),
    "etude.eval.artifacts": tuple(
        "HfRef parse_hf_uri resolve_hf_url stage_artifact stage_artifacts".split()
    ),
    "etude.eval.sandbox": tuple(
        "EntrantUsage EntrantFault EntrantChannel "
        "build_container_command open_entrants serve_channel".split()
    ),
    "etude.eval.ladder": tuple(
        "MatchOutcome RatedPlayer MatchupCell RatingTable DrainResult "
        "fit_bradley_terry plan_ladder outcomes_from_db check_entrant drain_ladder".split()
    ),
    "etude.eval.match": ("environment",),
    "etude.eval.result": tuple("Tables Row Value Result Emit".split()),
    "etude.eval.tournament": tuple("evaluating scores ScorePoint Scores".split()),
    "etude.eval.query": tuple("statsdb read_blobs estimate compare Estimate Comparison".split()),
    "etude.report": tuple(
        "Report Include Score Matches Curve Matrix Scorecard Ranking Anchors "
        "BradleyTerry Leaderboard ML Crosstable "
        "Series Counters Flame Pace Elapsed Attempts".split()
    ),
    "etude.spec": tuple(
        "Job RunRequest Until Input Variable Runtime Preparation SmokeForm".split()
    ),
    "etude.launch.client": tuple(
        "queue launch quote status wait cancel logs fetch default usage standing limit limits".split()
    ),
    "etude.launch.records": tuple(
        "MachineTemplate OnDemand Provider Pool Storage Image GPU CPU Availability Offer Status "
        "Quote Diagnostic Machine MachineStatus RentalCost LogStream Standing ExperimentLimit".split()
    ),
    "etude.launch.database": tuple("Database inspect upgrade Schema Upgrade".split()),
    "etude.launch.provisioner.images": ("resolve_image",),
    "etude.launch.usage": tuple("Usage Transfer".split()),
    "etude.publish": ("publish_checkpoint",),
    "etude.recovery": ("push_run",),
}


def test_supported_names_are_locally_declared() -> None:
    declared_modules: set[str] = set()
    for path in (ROOT / "src/etude").rglob("*.py"):
        tree = ast.parse(path.read_text())
        declarations = [
            node.value
            for node in tree.body
            if isinstance(node, ast.Assign)
            and any(
                isinstance(target, ast.Name) and target.id == "__all__" for target in node.targets
            )
        ]
        if not declarations:
            continue
        module = ".".join(path.relative_to(ROOT / "src").with_suffix("").parts).removesuffix(
            ".__init__"
        )
        declared_modules.add(module)
        [declaration] = declarations
        assert isinstance(declaration, ast.Tuple), module
        assert ast.literal_eval(declaration) == SURFACE[module], module
        if module == "etude":
            exports = next(
                ast.literal_eval(node.value)
                for node in tree.body
                if isinstance(node, ast.Assign)
                and any(isinstance(t, ast.Name) and t.id == "_EXPORTS" for t in node.targets)
            )
            assert tuple(exports) == SURFACE[module]
            assert all(name in SURFACE[owner] for name, owner in exports.items())
            continue
        local: set[str] = set()
        for node in tree.body:
            if isinstance(node, (ast.FunctionDef, ast.ClassDef)):
                local.add(node.name)
            elif isinstance(node, ast.TypeAlias):
                local.add(node.name.id)
            elif isinstance(node, (ast.Assign, ast.AnnAssign)):
                targets = node.targets if isinstance(node, ast.Assign) else [node.target]
                local.update(target.id for target in targets if isinstance(target, ast.Name))
        assert set(SURFACE[module]) <= local, (module, set(SURFACE[module]) - local)
    assert declared_modules == set(SURFACE)


def test_supported_names_resolve() -> None:
    # Keep broad author imports out of pytest's process; startup checks must not
    # inherit this inventory's imports. Syntax and ownership are checked above.
    result = subprocess.run(
        [
            sys.executable,
            "-c",
            f"""
import importlib
import sys
import etude
assert {{name for name in sys.modules if name.startswith("etude")}} == {{"etude"}}
for name, owner in etude._EXPORTS.items():
    assert getattr(etude, name) is getattr(importlib.import_module(owner), name)
for module, names in {SURFACE!r}.items():
    loaded = importlib.import_module(module)
    assert loaded.__all__ == names, module
    for name in names:
        getattr(loaded, name)
""",
        ],
        cwd=ROOT,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.returncode == 0, result.stderr


def test_scorecard_fields() -> None:
    assert set(Scorecard.model_fields) == {"kind", "details", "title", "score", "matches"}


def _authored_imports(source: str) -> list[ast.ImportFrom]:
    # Parse statements rather than whole snippets: guides can contain ellipses,
    # top-level await and omitted bodies, and imports can span several lines.
    statements = re.findall(r"(?m)^ *from etude[\w.]* import (?:\([^)]*\)|[^\n]+)", source)
    return [
        node
        for statement in statements
        for node in ast.walk(ast.parse(statement.strip()))
        if isinstance(node, ast.ImportFrom)
    ]


def test_authored_examples_use_supported_imports() -> None:
    sources = [(path, path.read_text()) for path in (ROOT / "examples").glob("*.py")]
    for path in [
        ROOT / "README.md",
        *(ROOT / "docs").glob("*.md"),
        ROOT / "release/UNRELEASED.md",
        ROOT / "src/etude/guide.md",
    ]:
        text = path.read_text()
        for block in re.finditer(r"```python\n(.*?)```", text, re.DOTALL):
            if text[: block.start()].rstrip().endswith("<!-- implementation-reference -->"):
                continue
            sources.append((path, block[1]))
    for path, source in sources:
        if re.search(r"^import etude$", source, re.MULTILINE):
            names = {
                node.attr
                for node in ast.walk(ast.parse(source))
                if isinstance(node, ast.Attribute)
                and isinstance(node.value, ast.Name)
                and node.value.id == "etude"
            }
            assert names <= set(SURFACE["etude"]), (path, names - set(SURFACE["etude"]))
        for node in _authored_imports(source):
            assert node.module in SURFACE, (path, node.module)
            assert {alias.name for alias in node.names} <= set(SURFACE[node.module]), (
                path,
                node.module,
            )
