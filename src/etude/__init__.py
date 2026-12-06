"""The common author API, loaded from its defining modules on first use."""

from importlib import import_module
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from etude.checkpoints import CheckpointRecord, CheckpointRef
    from etude.errors import RetryRequested
    from etude.eval.match import environment
    from etude.eval.query import Estimate, compare, statsdb
    from etude.eval.records import (
        Benchmark,
        CheckpointPlayer,
        CheckpointSlot,
        Code,
        Composition,
        Environment,
        Match,
        RoundRobin,
        Scenario,
        Scenarios,
        Seat,
        Seating,
        checkpoint_player,
        compose,
        restore,
    )
    from etude.eval.result import Emit, Result, Tables
    from etude.jobs import (
        EvalJob,
        ExperimentState,
        TrainingJob,
        TrainingRunSummary,
        continue_from,
    )
    from etude.notebook import build_notebook, open_experiment, publish_notebook
    from etude.publish import publish_checkpoint
    from etude.reconciler.declarations import push_experiment
    from etude.records import PinnedArtifact, Record
    from etude.report import Report, Score
    from etude.spec import Resources, Until
    from etude.stopping import Stopped
    from etude.train.tracking import track

__all__ = (
    "Benchmark",
    "CheckpointPlayer",
    "CheckpointRecord",
    "CheckpointRef",
    "CheckpointSlot",
    "Code",
    "Composition",
    "Emit",
    "Environment",
    "Estimate",
    "EvalJob",
    "ExperimentState",
    "Match",
    "PinnedArtifact",
    "Record",
    "Report",
    "Resources",
    "Result",
    "RetryRequested",
    "RoundRobin",
    "Scenario",
    "Scenarios",
    "Score",
    "Seat",
    "Seating",
    "Stopped",
    "Tables",
    "TrainingJob",
    "TrainingRunSummary",
    "Until",
    "build_notebook",
    "checkpoint_player",
    "compare",
    "compose",
    "continue_from",
    "environment",
    "open_experiment",
    "publish_checkpoint",
    "publish_notebook",
    "push_experiment",
    "restore",
    "statsdb",
    "track",
)

_EXPORTS = {
    "Benchmark": "etude.eval.records",
    "CheckpointPlayer": "etude.eval.records",
    "CheckpointRecord": "etude.checkpoints",
    "CheckpointRef": "etude.checkpoints",
    "CheckpointSlot": "etude.eval.records",
    "Code": "etude.eval.records",
    "Composition": "etude.eval.records",
    "Emit": "etude.eval.result",
    "Environment": "etude.eval.records",
    "Estimate": "etude.eval.query",
    "EvalJob": "etude.jobs",
    "ExperimentState": "etude.jobs",
    "Match": "etude.eval.records",
    "PinnedArtifact": "etude.records",
    "Record": "etude.records",
    "Report": "etude.report",
    "Resources": "etude.spec",
    "Result": "etude.eval.result",
    "RetryRequested": "etude.errors",
    "RoundRobin": "etude.eval.records",
    "Scenario": "etude.eval.records",
    "Scenarios": "etude.eval.records",
    "Score": "etude.report",
    "Seat": "etude.eval.records",
    "Seating": "etude.eval.records",
    "Stopped": "etude.stopping",
    "Tables": "etude.eval.result",
    "TrainingJob": "etude.jobs",
    "TrainingRunSummary": "etude.jobs",
    "Until": "etude.spec",
    "build_notebook": "etude.notebook",
    "checkpoint_player": "etude.eval.records",
    "compare": "etude.eval.query",
    "compose": "etude.eval.records",
    "continue_from": "etude.jobs",
    "environment": "etude.eval.match",
    "open_experiment": "etude.notebook",
    "publish_checkpoint": "etude.publish",
    "publish_notebook": "etude.notebook",
    "push_experiment": "etude.reconciler.declarations",
    "restore": "etude.eval.records",
    "statsdb": "etude.eval.query",
    "track": "etude.train.tracking",
}


def __getattr__(name: str) -> object:
    if name not in _EXPORTS:
        # Typo suggestions only need difflib on a failed lookup.
        from difflib import get_close_matches  # noqa: PLC0415

        close = get_close_matches(name, __all__)
        hint = f"; did you mean {', '.join(close)}?" if close else ""
        raise AttributeError(f"module 'etude' has no attribute {name!r}{hint}")
    value: object = getattr(import_module(_EXPORTS[name]), name)
    globals()[name] = value
    return value
