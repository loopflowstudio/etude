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
    from etude.reconciler.declarations import push_experiment
    from etude.reconciler.inline import Arena, Experiment, MatchScore
    from etude.records import Record
    from etude.recovery import push_run
    from etude.report import Report, Score
    from etude.spec import Until
    from etude.stopping import Stopped
    from etude.train.tracking import track

__all__ = (
    "Arena",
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
    "Experiment",
    "ExperimentState",
    "Match",
    "MatchScore",
    "Record",
    "Report",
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
    "checkpoint_player",
    "compare",
    "compose",
    "continue_from",
    "environment",
    "push_experiment",
    "push_run",
    "restore",
    "statsdb",
    "track",
)

_EXPORTS = {
    "Arena": "etude.reconciler.inline",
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
    "Experiment": "etude.reconciler.inline",
    "ExperimentState": "etude.jobs",
    "Match": "etude.eval.records",
    "MatchScore": "etude.reconciler.inline",
    "Record": "etude.records",
    "Report": "etude.report",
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
    "checkpoint_player": "etude.eval.records",
    "compare": "etude.eval.query",
    "compose": "etude.eval.records",
    "continue_from": "etude.jobs",
    "environment": "etude.eval.match",
    "push_experiment": "etude.reconciler.declarations",
    "push_run": "etude.recovery",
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
