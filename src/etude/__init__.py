"""The common author API, loaded from its defining modules on first use."""

from importlib import import_module
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from etude.checkpoints import CheckpointRecord as CheckpointRecord
    from etude.checkpoints import CheckpointRef as CheckpointRef
    from etude.controller.inline import Arena as Arena
    from etude.controller.inline import Experiment as Experiment
    from etude.controller.inline import MatchScore as MatchScore
    from etude.errors import RetryRequested as RetryRequested
    from etude.eval.agents import Forward as Forward
    from etude.eval.agents import ForwardError as ForwardError
    from etude.eval.agents import ModelForward as ModelForward
    from etude.eval.game import MatchStream as MatchStream
    from etude.eval.match import environment as environment
    from etude.eval.query import Estimate as Estimate
    from etude.eval.query import compare as compare
    from etude.eval.query import statsdb as statsdb
    from etude.eval.records import Benchmark as Benchmark
    from etude.eval.records import CheckpointPlayer as CheckpointPlayer
    from etude.eval.records import CheckpointSlot as CheckpointSlot
    from etude.eval.records import Code as Code
    from etude.eval.records import Composition as Composition
    from etude.eval.records import Environment as Environment
    from etude.eval.records import Match as Match
    from etude.eval.records import RoundRobin as RoundRobin
    from etude.eval.records import Seat as Seat
    from etude.eval.records import Seating as Seating
    from etude.eval.records import checkpoint_player as checkpoint_player
    from etude.eval.records import compose as compose
    from etude.eval.result import Result as Result
    from etude.eval.result import Tables as Tables
    from etude.jobs import Agents as Agents
    from etude.jobs import EvalJob as EvalJob
    from etude.jobs import ExperimentState as ExperimentState
    from etude.jobs import TrainingJob as TrainingJob
    from etude.jobs import TrainingRunSummary as TrainingRunSummary
    from etude.jobs import continue_from as continue_from
    from etude.records import Record as Record
    from etude.report import Report as Report
    from etude.report import Score as Score
    from etude.spec import Until as Until
    from etude.stopping import Stopped as Stopped
    from etude.train.tracking import track as track

__all__ = (
    "Agents",
    "Arena",
    "Benchmark",
    "CheckpointPlayer",
    "CheckpointRecord",
    "CheckpointRef",
    "CheckpointSlot",
    "Code",
    "Composition",
    "Environment",
    "Estimate",
    "EvalJob",
    "Experiment",
    "ExperimentState",
    "Forward",
    "ForwardError",
    "Match",
    "MatchScore",
    "MatchStream",
    "ModelForward",
    "Record",
    "Report",
    "Result",
    "RetryRequested",
    "RoundRobin",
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
    "statsdb",
    "track",
)

_EXPORTS = {
    "Agents": "etude.jobs",
    "Arena": "etude.controller.inline",
    "Benchmark": "etude.eval.records",
    "CheckpointPlayer": "etude.eval.records",
    "CheckpointRecord": "etude.checkpoints",
    "CheckpointRef": "etude.checkpoints",
    "CheckpointSlot": "etude.eval.records",
    "Code": "etude.eval.records",
    "Composition": "etude.eval.records",
    "Environment": "etude.eval.records",
    "Estimate": "etude.eval.query",
    "EvalJob": "etude.jobs",
    "Experiment": "etude.controller.inline",
    "ExperimentState": "etude.jobs",
    "Forward": "etude.eval.agents",
    "ForwardError": "etude.eval.agents",
    "Match": "etude.eval.records",
    "MatchScore": "etude.controller.inline",
    "MatchStream": "etude.eval.game",
    "ModelForward": "etude.eval.agents",
    "Record": "etude.records",
    "Report": "etude.report",
    "Result": "etude.eval.result",
    "RetryRequested": "etude.errors",
    "RoundRobin": "etude.eval.records",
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
