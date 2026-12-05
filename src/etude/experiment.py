"""Read experiment state from stored evidence and the selected launcher."""

from collections.abc import Sequence
from pathlib import Path

from etude.experiment_state import state_of
from etude.jobs import ExperimentState
from etude.launch import client
from etude.launch.records import Standing
from etude.run import LocatedRun, RunListing
from etude.storage import Storage
from etude.train.read import read_all

__all__ = ("observe",)


def observe(
    source: RunListing | Storage | Path | str,
    experiment: str,
    *,
    keys: Sequence[str] | None = None,
    declarations: Sequence[LocatedRun] | None = None,
    retained: tuple[Standing, ...] | None = None,
) -> ExperimentState:
    """The experiment's training runs under a directory or bucket and their stored checkpoints.

    A checkpoint whose file Etude did not store, so no digest, is left out:
    nothing can be evaluated without its bytes. Runs' records alone are read:
    no metric block or index.
    """
    return state_of(
        read_all(source, experiment, metrics=frozenset(), keys=keys, declarations=declarations),
        experiment,
        retained=client.standing(experiment) if retained is None else retained,
        scoped=source.scoped if isinstance(source, RunListing) else True,
    )
