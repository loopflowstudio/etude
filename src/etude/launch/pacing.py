"""Polling cadence shared by the HTTP client and the scheduler."""

from __future__ import annotations

import math
from collections.abc import Sequence
from dataclasses import dataclass

from etude.launch.records import Phase, Session, Status
from etude.records import Outcome

_PACE_MIN = 1.0
_PACE_MAX = 10.0


@dataclass(frozen=True)
class _PaceState:
    """Scheduler-acted state compared between wait passes: no clocks or spend."""

    runs: tuple[tuple[str, Phase, Outcome | None, str | None, str | None], ...]
    finishing: tuple[str, ...]


class Pacer:
    """Delay between wait passes: fixed `every`, or 1 s doubling to cap while state is steady."""

    def __init__(self, every: float | None = None) -> None:
        if every is not None and (not math.isfinite(every) or every <= 0):
            raise ValueError("every must be positive and finite, or None")
        self._every = every
        self._previous: _PaceState | None = None
        self._interval = _PACE_MIN

    def delay(self, state: _PaceState | None) -> float:
        if self._every is not None:
            return self._every
        if self._previous is None or state != self._previous:
            self._interval = _PACE_MIN
        else:
            self._interval = min(self._interval * 2, _PACE_MAX)
        self._previous = state
        return self._interval


def pace_state(statuses: Sequence[Status], ending: Sequence[Session]) -> _PaceState:
    """Summarize placement and cleanup changes that affect the next poll."""
    return _PaceState(
        runs=tuple(
            (status.run, status.phase, status.outcome, status.attempt, status.machine)
            for status in statuses
        ),
        finishing=tuple(session.id for session in ending),
    )
