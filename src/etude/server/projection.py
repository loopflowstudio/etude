"""Commit-ready chart fragments and read models for the run and experiment pages."""

from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import datetime, timedelta
from hashlib import sha256
from html import escape
from math import isfinite
from typing import Literal, Self

from etude.observations import AttemptObservation
from etude.records import Continuation, Tally
from etude.report import Report
from etude.server.markup import table
from etude.spec import Record, Until, number
from etude.train.read import RunData

_SILENT = timedelta(minutes=10)
type DeliveryState = Literal["pending", "unconfirmed", "incomplete"]


class RunPace(Record):
    rates: dict[str, float]
    sample_ms: int  # Wall time of the last sealed row, independent of push time.


class RunLink(Record):
    uid: str
    address: str


class RunDelivery(RunLink):
    state: str
    delivery: DeliveryState


class RunDetail(RunLink):
    revision: int
    evidence_revision: int
    received: datetime
    last_progress_at: datetime | None
    error: str | None
    payload: str | None
    attempt_number: int
    sequence: int | None
    state: str
    summary: str | None
    position: str | None
    run_clock: str | None
    progress: AttemptProgress | None
    reached: dict[str, float] | None
    latest: str | None
    pace: RunPace | None
    continuation: Continuation | None
    parent: RunLink | None
    attempt: AttemptObservation | None
    checkpoints: str | None
    experiment: str
    kind: str | None
    files: tuple[str, ...]
    storage_root: str | None
    delivery: DeliveryState | None
    # Why the latest attempt's block could not be read from storage.
    block_error: str | None


class AttemptProgress(Record):
    """Progress reported by the latest attempt."""

    clocks: dict[str, float]
    tally: Tally | None
    until: Until | None

    @classmethod
    def of(cls, attempt: AttemptObservation) -> Self:
        return cls(clocks=attempt.clocks, tally=attempt.tally, until=attempt.context.until)


@dataclass(frozen=True)
class RunRow:
    uid: str
    first_push_at: datetime
    experiment: str
    address: str
    job: str | None
    state: str
    received: datetime
    last_progress_at: datetime | None
    position: str | None
    machine: str | None
    order: int | None
    definition: str | None
    headline: str | None
    latest: str | None

    def display_state(self, now: datetime) -> str:
        return display_state(self.state, self.received, self.last_progress_at, now)


def display_state(
    state: str, received: datetime, last_progress_at: datetime | None, now: datetime
) -> str:
    if now - received >= _SILENT:
        if state in ("running", "setting_up"):
            return "no end recorded"
    if state == "running" and last_progress_at is not None and now - last_progress_at >= _SILENT:
        return "stalled"
    return state.replace("_", " ")


def delivery_message(delivery: DeliveryState | None, *, idle: timedelta | None = None) -> str:
    if delivery == "incomplete":
        return "Evidence incomplete"
    if delivery == "pending" and idle is not None and idle < _SILENT:
        return "Evidence delivery pending"
    if delivery in ("pending", "unconfirmed"):
        return "Evidence delivery unconfirmed"
    return ""


def _format_position(clocks: dict[str, float], preferred: str | None, target: Until | None) -> str:
    if target:
        limit = number(target.value)
        at = clocks.get(target.clock)
        if at is None:
            return f"Target {target.clock} {limit}"
        return f"{target.clock} {number(at)} / {limit}"
    clock = preferred if preferred in clocks else next(iter(clocks), None)
    return f"{clock} {number(clocks[clock])}" if clock else ""


def position(
    reached: dict[str, float] | None, progress: AttemptProgress | None, run_clock: str | None
) -> str:
    """Format the effective position of a run.

    Sealed clocks lead once any block has arrived; the live attempt supplies the
    target and, before the first seal, its own clocks. An evaluation shows its tally.
    """
    if progress and progress.tally:
        return str(progress.tally)
    until = progress.until if progress else None
    if reached:
        return _format_position(
            reached, run_clock, until if until and until.clock in reached else None
        )
    return _format_position(progress.clocks, run_clock, until) if progress else ""


def mean_pace(data: RunData, reached: dict[str, float]) -> RunPace | None:
    """Clock units per second between this run's first and latest sealed rows."""
    if not data.blocks:
        return None
    first, last = data.blocks[0].header, data.blocks[-1].header
    seconds = (last.wall_last - first.wall_first) / 1000
    if seconds <= 0:
        return None
    # Absolute clocks can start at a parent's coordinate. Count only the child's delta.
    start = {c.name: c.first for c in first.clocks if c.first is not None}
    rates = {}
    for c in last.clocks:
        if c.last is None or c.name not in start or c.last != reached.get(c.name):
            continue
        rate = (c.last - start[c.name]) / seconds
        if rate >= 0 and isfinite(rate):
            rates[c.name] = rate
    return RunPace(rates=rates, sample_ms=last.wall_last) if rates else None


def panel_definition(report: Report) -> str:
    """Fingerprint the panel settings against stored projections."""
    data = report.model_dump_json(include=report.model_fields_set)
    return sha256(b"\0" + data.encode()).hexdigest()


def checkpoint_table(stored: RunData) -> str | None:
    rows = []
    for checkpoint in stored.checkpoints:
        # Wall clocks are fractional hours; four significant digits read as a position.
        clocks = ", ".join(
            f"{k} {number(v) if float(v).is_integer() else f'{v:.4g}'}"
            for k, v in checkpoint.at.items()
        )
        marker = (
            f' data-last-checkpoint="{escape(json.dumps(checkpoint.at))}"'
            if checkpoint is stored.checkpoints[-1]
            else ""
        )
        rows.append(
            f"<tr{marker}><td>{checkpoint.ordinal}</td><td>{escape(checkpoint.name)}</td><td>{escape(clocks)}</td></tr>"
        )
    return table(("Ordinal", "Checkpoint", "Clock position"), rows) if rows else None
