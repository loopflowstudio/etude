"""Commit-ready chart fragments and read models for the run and experiment pages."""

from __future__ import annotations

import json
from datetime import datetime, timedelta
from hashlib import sha256
from html import escape
from math import isfinite
from typing import Literal, Self

from pydantic import Json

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


class AttemptProgress(Record):
    """Progress reported by the latest attempt."""

    clocks: dict[str, float]
    tally: Tally | None
    until: Until | None

    @classmethod
    def of(cls, attempt: AttemptObservation) -> Self:
        return cls(clocks=attempt.clocks, tally=attempt.tally, until=attempt.context.until)


class _RunStatus(RunLink):
    experiment: str
    state: str
    received: datetime
    last_progress_at: datetime | None
    reached: dict[str, float] | None
    progress: AttemptProgress | None
    run_clock: str | None
    latest: str | None

    def display_state(self, now: datetime) -> str:
        if self.state in ("running", "setting_up") and now - self.received >= _SILENT:
            return "no end recorded"
        last = self.last_progress_at
        if self.state == "running" and last is not None and now - last >= _SILENT:
            return "stalled"
        return self.state.replace("_", " ")

    @property
    def position(self) -> str:
        """Show the evaluation tally or the latest sealed clocks, falling back to live clocks."""
        live = self.progress
        if live and live.tally:
            return str(live.tally)
        target = live.until if live else None
        if self.reached:
            return _format_position(
                self.reached,
                self.run_clock,
                target if target and target.clock in self.reached else None,
            )
        return _format_position(live.clocks, self.run_clock, target) if live else ""


class RunRow(_RunStatus):
    first_push_at: datetime
    job: str | None
    machine: str | None
    order: int | None
    definition: str | None
    headline: str | None


class RunDetail(_RunStatus):
    revision: int
    evidence_revision: int
    error: str | None
    payload: str | None
    attempt_number: int
    sequence: int | None
    summary: str | None
    pace: RunPace | None
    continuation: Continuation | None
    parent: RunLink | None
    attempt: Json[AttemptObservation] | None
    checkpoints: str | None
    kind: str | None
    files: tuple[str, ...]
    storage_root: str | None
    delivery: DeliveryState | None
    block_error: str | None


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


def mean_pace(data: RunData, reached: dict[str, float]) -> RunPace | None:
    """Clock units per second between the latest writer's first and latest sealed rows.

    Only the latest writer counts, so a resumed run's rate excludes the idle time
    between its attempts.
    """
    if not data.blocks:
        return None
    last = data.blocks[-1].header
    first = next(b.header for b in data.blocks if b.header.writer == last.writer)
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
