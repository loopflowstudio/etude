"""Read-only public JSON views derived solely from committed Postgres snapshots.

Never triggers DuckDB builds and never exposes machine hostnames, console output,
or operational secrets.
"""

from __future__ import annotations

from datetime import datetime
from itertools import groupby
from typing import Literal
from urllib.parse import quote

from pydantic import JsonValue

from etude.records import Record
from etude.server.reports import extract_page_data
from etude.server.store import Snapshot


class PublicExperimentSummary(Record):
    """Public summary of one experiment for static frontends and leaderboards."""

    experiment: str
    state: Literal["open", "completed"]
    runs: int
    active_runs: int
    last_push_at: datetime | None
    report_built_at: datetime | None
    headline: str | None
    runs_label: str | None
    report_url: str
    leaderboard_url: str


class PublicExperimentsResponse(Record):
    """JSON payload served by `GET /api/public/v1/experiments`."""

    generated_at: datetime
    experiments: tuple[PublicExperimentSummary, ...]


class PublicLeaderboardResponse(Record):
    """JSON payload served by `GET /api/public/v1/experiments/<name>/leaderboard`."""

    experiment: str
    built_at: datetime
    leaderboards: dict[str, dict[str, JsonValue]]


def public_experiments(snapshot: Snapshot) -> PublicExperimentsResponse:
    """List every visible experiment without hostnames or operational details."""
    rows = snapshot.rows(None, observe=True)
    open_set = set(snapshot.open_experiments())
    reports = snapshot.report_index()
    now = snapshot.now
    items: list[PublicExperimentSummary] = []
    for name, members in groupby(rows, lambda row: row.experiment):
        group = list(members)
        report = reports.get(name)
        active = sum(1 for row in group if row.display_state(now) in ("running", "stalled"))
        encoded = quote(name, safe="")
        items.append(
            PublicExperimentSummary(
                experiment=name,
                state="open" if name in open_set else "completed",
                runs=len(group),
                active_runs=active,
                last_push_at=max((row.received for row in group), default=None),
                report_built_at=report.built if report else None,
                headline=report.headline if report else None,
                runs_label=report.runs_label if report else None,
                report_url=f"/experiments/{encoded}/report",
                leaderboard_url=f"/api/public/v1/experiments/{encoded}/leaderboard",
            )
        )
    return PublicExperimentsResponse(generated_at=now, experiments=tuple(items))


def public_leaderboard(snapshot: Snapshot, experiment: str) -> PublicLeaderboardResponse | None:
    """Read pre-built leaderboard data from a cached report without running DuckDB."""
    cached = snapshot.cached_report(experiment)
    if cached is None:
        return None
    built_at, html = cached
    payload = extract_page_data(html)
    raw = payload.get("leaderboards") if isinstance(payload, dict) else None
    leaderboards: dict[str, dict[str, JsonValue]] = {}
    if isinstance(raw, dict):
        for key, value in raw.items():
            if isinstance(key, str) and isinstance(value, dict):
                leaderboards[key] = value
    return PublicLeaderboardResponse(
        experiment=experiment,
        built_at=built_at,
        leaderboards=leaderboards,
    )
