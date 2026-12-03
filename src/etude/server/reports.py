"""On-demand report presentation and single-build coordination."""

import threading
from collections.abc import Callable
from concurrent.futures import Future
from dataclasses import dataclass
from datetime import datetime

from etude.page import Page, read_asset, render


@dataclass(frozen=True)
class ReportSummary:
    built: datetime | None
    declared_at: datetime | None
    owner: str | None
    headline: str | None
    runs_label: str | None


@dataclass(frozen=True)
class ServedReport:
    built: datetime
    html: str
    card_chart: str | None
    headline: str | None
    runs_label: str


@dataclass(frozen=True)
class ReportCard:
    built: datetime
    chart: str | None


class ReportBuilds:
    """Share an in-flight report and keep builds from competing for the report store."""

    def __init__(self) -> None:
        self._building = threading.Lock()
        self._sharing = threading.Lock()
        self._pending: dict[str, Future[str]] = {}

    def build(self, experiment: str, generate: Callable[[], str]) -> str:
        with self._sharing:
            shared = self._pending.get(experiment)
            if shared is None:
                self._pending[experiment] = Future()
        if shared is not None:
            return shared.result()

        # The request's thread owns the build so closing the listener never waits for it.
        try:
            with self._building:
                html = generate()
        except BaseException as error:
            with self._sharing:
                self._pending.pop(experiment).set_exception(error)
            raise
        with self._sharing:
            self._pending.pop(experiment).set_result(html)
        return html


def stale_report(html: str) -> str:
    notice = "New evidence is available. Showing the last successful report."
    return html.replace("<body>", f'<body><p role="status">{notice}</p>', 1)


def render_report(page: Page, *, built: datetime) -> ServedReport:
    control = (
        '<button id="refresh-report">Refresh report</button> '
        '<span id="refresh-status" role="status"></span>'
        f"<script>{read_asset('refresh_report.js')}</script>"
    )
    html = render(page, heading=control)
    preview = page.preview()
    return ServedReport(
        html=html,
        card_chart=(
            "[" + ",".join(p.model_dump_json(exclude_defaults=True) for p in preview.chart) + "]"
            if preview.chart
            else None
        ),
        built=built,
        headline=preview.headline,
        runs_label="Eval only"
        if page.selections and not page.training.runs
        else str(len(page.training.runs)),
    )
