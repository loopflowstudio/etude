"""Report presentation and single-build coordination."""

import json
import threading
from collections.abc import Callable, Sequence
from concurrent.futures import Future, wait
from dataclasses import dataclass
from datetime import datetime

from pydantic import JsonValue

from etude.page import CardChart, Page, read_asset, render

_REFRESH_CONTROL_START = '<button id="refresh-report">'
_PAGE_DATA_START = '<script type="application/json" id="data">'
_PAGE_DATA_END = "</script>"


@dataclass(frozen=True)
class ReportSummary:
    built: datetime | None
    declared_at: datetime | None
    owner: str | None
    headline: str | None
    runs_label: str | None
    title: str | None = None
    summary: str | None = None
    tier: str = "experiment"
    verdict: str | None = None
    tags: tuple[str, ...] = ()
    sources: tuple[str, ...] = ()
    revisit: tuple[str, ...] = ()
    has_narrative: bool = False
    colab_url: str | None = None


@dataclass(frozen=True)
class ServedReport:
    built: datetime
    html: str
    card_chart: CardChart | None
    headline: str | None
    runs_label: str
    title: str
    summary: str | None
    tier: str
    verdict: str | None
    tags: tuple[str, ...]
    sources: tuple[str, ...]
    revisit: tuple[str, ...]
    has_narrative: bool
    colab_url: str | None


@dataclass(frozen=True)
class ReportCard:
    evaluated_at: datetime | None
    chart: str | None
    evaluations_current: bool


class ReportBuilds:
    """Share an in-flight report and keep builds from competing for the report store."""

    def __init__(self) -> None:
        self._building = threading.Lock()
        self._sharing = threading.Lock()
        self._pending: dict[str, Future[str]] = {}

    def wait_for_build(self, experiment: str) -> None:
        """Let an existing build finish before checking for newer evidence."""
        with self._sharing:
            shared = self._pending.get(experiment)
        if shared is not None:
            wait((shared,))

    def build(self, experiment: str, generate: Callable[[], str]) -> str:
        with self._sharing:
            shared = self._pending.get(experiment)
            if shared is None:
                self._pending[experiment] = Future()
        if shared is not None:
            return shared.result()

        # The first caller builds on its own thread. Other callers share the result.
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


def strip_refresh_control(html: str) -> str:
    """Remove the browser report-refresh button for read-only public views."""
    start = html.find(_REFRESH_CONTROL_START)
    if start < 0:
        return html
    end = html.find("</script>", start + len(_REFRESH_CONTROL_START))
    if end < 0:
        return html
    return html[:start] + html[end + len("</script>") :]


def extract_page_data(html: str) -> dict[str, JsonValue] | None:
    """Decode the JSON payload embedded in a rendered report HTML document."""
    start = html.find(_PAGE_DATA_START)
    if start < 0:
        return None
    body_start = start + len(_PAGE_DATA_START)
    end = html.find(_PAGE_DATA_END, body_start)
    if end < 0:
        return None
    try:
        parsed = json.loads(html[body_start:end])
    except ValueError:
        return None
    return parsed if isinstance(parsed, dict) else None


def inject_lineage(
    html: str,
    *,
    sources: Sequence[JsonValue],
    summarized_by: Sequence[JsonValue],
) -> str:
    """Attach live resolved synthesis lineage JSON to a served report HTML document."""
    if not sources and not summarized_by:
        return html
    payload = json.dumps(
        {"sources": list(sources), "summarized_by": list(summarized_by)},
        allow_nan=False,
    ).replace("<", r"\u003c")
    tag = f'<script type="application/json" id="lineage">{payload}</script>'
    for marker in (_PAGE_DATA_START, "</head>", "</body>"):
        pos = html.find(marker) if marker != "</body>" else html.rfind(marker)
        if pos >= 0:
            return html[:pos] + tag + html[pos:]
    return html + tag


def render_report(page: Page, *, built: datetime) -> ServedReport:
    control = (
        f"{_REFRESH_CONTROL_START}Refresh report</button> "
        '<span id="refresh-status" role="status"></span>'
        f"<script>{read_asset('refresh_report.js')}</script>"
    )
    html = render(page, heading=control)
    preview = page.preview()
    return ServedReport(
        html=html,
        card_chart=preview.chart,
        built=built,
        headline=preview.headline,
        runs_label="Eval only"
        if page.selections and not page.training.runs
        else str(len(page.training.runs)),
        title=page.report.resolved_title(page.experiment),
        summary=page.report.resolved_summary(),
        tier=page.report.tier,
        verdict=page.report.verdict,
        tags=page.report.tags,
        sources=page.report.sources,
        revisit=page.report.revisit,
        has_narrative=page.report.has_narrative(),
        colab_url=page.report.colab_url,
    )
