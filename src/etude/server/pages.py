"""Render the live pages and refresh fragments from one committed snapshot."""

import json
import re
from collections import Counter
from collections.abc import Callable, Mapping
from datetime import UTC, datetime, timedelta
from hashlib import sha256
from html import escape
from itertools import groupby
from pathlib import Path
from urllib.parse import quote

from etude.identity import SAFE_NAME, run_address
from etude.observations import ConsoleObservation, run_path
from etude.page import read_asset, render_overview, render_run
from etude.server.markup import table
from etude.server.projection import RunDetail, RunRow, display_state
from etude.server.reports import ReportSummary
from etude.server.store import Snapshot
from etude.spec import number

_REFRESH = 5
REPORT_ROUTE = re.compile(r"/experiments/([^/]+)/report")
EXPERIMENT_ROUTE = re.compile(r"/experiments/([^/]+)(/status/?|/)?")
_RUN_TABS = ("overview", "charts", "console", "config", "checkpoints", "files")
_DETAIL_TABS = ("console", "curves", "config", "checkpoints")
_WAITING_FOR_METRICS = "<p>Waiting for sealed metrics.</p>"


class Pages:
    """Render the routes for a single committed snapshot."""

    def __init__(self, snapshot: Snapshot) -> None:
        self.snapshot = snapshot
        self.open_experiments = snapshot.open_experiments()

    def rail(self, section: str) -> str:
        links = "".join(
            f'<a href="/experiments/{quote(name)}">{escape(name)}</a>'
            for name in self.open_experiments
        )
        return _rail(section, links or "<span>None</span>")

    def run(
        self, address: str, *, tab: str, uid: str | None = None, observe: bool = False
    ) -> str | None:
        chart = self.snapshot.detail(address, tab=tab, observe=observe)
        if chart is None:
            return _waiting_for_push() if observe else None
        if uid is not None and uid != chart.uid:
            return _taken_run_page(
                address, chart.experiment, chart.first_push_at, uid=uid, observe=observe
            )
        now = self.snapshot.now
        message = _freshness(chart.received, chart.last_progress_at, now)
        if chart.error:
            message += f" · {chart.error}"
        details = json.dumps((chart.error, chart.block_error, chart.parent))
        token = f"{chart.revision}-{sha256(details.encode()).hexdigest()[:12]}"
        if tab == "files":
            token += f"-{chart.evidence_revision}"
        state = display_state(chart.state, chart.received, chart.last_progress_at, now)
        token += f"-{chart.attempt_number}-{chart.sequence}-{state}"
        notice = _observation(
            "run",
            token,
            message
            + (
                f" · {state}"
                if state in ("stalled", "no end recorded", "delivering", "delivery unconfirmed")
                else ""
            ),
        )
        if observe:
            return notice
        tab_query = "?tab=" if uid is None else f"?uid={quote(uid, safe='')}&amp;tab="
        evaluation = chart.kind == "evaluation"
        title = ("Evaluation · " if evaluation else "") + escape(address)
        heading = (
            _breadcrumbs(chart.experiment, run=address, uid=uid)
            + f'<header class="head"><h1>{title}</h1></header>'
            + f"<p>{_run_summary(chart, state)}</p>"
        )
        if evaluation:
            heading += _evaluation_storage(chart, state)
            if chart.storage_root is not None:
                heading += f'<p>Evaluation scores are in the <a href="/experiments/{quote(chart.experiment)}#report">experiment report</a>.</p>'
            links = f'<p><a href="{tab_query}console">Console</a> · <a href="{tab_query}files">Files</a></p>'
            section = _attempt_panel(chart, "files" if tab == "files" else "console", state)
            return _document(address, heading + links + notice + section)
        if tab == "overview":
            heading += _continuation(chart)
        heading += _run_tabs(tab, tab_query) + notice
        if tab in ("overview", "charts"):
            return _chart_page(
                address,
                chart.payload,
                heading,
                _overview_facts(chart, state) + _attempt_panel(chart, tab, state)
                if tab == "overview"
                else "",
                _WAITING_FOR_METRICS,
            )
        return _document(address, heading + _attempt_panel(chart, tab, state))

    def experiments(self) -> str:
        rows = self.snapshot.rows(None)
        now = self.snapshot.now
        if not rows:
            return _live_status("<p>Waiting for runs on the server.</p>")
        opened: list[str] = []
        completed: list[str] = []
        for name, members in groupby(rows, lambda r: r.experiment):
            runs = list(members)
            panel = _headline_panel(runs)
            totals = Counter(r.display_state(now) for r in runs)
            dots = [
                _run_dot(
                    r.address,
                    r.display_state(now),
                    r.position,
                    r.machine,
                    freshness=_freshness(r.received, r.last_progress_at, now),
                )
                for r in runs
            ]
            panels = [r.headline for r in runs if r.headline and (r.definition, r.order) == panel]
            age = _age(max(r.received for r in runs), now)
            cards = opened if name in self.open_experiments else completed
            cards.append(_card(name, panels, dots, totals, "Last push " + age))
        return _live_status(
            _experiment_cards("Open", opened) + _experiment_cards("Completed", completed)
        )

    def reports(self, files: Mapping[str, Path]) -> str:
        return _reports(
            self.snapshot.experiments(),
            self.open_experiments,
            files,
            self.snapshot.report_index(),
        )

    def experiment_status(
        self,
        experiment: str,
        *,
        file: Path | None,
        run: str | None,
        tab: str,
        curves: str | None,
        observe: bool = False,
    ) -> str | None:
        rows = self.snapshot.rows(experiment)
        if not rows and file is None:
            return None
        now = self.snapshot.now
        addresses = {r.address for r in rows}
        selected = rows[0].address if rows else None
        if run:
            selected = next(
                (key for key in (run, experiment + "/" + run) if key in addresses), None
            )
        panel = _headline_panel(rows)
        detail = ""
        body = []
        for row in rows:
            short = row.address.removeprefix(experiment + "/")
            pick = f"/experiments/{quote(experiment)}?run={quote(row.address, safe='@')}&amp;tab="
            state = row.display_state(now)
            current = ' aria-current="true"' if row.address == selected else ""
            metric = row.latest if (row.definition, row.order) == panel else None
            freshness = _freshness(row.received, row.last_progress_at, now)
            body.append(
                f'<tr><td><a title="{escape(row.address)}" href="{pick}{tab}#run-detail"{current}>{escape(short)}</a>'
                f'<small>{escape(row.job or "")}</small></td><td><span class="pill">{escape(state)}</span></td>'
                f"<td>{escape(row.position or '—')}<small>{freshness}</small></td>"
                f"<td>{escape(metric or '—')}</td><td>{escape(row.machine or '—')}</td></tr>"
            )
            if row.address == selected:
                found = self.snapshot.detail(selected, tab=tab, observe=observe, mounted=curves)
                assert found is not None
                evaluation = found.kind == "evaluation"
                if tab == "curves" and evaluation and found.storage_root is None:
                    section = ""
                elif tab == "curves":
                    generation = str(found.revision)
                    section = (
                        _curves_section(found.kind, generation, found.payload)
                        if evaluation or found.payload or curves == generation
                        else _WAITING_FOR_METRICS
                    )
                else:
                    section = _attempt_panel(found, tab, state)
                if evaluation:
                    section += _evaluation_storage(found, state)
                if found.error:
                    section += f'<p role="status">{escape(found.error)}</p>'
                detail = _run_detail(selected, pick, tab, section, _run_summary(found, state))
        if run and selected is None:
            detail = "<p>The selected run is unavailable in this experiment.</p>"
        return _live_status(_experiment_table(body, detail, "Waiting for the first push."))

    def browse(
        self,
        path: str,
        query: dict[str, list[str]],
        files: Mapping[str, Path],
        *,
        observe: bool,
    ) -> str | None:
        tab = query.get("tab", [""])[0]
        if path.startswith("/runs/"):
            html = self.run(
                path.removeprefix("/runs/"),
                tab=tab if tab in _RUN_TABS else "overview",
                uid=query.get("uid", [None])[0],
                observe=observe,
            )
            if html is None:
                return None
            rail = self.rail("/")
            return html + rail if observe else _shell(html, rail)

        fragment = observe or path.endswith("/status")
        route = path.removesuffix("/status") or "/"
        section = "/"
        breadcrumbs = ""
        if route == "/":
            title, status = "Experiments", self.experiments()
        elif route == "/reports":
            title, status = "Reports", self.reports(files)
            section = route
        elif match := EXPERIMENT_ROUTE.fullmatch(path):
            fragment = observe or match[2] == "/status"
            title = match[1]
            found = self.experiment_status(
                title,
                file=files.get(title),
                run=query.get("run", [""])[0] or None,
                tab=tab if tab in _DETAIL_TABS else "console",
                curves=query.get("curves", [None])[0] if fragment else None,
                observe=observe,
            )
            if found is None:
                return None
            status = found
            if not fragment:
                breadcrumbs = _breadcrumbs(title)
                status = _experiment_tabs(title, status)
        else:
            return None
        rail = self.rail(section)
        if fragment:
            return status + rail
        return _list_page(title, status, rail, section, breadcrumbs)


def report_page(
    experiment: str, ready: bool, rail: str, observe: bool, build: Callable[[], str]
) -> str:
    breadcrumbs = _breadcrumbs(experiment, report=True) if rail and not observe else ""
    if not ready:
        notice = _observation("report", "waiting", "Waiting for run files.")
        return (
            notice + rail if observe else _shell(_document(experiment, notice), rail, breadcrumbs)
        )
    if observe:
        return _observation("report", "ready", "Building report…") + rail
    report_html = build()
    return _shell(report_html, rail, breadcrumbs) if rail else report_html


def report_error_page(experiment: str, reason: str, rail: str) -> str:
    html = _document(
        "Experiment report",
        f'<p role="status">Report build failed: {escape(reason)}</p>'
        '<button onclick="location.reload()">Retry report</button>',
    )
    return _shell(html, rail, _breadcrumbs(experiment, report=True)) if rail else html


def waiting_run_page(address: str, rail: str, *, uid: str | None) -> str:
    experiment, _, _ = address.rpartition("/")
    return _shell(
        _document("Run", _waiting_for_push()),
        rail,
        _breadcrumbs(experiment or None, run=address, uid=uid),
    )


def _taken_run_page(
    address: str, experiment: str, first: datetime, *, uid: str, observe: bool
) -> str:
    notice = _observation(
        "run",
        "address-taken",
        f"Another run holds {address} on this server "
        f"(first published {first.astimezone(UTC):%Y-%m-%d %H:%M:%S UTC}). "
        "Your run was not published. Start it under a new name.",
    )
    if observe:
        return notice
    return _document(
        address,
        _breadcrumbs(experiment, run=address, uid=uid)
        + f'<header class="head"><h1>{escape(address)}</h1></header>'
        + notice,
    )


def _waiting_for_push() -> str:
    return _observation("run", "waiting", "Waiting for the run to appear on the server.")


def _experiment_table(rows: list[str], detail: str, empty: str) -> str:
    columns = ("Run", "State", "Clock", "Latest metric", "Machine")
    runs = table(columns, rows) if rows else f"<p>{empty}</p>"
    return f'<div class="experiment-split"><section class="sec"><h2>Runs</h2>{runs}</section>{detail}</div>'


def _reports(
    visible: set[str],
    opened: tuple[str, ...],
    declared: Mapping[str, Path],
    served: Mapping[str, ReportSummary],
) -> str:
    rows = []
    for name in sorted(visible | set(declared)):
        report = served.get(name)
        state = "Completed" if name in visible else "Not started"
        if name in opened:
            state = "Open"
        built = (
            f'<time datetime="{report.built.isoformat()}">{report.built:%Y-%m-%d %H:%M:%S UTC}</time>'
            if report
            else "Never"
        )
        declaration = report.declaration if report else ("—" if name in declared else "Default")
        headline = escape(report.headline) if report and report.headline else "—"
        rows.append(
            f'<tr><td><a href="/experiments/{quote(name)}/report">{escape(name)}</a></td>'
            f"<td>{state}</td><td>{built}</td><td>{escape(declaration)}</td>"
            f"<td>{headline}</td><td>{escape(report.runs_label) if report else '—'}</td></tr>"
        )
    columns = (
        "Experiment",
        "State",
        "Built at",
        "Declared at",
        "Headline",
        "Runs drawn",
    )
    return _live_status(
        f'<div class="reports-index">{table(columns, rows)}</div>'
        if rows
        else "<p>No experiments yet.</p>",
    )


def _curves_section(kind: str | None, generation: str, payload: str | None) -> str:
    if kind == "evaluation":
        return '<p>Evaluation scores are in the <a href="#report">Report</a> tab.</p>'
    # A refresh can keep the chart mounted in the browser without resending its payload.
    data = f'<script type="application/json">{payload}</script>' if payload else ""
    return f'<div class="run-curves" data-generation="{generation}">{data}</div>'


def _run_detail(address: str, pick: str, tab: str, section: str, summary: str) -> str:
    tabs = "".join(
        f'<a id="detail-{name}" href="{pick}{name}#run-detail"'
        + (' aria-current="page"' if name == tab else "")
        + f">{name.title()}</a>"
        for name in _DETAIL_TABS
    )
    return (
        f'<aside id="run-detail" class="run-detail"><h2>{_run_link(address)}</h2>'
        f"<p>{summary}</p>"
        f'<nav aria-label="Run detail">{tabs}</nav>{section}</aside>'
    )


def _run_link(address: str) -> str:
    return f'<a href="{run_path(address)}">{escape(address)}</a>'


def _rail(section: str, opened: str) -> str:
    nav = []
    for path, label in (
        ("/", "Experiments"),
        ("/reports", "Reports"),
    ):
        current = ' aria-current="location"' if path == section else ""
        nav.append(f'<a href="{path}"{current}>{label}</a>')
    return (
        f'<nav id="experiment-rail" aria-label="Etude Server" data-refresh="{_REFRESH * 1000}">'
        f'<div class="rail-pages">{"".join(nav)}</div>'
        f'<div class="rail-group"><h2>Open experiments</h2>{opened}</div>'
        "</nav>"
    )


def _experiment_tabs(title: str, status: str) -> str:
    return (
        '<nav class="tabs" id="experiment-tabs" aria-label="Experiment">'
        '<a href="#status" aria-current="page">Status</a><a href="#report">Report</a></nav>'
        f'{status}<iframe hidden id="report" title="Experiment report" '
        f'data-src="/experiments/{quote(title)}/report?embed=1"></iframe>'
    )


def _list_page(title: str, status: str, rail: str, section: str, breadcrumbs: str) -> str:
    if section == "/":
        status += (
            f"<style>{read_asset('vendor/uPlot.min.css')}</style>"
            f"<script>{read_asset('vendor/uPlot.iife.min.js')}</script>"
            f"<script>{read_asset('charts.js')}</script>"
        )
    return _shell(_status_page(title, status), rail, breadcrumbs)


def _live_status(body: str) -> str:
    return f'<div id="experiment-status" data-refresh="{_REFRESH * 1000}">{body}</div>'


def _run_dot(
    address: str, state: str, position: str | None, machine: str | None, *, freshness: str = ""
) -> str:
    facts = (address, state, position, machine, freshness)
    label = escape(" · ".join(fact for fact in facts if fact))
    return (
        f'<a class="run-dot" href="{run_path(address)}" aria-label="{label}" title="{label}">'
        f'<i class="state-dot" aria-hidden="true" data-state="{escape(state)}"></i></a>'
    )


def _card(name: str, panels: list[str], dots: list[str], counts: Counter[str], footer: str) -> str:
    totals = " · ".join(f"{count} {escape(state)}" for state, count in sorted(counts.items()))
    chart = ""
    if panels:
        data = ",".join(panels).replace("<", "\\u003c")
        chart = f'<div class="card-charts"><script type="application/json">[{data}]</script></div>'
    return (
        f'<article class="card experiment-card"><h3><a href="/experiments/{quote(name)}">{escape(name)}</a></h3>'
        f'{chart}<div class="run-dots">{"".join(dots)}</div>'
        f"<p>{totals}</p><footer>{footer}</footer></article>"
    )


def _experiment_cards(title: str, cards: list[str]) -> str:
    body = (
        f'<div class="grid multiples">{"".join(cards)}</div>'
        if cards
        else f"<p>No {title.lower()} experiments.</p>"
    )
    return f'<section class="sec"><h2>{title}</h2>{body}</section>'


def _status_page(title: str, status: str) -> str:
    return _document(
        title,
        f'<header class="head"><h1>{escape(title)}</h1></header>{status}',
    )


def _retained_output(body: str, gaps: bool) -> str:
    html = (
        '<pre id="retained-output" class="console" tabindex="0" aria-label="Retained console">'
        f"{escape(body)}</pre>"
    )
    return html + ("<p>Some console output is missing from retention.</p>" if gaps else "")


def _age(at: datetime, now: datetime) -> str:
    seconds = max(0, int((now - at).total_seconds()))
    for unit, scale in (("d", 86400), ("h", 3600), ("min", 60)):
        if seconds >= scale:
            return f"{seconds // scale} {unit} ago"
    return f"{seconds} s ago"


def _observation(page: str, token: str, message: str) -> str:
    return (
        f'<p class="context" id="{page}-observation" data-refresh="{_REFRESH * 1000}" '
        f'data-version="{token}">{escape(message)}</p>'
    )


def _breadcrumbs(
    experiment: str | None, *, run: str | None = None, uid: str | None = None, report: bool = False
) -> str:
    pages = [("Experiments", "/")]
    if experiment is not None:
        path = f"/experiments/{quote(experiment, safe='')}"
        pages.append((experiment, path))
        if report:
            pages.append(("Report", path + "/report"))
    if run is not None:
        label = run.removeprefix(experiment + "/") if experiment else run
        pages.append((label, run_path(run, uid)))
    links = []
    for i, (label, url) in enumerate(pages):
        current = ' aria-current="page"' if i == len(pages) - 1 else ""
        links.append(f'<a href="{escape(url)}"{current}>{escape(label)}</a>')
    separator = '<span aria-hidden="true">›</span>'
    return f'<nav class="breadcrumbs" aria-label="Breadcrumb">{separator.join(links)}</nav>'


def _shell(html: str, rail: str, breadcrumbs: str = "") -> str:
    # Both document templates put body tags outside escaped author content.
    opening = (
        f'<body>{rail}<div class="server-body"><p id="status-error" role="status"></p>{breadcrumbs}'
    )
    closing = f"</div><script>{read_asset('refresh_status.js')}</script></body>"
    return html.replace("<body>", opening, 1).replace("</body>", closing, 1)


def _run_tabs(tab: str, tab_query: str) -> str:
    links = "".join(
        f'<a href="{tab_query}{name}"'
        + (' aria-current="page"' if name == tab else "")
        + f">{name.title()}</a>"
        for name in _RUN_TABS
    )
    return f'<nav class="tabs" aria-label="Run tabs">{links}</nav>'


def _chart_page(address: str, payload: str | None, heading: str, side: str, empty: str) -> str:
    if payload is not None:
        return render_run(address, payload, heading, side)
    body = f'<section class="sec" id="charts"><h2>Charts</h2>{empty}</section>'
    return _document(address, heading + (render_overview(body, side) if side else body))


def _document(title: str, body: str) -> str:
    css = read_asset("page.css")
    return (
        f'<!doctype html><html lang="en"><meta charset="utf-8">'
        f'<meta name="viewport" content="width=device-width, initial-scale=1">'
        f'<title>{escape(title)} · Etude</title><style>{css}</style><body><main class="wrap">{body}</main></body></html>'
    )


def _continuation(chart: RunDetail) -> str:
    edge = chart.continuation
    if edge is None:
        return ""
    name = edge.parent.source_id
    recorded = run_address(name, chart.experiment) if SAFE_NAME.fullmatch(name) else name
    parent = _run_link(chart.parent) if chart.parent else escape(recorded)
    return f"<p>Continued from {parent} at {escape(edge.clock)} {number(edge.value)}</p>"


def _overview_facts(chart: RunDetail, state: str) -> str:
    facts = [("Latest metric", chart.latest)] if chart.latest else []
    if chart.pace:
        target = chart.progress.until if chart.progress else None
        clock = target.clock if target else chart.run_clock
        rate = chart.pace.rates.get(clock) if clock else None
        if rate is not None:
            facts.append(("Mean pace", f"{rate:.4g} {clock}/s"))
        if state == "running" and target and rate and chart.reached:
            seconds = max(0, target.value - chart.reached[target.clock]) / rate
            try:
                sampled = datetime.fromtimestamp(chart.pace.sample_ms / 1000, UTC)
                end = sampled + timedelta(seconds=seconds)
            except (OverflowError, ValueError, OSError):
                pass  # The projected date lies outside the calendar.
            else:
                facts.append(("Ends about", end.strftime("%Y-%m-%d %H:%M UTC")))
    return "".join(f"<p><b>{label}</b> {escape(value)}</p>" for label, value in facts)


def _block_error(chart: RunDetail, state: str) -> str:
    if chart.block_error:
        retry = (
            " The worker will send it again."
            if state in ("running", "setting up", "stalled", "delivering")
            else ""
        )
        return (
            '<p role="status">The server could not read an evaluation block from storage.'
            f"{retry} {escape(chart.block_error)}</p>"
        )
    return ""


def _evaluation_storage(chart: RunDetail, state: str) -> str:
    """Where an evaluation's tables can be read, or why the server cannot read them."""
    if chart.storage_root is None:
        return (
            '<p role="status">No shared storage is configured for this attempt; '
            "evaluation tables remain on its machine.</p>"
        )
    return _block_error(chart, state)


def _attempt_panel(chart: RunDetail, tab: str, state: str) -> str:
    attempt = chart.attempt
    if tab == "files":
        files = "".join(f"<li><code>{escape(key)}</code></li>" for key in chart.files)
        notice = _block_error(chart, state) if chart.kind != "evaluation" else ""
        return f'<section class="sec"><h2>Files</h2><p>Evidence received by the server. Checkpoint weights and job outputs remain in canonical storage.</p>{notice}<ul class="file-keys">{files}</ul></section>'
    marks = chart.checkpoints or "<p>No checkpoint records received.</p>"
    checkpoints = f'<section class="sec"><h2>Checkpoints</h2>{marks}</section>'
    if tab == "checkpoints":
        return checkpoints
    if tab == "console":
        return _attempt_console(attempt.console if attempt else None)
    if attempt is None:
        waiting = "<p>Waiting for an attempt observation.</p>"
        return waiting + checkpoints if tab == "overview" else waiting
    context = attempt.context
    config = ""
    if context.source:
        config += f"<p>Source <code>{escape(context.source)}</code></p>"
    if context.config is not None:
        config += (
            f'<section class="sec"><h2>Config</h2><pre>{escape(context.config)}</pre></section>'
        )
    if tab == "config":
        return config or "<p>No config received.</p>"
    return config + checkpoints + _attempt_console(attempt.console)


def _attempt_console(console: ConsoleObservation | None) -> str:
    label = "Waiting for retained console."
    if console:
        label = "Final output" if console.complete else "Incomplete output"
        if not console.body:
            label += " · silent" if console.complete else " · no output yet"
    output = _retained_output(console.body, console.gaps) if console else ""
    return f'<section class="sec" id="console"><h2>Console</h2><p>{label}</p>{output}</section>'


def _freshness(received: datetime, last_progress_at: datetime | None, now: datetime) -> str:
    push = "Last push " + _age(received, now)
    return (
        push
        if last_progress_at is None
        else push + " · Last progress " + _age(last_progress_at, now)
    )


def _headline_panel(rows: list[RunRow]) -> tuple[str | None, int | None]:
    newest = max((r for r in rows if r.order is not None), key=lambda r: r.received, default=None)
    if newest is None:
        return None, None
    return newest.definition, min(
        r.order for r in rows if r.definition == newest.definition and r.order is not None
    )


def _run_summary(chart: RunDetail, state: str) -> str:
    facts = (chart.summary or f"Attempt {chart.attempt_number}", chart.position)
    return " · ".join(
        (f'<span class="pill">{escape(state)}</span>', *(escape(f) for f in facts if f))
    )
