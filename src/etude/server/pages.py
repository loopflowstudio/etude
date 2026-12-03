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
from etude.page import (
    CardChart,
    CardTrace,
    Headline,
    _value_range,
    read_asset,
    render_overview,
    render_run,
)
from etude.push import AttemptObservation, run_path
from etude.server.markup import table
from etude.server.projection import RunDetail, RunLink, RunRow
from etude.server.reports import ReportCard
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
            f'<div class="rail-group"><h2>Open experiments</h2>{links or "<span>None</span>"}</div>'
            "</nav>"
        )

    def run(self, uid: str, *, tab: str, observe: bool = False) -> str | None:
        chart = self.snapshot.detail(uid, tab=tab, observe=observe)
        if chart is None:
            return _waiting_for_push() if observe else None
        address = chart.address
        now = self.snapshot.now
        message = _freshness(chart.received, chart.last_progress_at, now)
        if chart.error:
            message += f" · {chart.error}"
        details = json.dumps(
            (chart.error, chart.block_error, chart.parent.uid if chart.parent else None)
        )
        token = f"{chart.revision}-{sha256(details.encode()).hexdigest()[:12]}"
        if tab == "files":
            token += f"-{chart.evidence_revision}"
        state = chart.display_state(now)
        token += f"-{chart.attempt_number}-{chart.sequence}-{state}"
        notice = _observation(
            "run",
            token,
            f"{message} · {state}" if state in ("stalled", "no end recorded") else message,
        )
        if observe:
            return notice
        evaluation = chart.kind == "evaluation"
        title = ("Evaluation · " if evaluation else "") + escape(address)
        heading = (
            _breadcrumbs(chart.experiment, run=chart)
            + f'<header class="head"><h1>{title}</h1></header>'
            + f"<p>{_run_summary(chart, state)}</p>"
        )
        if evaluation:
            heading += _evaluation_storage(chart, state)
            if chart.storage_root is not None:
                heading += f'<p>Evaluation scores are in the <a href="/experiments/{quote(chart.experiment)}#report">experiment report</a>.</p>'
            links = '<p><a href="?tab=console">Console</a> · <a href="?tab=files">Files</a></p>'
            section = _attempt_panel(chart, "files" if tab == "files" else "console")
            return _document(address, heading + links + notice + section)
        if tab == "overview":
            heading += _continuation(chart)
        heading += _run_tabs(tab) + notice
        if tab in ("overview", "charts"):
            return _chart_page(
                address,
                chart.payload,
                heading,
                _overview_facts(chart, state) + _attempt_panel(chart, tab)
                if tab == "overview"
                else "",
            )
        return _document(address, heading + _attempt_panel(chart, tab))

    def experiments(self, *, observe: bool) -> str:
        rows = self.snapshot.rows(None, observe=observe)
        reports = self.snapshot.report_cards(observe=observe)
        now = self.snapshot.now
        opened: list[str] = []
        completed: list[str] = []
        versions = []
        for name, members in groupby(rows, lambda r: r.experiment):
            runs = list(members)
            report = reports.get(name)
            panel = _headline_panel(runs)
            candidates = [
                r for r in runs if r.order is not None and (r.definition, r.order) == panel
            ]
            version = _card_version(report, panel, candidates)
            versions.append((name, version))
            chart = None
            tag = ""
            if not observe:
                if report and report.has_chart:
                    chart = report.chart
                    tag = "Evaluation"
                elif (training := _training_card_chart(name, candidates)) is not None:
                    chart = training.model_dump_json(exclude_defaults=True)
                    tag = "Training"
            cards = opened if name in self.open_experiments else completed
            cards.append(_card(name, chart, tag, runs, now, version=version, report=report))
        inputs = json.dumps((self.open_experiments, versions))
        body = (
            _experiment_cards("Open", opened) + _experiment_cards("Completed", completed)
            if rows
            else "<p>Waiting for runs on the server.</p>"
        )
        return _live_status(body, version=sha256(inputs.encode()).hexdigest()[:12])

    def reports(self, files: Mapping[str, Path]) -> str:
        visible = self.snapshot.experiments()
        served = self.snapshot.report_index()
        rows = []
        for name in sorted(visible | files.keys()):
            report = served.get(name)
            state = "Completed" if name in visible else "Not started"
            if name in self.open_experiments:
                state = "Open"
            built = (
                f'<time datetime="{report.built.isoformat()}">{report.built:%Y-%m-%d %H:%M:%S UTC}</time>'
                if report
                else "Never"
            )
            declaration = report.declaration if report else ("—" if name in files else "Default")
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
        selected = run or (rows[0].uid if rows else None)
        addresses = Counter(row.address for row in rows)
        labels = Counter(
            (row.address, row.first_push_at.replace(microsecond=0), row.machine) for row in rows
        )
        panel = _headline_panel(rows)
        detail = ""
        body = []
        for row in rows:
            short = row.address.removeprefix(experiment + "/")
            pick = f"/experiments/{quote(experiment)}?run={quote(row.uid, safe='')}&amp;tab="
            state = row.display_state(now)
            current = ' aria-current="true"' if row.uid == selected else ""
            metric = row.latest if (row.definition, row.order) == panel else None
            freshness = _freshness(row.received, row.last_progress_at, now)
            label = row.job or ""
            if addresses[row.address] > 1:
                first = row.first_push_at.replace(microsecond=0)
                published = first.astimezone(UTC).strftime("%Y-%m-%d %H:%M:%S UTC")
                label = " · ".join(part for part in (label, published) if part)
                if labels[row.address, first, row.machine] > 1:
                    label += f" · {row.uid[:8]}"
            body.append(
                f'<tr><td><a title="{escape(row.address)}" href="{pick}{tab}#run-detail"{current}>{escape(short)}</a>'
                f'<small>{escape(label)}</small></td><td><span class="pill">{escape(state)}</span></td>'
                f"<td>{escape(row.position or '—')}<small>{freshness}</small></td>"
                f"<td>{escape(metric or '—')}</td><td>{escape(row.machine or '—')}</td></tr>"
            )
            if row.uid == selected:
                found = self.snapshot.detail(selected, tab=tab, observe=observe, mounted=curves)
                assert found is not None
                evaluation = found.kind == "evaluation"
                if tab == "curves" and evaluation and found.storage_root is None:
                    section = ""
                elif tab == "curves":
                    generation = f"{found.uid}-{found.revision}"
                    section = (
                        _curves_section(found.kind, generation, found.payload)
                        if evaluation or found.payload or curves == generation
                        else _WAITING_FOR_METRICS
                    )
                else:
                    section = _attempt_panel(found, tab)
                if evaluation:
                    section += _evaluation_storage(found, state)
                if found.error:
                    section += f'<p role="status">{escape(found.error)}</p>'
                detail = _run_detail(found, pick, tab, section, _run_summary(found, state))
        if run and not detail:
            detail = "<p>The selected run is unavailable in this experiment.</p>"
        return _live_status(_experiment_table(body, detail))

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
            title, status = "Experiments", self.experiments(observe=observe)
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


def waiting_run_page(uid: str, rail: str) -> str:
    return _shell(
        _document("Run", _waiting_for_push()),
        rail,
        _breadcrumbs(None, run=RunLink(uid=uid, address=uid)),
    )


def _waiting_for_push() -> str:
    return _observation("run", "waiting", "No evidence received yet.")


def _experiment_table(rows: list[str], detail: str) -> str:
    columns = ("Run", "State", "Clock", "Latest metric", "Machine")
    runs = table(columns, rows) if rows else "<p>Waiting for the first push.</p>"
    return f'<div class="experiment-split"><section class="sec"><h2>Runs</h2>{runs}</section>{detail}</div>'


def _curves_section(kind: str | None, generation: str, payload: str | None) -> str:
    if kind == "evaluation":
        return '<p>Evaluation scores are in the <a href="#report">Report</a> tab.</p>'
    # A refresh can keep the chart mounted in the browser without resending its payload.
    data = f'<script type="application/json">{payload}</script>' if payload else ""
    return f'<div class="run-curves" data-generation="{generation}">{data}</div>'


def _run_detail(run: RunDetail, pick: str, tab: str, section: str, summary: str) -> str:
    tabs = "".join(
        f'<a id="detail-{name}" href="{pick}{name}#run-detail"'
        + (' aria-current="page"' if name == tab else "")
        + f">{name.title()}</a>"
        for name in _DETAIL_TABS
    )
    return (
        f'<aside id="run-detail" class="run-detail"><h2>{_run_link(run)}</h2>'
        f"<p>{summary}</p>"
        f'<nav aria-label="Run detail">{tabs}</nav>{section}</aside>'
    )


def _run_link(run: RunLink) -> str:
    return f'<a href="{run_path(run.uid)}">{escape(run.address)}</a>'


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
    body = f'<header class="head"><h1>{escape(title)}</h1></header>{status}'
    return _shell(_document(title, body), rail, breadcrumbs)


def _live_status(body: str, *, version: str | None = None) -> str:
    token = f' data-version="{version}"' if version else ""
    return f'<div id="experiment-status" data-refresh="{_REFRESH * 1000}"{token}>{body}</div>'


def _card_version(
    report: ReportCard | None, panel: tuple[str | None, int | None], runs: list[RunRow]
) -> str:
    data = (
        ("evaluation", report.built.isoformat())
        if report and report.has_chart
        else ("training", panel, [(r.uid, r.revision) for r in runs])
    )
    return sha256(json.dumps(data).encode()).hexdigest()[:12]


def _training_card_chart(experiment: str, runs: list[RunRow]) -> CardChart | None:
    groups: dict[tuple[str, tuple[str, ...]], list[tuple[RunRow, Headline]]] = {}
    for run in runs:
        if run.headline is not None:
            headline = Headline.model_validate_json(run.headline)
            if headline.keys:
                groups.setdefault((headline.title, headline.keys), []).append((run, headline))
    if not groups:
        return None
    # Ungrouped metrics share a rank. Prefer coverage, then the newest run,
    # so a status-only push cannot switch the metric on a mounted chart.
    group = max(groups.values(), key=lambda g: (len(g), max(r.first_push_at for r, _ in g)))
    panel = group[0][1]
    for key in panel.keys:
        series = []
        values = []
        for run, headline in group:
            trace = headline.curves.get(key)
            if trace is None or (value := trace.latest(log=panel.log)) is None:
                continue
            name = run.address.removeprefix(experiment + "/")
            series.append(
                CardTrace(
                    owner=headline.job or name,
                    run=name if headline.job else None,
                    x=trace.x,
                    mean=trace.mean,
                    last=trace.last,
                )
            )
            values.append(value)
        if series:
            return CardChart(
                kind="training",
                title=panel.title,
                metric=key,
                value=f"{_value_range(values)} {panel.unit}".rstrip(),
                clock=panel.clock,
                unit=panel.unit,
                log=panel.log,
                series=tuple(series),
            )
    return None


def _card(
    name: str,
    data: str | None,
    tag: str,
    runs: list[RunRow],
    now: datetime,
    *,
    version: str,
    report: ReportCard | None,
) -> str:
    counts = Counter[str]()
    dots = []
    for run in runs:
        state = run.display_state(now)
        counts[state] += 1
        freshness = _freshness(run.received, run.last_progress_at, now)
        facts = (run.address, state, run.position, run.machine, freshness)
        label = escape(" · ".join(fact for fact in facts if fact))
        dots.append(
            f'<a class="run-dot" href="{run_path(run.uid)}" aria-label="{label}" title="{label}">'
            f'<i class="state-dot" aria-hidden="true" data-state="{escape(state)}"></i></a>'
        )
    totals = " · ".join(f"{count} {escape(state)}" for state, count in sorted(counts.items()))
    age = _age(max(r.received for r in runs), now)
    link = f"/experiments/{quote(name, safe='')}"
    footer = f"Last push {age}"
    if any(r.kind == "evaluation" for r in runs) and not (report and report.fresh):
        footer += f' · <a href="{link}#report">Update report</a>'
    elif report and report.has_chart:
        built = report.built.astimezone(UTC)
        fmt = "%H:%M UTC" if built.date() == now.astimezone(UTC).date() else "%Y-%m-%d %H:%M UTC"
        footer += f' · Evaluations as of <time datetime="{built.isoformat()}">{built:{fmt}}</time>'
    badge = f'<span class="tag">{tag}</span>' if tag else ""
    chart = ""
    if data is not None:
        data = data.replace("<", "\\u003c")
        chart = (
            f'<figure class="card-charts"><script type="application/json">{data}</script></figure>'
        )
    return (
        f'<article class="card experiment-card" data-experiment="{escape(name)}" '
        f'data-chart-version="{version}">'
        f'<header class="card-head"><h3><a href="{link}">{escape(name)}</a></h3>{badge}</header>'
        f'{chart}<div class="card-status"><div class="run-dots">{"".join(dots)}</div>'
        f"<p>{totals}</p><footer>{footer}</footer></div></article>"
    )


def _experiment_cards(title: str, cards: list[str]) -> str:
    body = (
        f'<div class="grid experiment-cards">{"".join(cards)}</div>'
        if cards
        else f"<p>No {title.lower()} experiments.</p>"
    )
    return f'<section class="sec" id="experiments-{title.lower()}"><h2>{title}</h2>{body}</section>'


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
    experiment: str | None, *, run: RunLink | None = None, report: bool = False
) -> str:
    pages = [("Experiments", "/")]
    if experiment is not None:
        path = f"/experiments/{quote(experiment, safe='')}"
        pages.append((experiment, path))
        if report:
            pages.append(("Report", path + "/report"))
    if run is not None:
        label = run.address.removeprefix(experiment + "/") if experiment else run.address
        pages.append((label, run_path(run.uid)))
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


def _run_tabs(tab: str) -> str:
    links = "".join(
        f'<a href="?tab={name}"'
        + (' aria-current="page"' if name == tab else "")
        + f">{name.title()}</a>"
        for name in _RUN_TABS
    )
    return f'<nav class="tabs" aria-label="Run tabs">{links}</nav>'


def _chart_page(address: str, payload: str | None, heading: str, side: str) -> str:
    if payload:
        return render_run(address, payload, heading, side)
    body = f'<section class="sec" id="charts"><h2>Charts</h2>{_WAITING_FOR_METRICS}</section>'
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
            if state in ("running", "setting up", "stalled")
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


def _attempt_panel(chart: RunDetail, tab: str) -> str:
    attempt = chart.attempt
    if tab == "files":
        files = "".join(f"<li><code>{escape(key)}</code></li>" for key in chart.files)
        return f'<section class="sec"><h2>Files</h2><p>Evidence received by the server. Checkpoint weights and job outputs remain in canonical storage.</p><ul class="file-keys">{files}</ul></section>'
    marks = chart.checkpoints or "<p>No checkpoint records received.</p>"
    checkpoints = f'<section class="sec"><h2>Checkpoints</h2>{marks}</section>'
    if tab == "checkpoints":
        return checkpoints
    if tab == "console":
        return _attempt_console(attempt)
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
    return config + checkpoints + _attempt_console(attempt)


def _attempt_console(attempt: AttemptObservation | None) -> str:
    console = attempt.console if attempt else None
    label = "Waiting for retained console."
    if attempt and attempt.phase == "done" and console is None:
        # A local CLI run prints to its own terminal; only launched workers retain console.
        label = "No console retained for this attempt."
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
