"""Render the live pages and refresh fragments from one committed snapshot."""

import json
import re
from collections import Counter
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from hashlib import sha256
from html import escape
from itertools import groupby
from urllib.parse import quote

from etude.errors import sanitize
from etude.identity import SAFE_NAME, run_address
from etude.page import (
    CardChart,
    CardTrace,
    Headline,
    format_value_range,
    read_asset,
    render_overview,
    render_run,
)
from etude.push import run_path
from etude.server.machines import render_machines
from etude.server.markup import age, control_form, table
from etude.server.projection import RunDetail, RunLink, RunRow
from etude.server.reports import ReportCard, strip_refresh_control
from etude.server.store import Snapshot
from etude.spec import number

_REFRESH = 5
REPORT_ROUTE = re.compile(r"/experiments/([^/]+)/report")
EXPERIMENT_ROUTE = re.compile(r"/experiments/([^/]+)(/status/?|/)?")
_RUN_TABS = ("overview", "charts", "console", "config", "checkpoints", "files")
_PUBLIC_RUN_TABS = ("overview", "charts", "checkpoints")
_DETAIL_TABS = ("console", "curves", "config", "checkpoints")
_PUBLIC_DETAIL_TABS = ("curves", "checkpoints")
_PUBLIC_HIDDEN_TABS = frozenset({"console", "config", "files"})
_WAITING_FOR_METRICS = "<p>Waiting for sealed metrics.</p>"
_CANCELLED_BEFORE_START = "Cancelled before starting."


class Pages:
    """Render the routes for a single committed snapshot."""

    def __init__(self, snapshot: Snapshot, *, public: bool = False) -> None:
        self.snapshot = snapshot
        self.public = public
        self.open_experiments = snapshot.open_experiments()

    def rail(self, section: str, *, active_experiment: str | None = None) -> str:
        links = "".join(
            f'<a href="/experiments/{quote(name)}"'
            + (' aria-current="page"' if name == active_experiment else "")
            + f">{escape(name)}</a>"
            for name in self.open_experiments
        )
        items: tuple[tuple[str, str], ...] = (
            ("/", "Experiments"),
            ("/reports", "Reports"),
        )
        if not self.public:
            items = (*items, ("/machines", "Machines"))
        nav = []
        for path, label in items:
            current = (
                ' aria-current="location"' if path == section and active_experiment is None else ""
            )
            nav.append(f'<a href="{path}"{current}>{label}</a>')
        return (
            f'<nav id="experiment-rail" aria-label="Etude Server" data-refresh="{_REFRESH * 1000}">'
            '<div class="rail-brand"><a href="/">Etude</a></div>'
            '<div class="rail-trim" aria-hidden="true"></div>'
            f'<div class="rail-pages">{"".join(nav)}</div>'
            f'<div class="rail-group"><h2>Open experiments</h2>{links or "<span>None</span>"}</div>'
            '<div class="rail-footer"><button type="button" class="theme-toggle" '
            'id="theme-toggle">Evening room</button></div>'
            "</nav>"
        )

    def run(self, uid: str, *, tab: str, observe: bool = False) -> str | None:
        chart = self.snapshot.detail(uid, tab=tab, observe=observe, public=self.public)
        if chart is None:
            return _waiting_for_push() if observe else None
        address = chart.address
        now = self.snapshot.now
        message = (
            _freshness(chart.received, chart.last_progress_at, now)
            if chart.has_evidence
            else "No evidence received yet."
        )
        details: tuple[object, ...] = (
            chart.parent.uid if chart.parent else None,
            chart.launcher_attempt,
        )
        if not self.public:
            for error in (chart.error, chart.dispatch_failure):
                if error:
                    message += f" · {error}"
            waiting = chart.placement_wait if chart.launcher_state == "queued" else None
            if waiting is not None:
                message += f" · Waiting · {waiting}"
            details += (
                chart.error,
                chart.dispatch_failure,
                chart.launcher_cause,
                chart.cancel_requested_at is not None,
                waiting,
            )
        token = f"{chart.revision}-{_version(details)}"
        if tab in ("files", "overview", "console", "config"):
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
            + f"<p>{_run_summary(chart, state, public=self.public)}</p>"
            + ("" if self.public else _cancel_control(chart))
        )
        if evaluation:
            heading += f'<p>Evaluation scores are in the <a href="/experiments/{quote(chart.experiment)}#report">experiment report</a>.</p>'
            if self.public:
                return _document(address, heading + notice)
            links = (
                '<p><a href="?tab=console">Console</a> · <a href="?tab=config">Config</a>'
                ' · <a href="?tab=files">Files</a></p>'
            )
            section = _attempt_panel(chart, tab if tab in ("config", "files") else "console")
            return _document(address, heading + links + notice + section)
        if tab == "overview":
            heading += _continuation(chart)
        heading += _run_tabs(tab, public=self.public) + notice
        if tab in ("overview", "charts"):
            return _chart_page(
                chart,
                heading,
                _overview_facts(chart, state) + _attempt_panel(chart, tab, public=self.public)
                if tab == "overview"
                else "",
            )
        return _document(address, heading + _attempt_panel(chart, tab, public=self.public))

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
            chart = None
            if report and report.evaluated_at:
                version = report.evaluated_at.isoformat()
                chart = report.chart
            else:
                panel = _headline_panel(runs)
                candidates = [
                    r for r in runs if r.order is not None and (r.definition, r.order) == panel
                ]
                version = _version((panel, [(r.uid, r.revision) for r in candidates]))
                if not observe and (training := _training_card_chart(candidates)):
                    chart = training.model_dump_json(exclude_defaults=True)
            placement = [(r.uid, r.display_state(now), r.machine) for r in runs]
            versions.append((name, version, placement))
            cards = opened if name in self.open_experiments else completed
            cards.append(
                _card(name, chart, runs, now, version=version, report=report, public=self.public)
            )
        body = (
            _experiment_cards("Open", opened) + _experiment_cards("Completed", completed)
            if rows
            else "<p>Waiting for runs on the server.</p>"
        )
        return _live_status(body, version=_version((self.open_experiments, versions)))

    def reports(self, query: dict[str, list[str]] | None = None) -> str:
        params = query or {}
        catalog = self.snapshot.query_reports(
            experiment=params.get("experiment", [""])[0] or None,
            query=params.get("q", params.get("query", [""]))[0] or None,
            tier=params.get("tier", [""])[0] or None,
            verdict=params.get("verdict", [""])[0] or None,
            tag=params.get("tag", [""])[0] or None,
            summarizes=params.get("summarizes", [""])[0] or None,
            revisit=params.get("revisit", [""])[0] or None,
            has_revisit=params.get("has_revisit") == ["1"],
            written=params.get("written") == ["1"],
        )
        entries = catalog.reports
        if not entries and not any(
            params.get(k)
            for k in (
                "q",
                "query",
                "tier",
                "verdict",
                "tag",
                "summarizes",
                "revisit",
                "has_revisit",
                "written",
            )
        ):
            return _live_status("<p>No experiments yet.</p>")

        by_slug = {entry.experiment: entry for entry in entries}
        items: list[str] = []
        for entry in entries:
            state = "Open" if entry.state == "open" else "Completed"
            built = _timestamp(entry.built_at) if entry.built_at else "Never"
            declared = (
                f"{_timestamp(entry.declared_at)} · {escape(entry.owner)}"
                if entry.declared_at is not None and entry.owner is not None
                else "Default"
            )
            tier_badge = (
                f'<span class="tier-badge" data-tier="{escape(entry.tier)}">'
                f"{escape(entry.tier.title())}</span>"
                if entry.tier != "experiment"
                else ""
            )
            verdict = (
                f'<span class="verdict" data-v="{escape(entry.verdict)}">'
                f"{escape(entry.verdict.title())}</span>"
                if entry.verdict
                else ""
            )
            tags = "".join(f'<span class="tag">{escape(t)}</span>' for t in entry.tags)
            summary = (
                f'<p class="ledger-summary">{escape(entry.summary)}</p>' if entry.summary else ""
            )
            lineage_bits: list[str] = []
            if entry.sources:
                noun = "experiment" if len(entry.sources) == 1 else "experiments"
                lineage_bits.append(f"<b>Synthesizes {len(entry.sources)} {noun}</b>")
            if entry.summarized_by:
                parent_links = ", ".join(
                    f'<a href="/reports/{escape(quote(parent, safe=""), quote=True)}">'
                    f"{escape(by_slug[parent].title if parent in by_slug else parent)}</a>"
                    for parent in entry.summarized_by
                )
                lineage_bits.append(f"Part of {parent_links}")
            lineage = (
                f'<p class="ledger-lineage">{" · ".join(lineage_bits)}</p>' if lineage_bits else ""
            )
            revisit = (
                '<p class="ledger-revisit"><b>Revisit when:</b> '
                + " · ".join(escape(r) for r in entry.revisit)
                + "</p>"
                if entry.revisit
                else ""
            )
            headline = escape(entry.headline or "—")
            runs_label = escape(entry.runs_label or "—")
            search_blob = escape(
                " ".join(
                    (
                        entry.experiment,
                        entry.title,
                        entry.summary or "",
                        entry.tier,
                        entry.verdict or "",
                        " ".join(entry.tags),
                        " ".join(entry.sources),
                        " ".join(entry.summarized_by),
                        " ".join(entry.revisit),
                        entry.headline or "",
                    )
                ).lower(),
                quote=True,
            )
            items.append(
                f'<article class="ledger-item" data-search="{search_blob}" '
                f'data-tier="{escape(entry.tier, quote=True)}" '
                f'data-verdict="{escape(entry.verdict or "", quote=True)}" '
                f'data-written="{"1" if entry.has_narrative else "0"}" '
                f'data-revisit="{"1" if entry.revisit else "0"}">'
                f'<div><div class="ledger-head">'
                f"{tier_badge}"
                f'<a href="{escape(entry.report_url, quote=True)}">{escape(entry.title)}</a>'
                f"{verdict}"
                f'<span class="pill">{state}</span>'
                f"</div>{summary}{lineage}{revisit}"
                f'<div class="ledger-meta"><code>{escape(entry.experiment)}</code>'
                f"{tags}<span>Built {built}</span><span>Report from {declared}</span></div></div>"
                f'<div class="ledger-right"><span class="ledger-headline">{headline}</span>'
                f"<span>{runs_label}</span></div></article>"
            )

        q_val = escape((params.get("q") or params.get("query") or [""])[0], quote=True)
        controls = (
            '<div class="reports-controls">'
            f'<input id="reports-filter" class="reports-search" type="search" value="{q_val}" '
            'placeholder="Filter reports by title, finding, tag, tier, or revisit trigger…" '
            'aria-label="Filter reports">'
            '<div class="seg" id="reports-scope" role="group" aria-label="Report filters">'
            '<button type="button" data-filter="all" aria-pressed="true">All</button>'
            '<button type="button" data-filter="tier:milestone" aria-pressed="false">Milestones</button>'
            '<button type="button" data-filter="tier:digest" aria-pressed="false">Digests</button>'
            '<button type="button" data-filter="tier:experiment" aria-pressed="false">Experiments</button>'
            '<button type="button" data-filter="written" aria-pressed="false">Written</button>'
            '<button type="button" data-filter="revisit" aria-pressed="false">Has revisit</button>'
            '<button type="button" data-filter="promoted" aria-pressed="false">Promoted</button>'
            '<button type="button" data-filter="rejected" aria-pressed="false">Rejected</button>'
            "</div></div>"
        )
        body = (
            f'<div class="report-ledger" id="report-ledger">{"".join(items)}</div>'
            if items
            else "<p>No reports match those filters.</p>"
        )
        script = (
            "<script>(function(){"
            "const box=document.getElementById('reports-filter');"
            "const scope=document.getElementById('reports-scope');"
            "const rows=[...document.querySelectorAll('#report-ledger .ledger-item')];"
            "if(!box||!scope)return;let mode='all';"
            "function apply(){const q=box.value.trim().toLowerCase();"
            "for(const r of rows){const okQ=!q||r.dataset.search.includes(q);"
            "const okM=mode==='all'"
            "||(mode.startsWith('tier:')&&r.dataset.tier===mode.slice(5))"
            "||(mode==='written'&&r.dataset.written==='1')"
            "||(mode==='revisit'&&r.dataset.revisit==='1')||r.dataset.verdict===mode;"
            "r.hidden=!(okQ&&okM);}}"
            "box.addEventListener('input',apply);"
            "for(const b of scope.querySelectorAll('button')){b.addEventListener('click',()=>{"
            "mode=b.dataset.filter;"
            "for(const x of scope.querySelectorAll('button'))x.setAttribute('aria-pressed',String(x===b));"
            "apply();});}"
            "})();</script>"
        )
        return _live_status(f'<div class="reports-index">{controls}{body}{script}</div>')

    def experiment_status(
        self,
        experiment: str,
        *,
        run: str | None,
        tab: str,
        curves: str | None,
        observe: bool = False,
    ) -> str | None:
        rows = self.snapshot.rows(experiment)
        if not rows:
            return None
        now = self.snapshot.now
        selected = run or rows[0].uid
        operations = ""
        if not self.public:
            (spend,) = self.snapshot.control.experiment_spending(experiment)
            provisioner = self.snapshot.control.provisioner_status(
                now, work_waiting=any(row.unfinished for row in rows)
            )
            operations = f'<p class="context">{escape(spend.format_committed())}</p>'
            operations += _provisioner_warning(provisioner.warning)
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
            freshness = (
                _freshness(row.received, row.last_progress_at, now) if row.has_evidence else "—"
            )
            label = row.job or ""
            if addresses[row.address] > 1:
                first = row.first_push_at.replace(microsecond=0)
                published = first.astimezone(UTC).strftime("%Y-%m-%d %H:%M:%S UTC")
                label = " · ".join(part for part in (label, published) if part)
                if labels[row.address, first, row.machine] > 1:
                    label += f" · {row.uid[:8]}"
            machine_cell = "" if self.public else f"<td>{escape(row.machine or '—')}</td>"
            actions_cell = "" if self.public else f"<td>{_cancel_control(row) or '—'}</td>"
            body.append(
                f'<tr><td><a title="{escape(row.address)}" href="{pick}{tab}#run-detail"{current}>{escape(short)}</a>'
                f'<small>{escape(label)}</small></td><td><span class="pill">{escape(state)}</span></td>'
                f"<td>{escape(row.position or '—')}<small>{freshness}</small></td>"
                f"<td>{escape(metric or '—')}</td>{machine_cell}"
                f"<td>{escape(row.owner)}</td>{actions_cell}</tr>"
            )
            if row.uid == selected:
                found = self.snapshot.detail(
                    selected, tab=tab, observe=observe, public=self.public, mounted=curves
                )
                assert found is not None
                evaluation = found.kind == "evaluation"
                if tab == "curves":
                    generation = f"{found.uid}-{found.revision}"
                    if found.cancelled_before_start and not found.payload:
                        section = f"<p>{_CANCELLED_BEFORE_START}</p>"
                    elif evaluation or found.payload or curves == generation:
                        section = _curves_section(found.kind, generation, found.payload)
                    else:
                        section = _WAITING_FOR_METRICS
                else:
                    section = _attempt_panel(found, tab, public=self.public)
                if not self.public:
                    for error in (found.error, found.dispatch_failure):
                        if error:
                            section += f'<p role="status">{escape(error)}</p>'
                    if found.launcher_state == "queued" and found.placement_wait:
                        section += f'<p role="status">Waiting · {escape(found.placement_wait)}</p>'
                detail = _run_detail(
                    found,
                    pick,
                    tab,
                    section,
                    _run_summary(found, state, public=self.public),
                    public=self.public,
                )
        if run and not detail:
            detail = "<p>The selected run is unavailable in this experiment.</p>"
        return _live_status(operations + _experiment_table(body, detail, public=self.public))

    def browse(
        self,
        path: str,
        query: dict[str, list[str]],
        *,
        observe: bool,
    ) -> str | None:
        tab = query.get("tab", [""])[0]
        if path.startswith("/runs/"):
            if self.public and tab in _PUBLIC_HIDDEN_TABS:
                return None
            allowed_run_tabs = _PUBLIC_RUN_TABS if self.public else _RUN_TABS
            html = self.run(
                path.removeprefix("/runs/"),
                tab=tab if tab in allowed_run_tabs else "overview",
                observe=observe,
            )
            if html is None:
                return None
            rail = self.rail("/")
            return html + rail if observe else _shell(html, rail)

        fragment = observe or path.endswith("/status")
        route = path.removesuffix("/status") or "/"
        section = "/"
        active_experiment: str | None = None
        breadcrumbs = ""
        if route == "/":
            title, status = "Experiments", self.experiments(observe=observe)
        elif route == "/reports":
            title, status = "Reports", self.reports(query=query)
            section = route
        elif route == "/machines":
            if self.public:
                return None
            title = "Machines"
            machines = self.snapshot.machines()
            provisioner = self.snapshot.control.provisioner_status(
                self.snapshot.now,
                work_waiting=True if any(row.rental for row in machines) else None,
            )
            status = _live_status(
                _provisioner_warning(provisioner.warning)
                + render_machines(machines, self.snapshot.now)
            )
            section = route
        elif match := EXPERIMENT_ROUTE.fullmatch(path):
            if self.public and tab in _PUBLIC_HIDDEN_TABS:
                return None
            fragment = observe or match[2] == "/status"
            title = match[1]
            active_experiment = title
            allowed_detail_tabs = _PUBLIC_DETAIL_TABS if self.public else _DETAIL_TABS
            default_detail_tab = "curves" if self.public else "console"
            found = self.experiment_status(
                title,
                run=query.get("run", [""])[0] or None,
                tab=tab if tab in allowed_detail_tabs else default_detail_tab,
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
        rail = self.rail(section, active_experiment=active_experiment)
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


def cached_report_page(experiment: str, html: str | None, rail: str, observe: bool) -> str:
    """Serve a pre-built cached report without triggering DuckDB builds."""
    breadcrumbs = _breadcrumbs(experiment, report=True) if rail and not observe else ""
    if html is None:
        notice = _observation("report", "waiting", "Report has not been built yet.")
        return (
            notice + rail if observe else _shell(_document(experiment, notice), rail, breadcrumbs)
        )
    if observe:
        return _observation("report", "cached", "Report ready.") + rail
    cleaned = strip_refresh_control(html)
    return _shell(cleaned, rail, breadcrumbs) if rail else cleaned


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


def _experiment_table(rows: list[str], detail: str, *, public: bool = False) -> str:
    columns = (
        ("Run", "State", "Clock", "Latest metric", "Owner")
        if public
        else ("Run", "State", "Clock", "Latest metric", "Machine", "Owner", "Actions")
    )
    runs = table(columns, rows)
    return f'<div class="experiment-split"><section class="sec"><h2>Runs</h2>{runs}</section>{detail}</div>'


def _cancel_control(run: RunRow | RunDetail) -> str:
    if not run.unfinished:
        return ""
    if run.cancel_requested_at is not None:
        return '<span class="context">Cancellation requested</span>'
    return control_form(f"{run_path(run.uid)}/cancel", "Cancel", subject=run.address)


def _provisioner_warning(warning: str | None) -> str:
    return f'<p class="provisioner-warning" role="status">{escape(warning)}</p>' if warning else ""


def _curves_section(kind: str | None, generation: str, payload: str | None) -> str:
    if kind == "evaluation":
        return '<p>Evaluation scores are in the <a href="#report">Report</a> tab.</p>'
    # A refresh can keep the chart mounted in the browser without resending its payload.
    data = f'<script type="application/json">{payload}</script>' if payload else ""
    return f'<div class="run-curves" data-generation="{generation}">{data}</div>'


def _run_detail(
    run: RunDetail, pick: str, tab: str, section: str, summary: str, *, public: bool = False
) -> str:
    choices = _PUBLIC_DETAIL_TABS if public else _DETAIL_TABS
    tabs = "".join(
        f'<a id="detail-{name}" href="{pick}{name}#run-detail"'
        + (' aria-current="page"' if name == tab else "")
        + f">{name.title()}</a>"
        for name in choices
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


def _version(inputs: object) -> str:
    return sha256(json.dumps(inputs).encode()).hexdigest()[:12]


def _training_card_chart(runs: list[RunRow]) -> CardChart | None:
    # All candidates share a declaration, clock and panel rank. Only ungrouped
    # metrics can differ at that rank, and each uses its key as its title.
    groups: dict[str, list[tuple[RunRow, Headline]]] = {}
    for run in runs:
        if run.headline is not None:
            headline = Headline.model_validate_json(run.headline)
            groups.setdefault(headline.title, []).append((run, headline))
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
            name = run.address.removeprefix(run.experiment + "/")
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
                value=format_value_range(values, panel.unit),
                clock=panel.clock,
                unit=panel.unit,
                log=panel.log,
                series=tuple(series),
            )
    return None


def _card(
    name: str,
    data: str | None,
    runs: list[RunRow],
    now: datetime,
    *,
    version: str,
    report: ReportCard | None,
    public: bool = False,
) -> str:
    counts = Counter[str]()
    dots = []
    for run in runs:
        state = run.display_state(now)
        counts[state] += 1
        freshness = _freshness(run.received, run.last_progress_at, now)
        facts = (
            (run.address, state, run.position, freshness)
            if public
            else (run.address, state, run.position, run.machine, freshness)
        )
        label = escape(" · ".join(fact for fact in facts if fact))
        dots.append(
            f'<a class="run-dot" href="{run_path(run.uid)}" aria-label="{label}" title="{label}">'
            f'<i class="state-dot" aria-hidden="true" data-state="{escape(state)}"></i></a>'
        )
    totals = " · ".join(f"{count} {escape(state)}" for state, count in sorted(counts.items()))
    link = f"/experiments/{quote(name, safe='')}"
    footer = f"Last push {age(max(r.received for r in runs), now)}"
    if report and report.evaluated_at:
        built = report.evaluated_at.astimezone(UTC)
        fmt = "%H:%M UTC" if built.date() == now.astimezone(UTC).date() else "%Y-%m-%d %H:%M UTC"
        footer += f' · Evaluations as of <time datetime="{built.isoformat()}">{built:{fmt}}</time>'
    if (
        not public
        and any(r.kind == "evaluation" for r in runs)
        and not (report and report.evaluations_current)
    ):
        footer += f' · <a href="{link}#report">Update report</a>'
    badge = ""
    chart = ""
    if data is not None:
        tag = "Evaluation" if report and report.evaluated_at else "Training"
        badge = f'<span class="tag">{tag}</span>'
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


def _run_tabs(tab: str, *, public: bool = False) -> str:
    choices = _PUBLIC_RUN_TABS if public else _RUN_TABS
    links = "".join(
        f'<a href="?tab={name}"'
        + (' aria-current="page"' if name == tab else "")
        + f">{name.title()}</a>"
        for name in choices
    )
    return f'<nav class="tabs" aria-label="Run tabs">{links}</nav>'


def _chart_page(chart: RunDetail, heading: str, side: str) -> str:
    if chart.payload:
        return render_run(chart.address, chart.payload, heading, side)
    if chart.cancelled_before_start:
        return _document(chart.address, heading + (side or f"<p>{_CANCELLED_BEFORE_START}</p>"))
    body = f'<section class="sec" id="charts"><h2>Charts</h2>{_WAITING_FOR_METRICS}</section>'
    return _document(chart.address, heading + (render_overview(body, side) if side else body))


def _document(title: str, body: str) -> str:
    css = read_asset("page.css")
    theme_init = (
        "<script>try{const t=localStorage.getItem('etude-theme');"
        "if(t==='light'||t==='dark')document.documentElement.dataset.theme=t;}catch{}</script>"
    )
    return (
        f'<!doctype html><html lang="en"><meta charset="utf-8">'
        f'<meta name="viewport" content="width=device-width, initial-scale=1">'
        f"<title>{escape(title)} · Etude</title>{theme_init}<style>{css}</style>"
        f'<body><main class="wrap">{body}</main></body></html>'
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


def _attempt_panel(chart: RunDetail, tab: str, *, public: bool = False) -> str:
    attempt = chart.attempt
    if tab == "files":
        if public:
            return ""
        files = "".join(f"<li><code>{escape(key)}</code></li>" for key in chart.files)
        return f'<section class="sec"><h2>Files</h2><p>Evidence received by the server. Checkpoint weights and job outputs remain in canonical storage.</p><ul class="file-keys">{files}</ul></section>'
    marks = chart.checkpoints or "<p>No checkpoint records received.</p>"
    checkpoints = f'<section class="sec"><h2>Checkpoints</h2>{marks}</section>'
    if tab == "checkpoints":
        return checkpoints
    if tab == "console":
        return "" if public else _attempt_console(chart)
    if public:
        if tab == "config":
            return ""
        cancelled = f"<p>{_CANCELLED_BEFORE_START}</p>" if chart.cancelled_before_start else ""
        return cancelled + checkpoints
    if attempt is None:
        if chart.cancelled_before_start:
            waiting = f"<p>{_CANCELLED_BEFORE_START}</p>"
        elif chart.dispatch_failure:
            waiting = "<p>No attempt observation received.</p>"
        else:
            waiting = "<p>Waiting for an attempt observation.</p>"
        return waiting + checkpoints if tab == "overview" else waiting
    context = attempt.context
    section = ""
    if context.source:
        section += f"<p>Source <code>{escape(context.source)}</code></p>"
    config = context.config
    if config is None and chart.config is not None:
        config = sanitize(chart.config)
    if config is not None:
        section += f'<section class="sec"><h2>Config</h2><pre>{escape(config)}</pre></section>'
    if tab == "config":
        return section or "<p>No config received.</p>"
    return section + checkpoints + _attempt_console(chart)


def _attempt_console(chart: RunDetail) -> str:
    attempt = chart.attempt
    console = attempt.console if attempt else None
    if console:
        label = "Final output" if console.complete else "Incomplete output"
        if not console.body:
            label += " · silent" if console.complete else " · no output yet"
    elif attempt is None and chart.cancelled_before_start:
        label = _CANCELLED_BEFORE_START
    elif (attempt is not None and attempt.phase == "done") or (
        attempt is None and chart.dispatch_failure is not None
    ):
        # A local CLI run prints to its own terminal; only launched workers retain console.
        label = "No console retained for this attempt."
    else:
        label = "Waiting for retained console."
    output = _retained_output(console.body, console.gaps) if console else ""
    return f'<section class="sec" id="console"><h2>Console</h2><p>{label}</p>{output}</section>'


def _freshness(received: datetime, last_progress_at: datetime | None, now: datetime) -> str:
    push = "Last push " + age(received, now)
    return (
        push
        if last_progress_at is None
        else push + " · Last progress " + age(last_progress_at, now)
    )


def _headline_panel(rows: list[RunRow]) -> tuple[str | None, int | None]:
    newest = max((r for r in rows if r.order is not None), key=lambda r: r.received, default=None)
    if newest is None:
        return None, None
    return newest.definition, min(
        r.order for r in rows if r.definition == newest.definition and r.order is not None
    )


def _run_summary(chart: RunDetail, state: str, *, public: bool = False) -> str:
    attempt = chart.launcher_attempt or chart.attempt_number
    # A newer allocation that has not pushed yet must not wear the previous attempt's machine.
    summary = chart.summary if not public and attempt == chart.attempt_number else None
    facts = (
        summary or (f"Attempt {attempt}" if attempt else None),
        chart.launcher_cause.replace("_", " ")
        if not public and chart.launcher_cause and not chart.unfinished
        else None,
        chart.position,
        f"Owner {chart.owner}",
    )
    return " · ".join(
        (f'<span class="pill">{escape(state)}</span>', *(escape(f) for f in facts if f))
    )


def _timestamp(at: datetime) -> str:
    at = at.astimezone(UTC)
    return f'<time datetime="{at.isoformat()}">{at:%Y-%m-%d %H:%M:%S UTC}</time>'
