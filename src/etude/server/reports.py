"""On-demand report presentation and single-build coordination."""

import re
import subprocess
import threading
from collections.abc import Callable
from concurrent.futures import Future
from dataclasses import dataclass
from datetime import UTC, datetime
from html import escape
from pathlib import Path

from etude.observations import run_path
from etude.page import Page, read_asset, render
from etude.server.projection import RunDelivery, delivery_message


@dataclass(frozen=True)
class ReportSummary:
    built: datetime
    declaration: str
    headline: str | None
    runs_label: str


@dataclass(frozen=True)
class ServedReport(ReportSummary):
    html: str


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


def declaration_commit(file: Path) -> str | None:
    """Only attribute a local declaration to HEAD when its file is clean and tracked."""
    try:
        status = subprocess.run(
            [
                "git",
                "--no-optional-locks",
                "--literal-pathspecs",
                "-C",
                str(file.parent),
                "status",
                "--porcelain=v2",
                "--branch",
                "--no-ahead-behind",
                "--ignored",
                "--untracked-files=all",
                "--",
                file.name,
            ],
            capture_output=True,
        )
    except OSError:
        return None
    lines = status.stdout.splitlines()
    if status.returncode or any(not line.startswith(b"# ") for line in lines):
        return None
    return next(
        (
            m[1].decode()
            for line in lines
            if (m := re.fullmatch(rb"# branch\.oid ([0-9a-f]+)", line))
        ),
        None,
    )


def stale_report(html: str) -> str:
    notice = "New evidence is available. Showing the last successful report."
    return html.replace("<body>", f'<body><p role="status">{notice}</p>', 1)


def render_report(
    page: Page, file: Path | None, commit: str | None, *, delivery: tuple[RunDelivery, ...]
) -> ServedReport:
    control = (
        '<button id="refresh-report">Refresh report</button> '
        '<span id="refresh-status" role="status"></span>'
        f"<script>{read_asset('refresh_report.js')}</script>"
    )
    notices = "".join(
        f'<li><a href="{run_path(run.uid)}">{escape(run.address)}</a> · '
        f"{escape(run.state.replace('_', ' '))} · {delivery_message(run.delivery)}</li>"
        for run in delivery
    )
    html = render(page, heading=control + (f'<ul role="status">{notices}</ul>' if notices else ""))
    declaration = "Default"
    if page.origin:
        declaration = (
            commit[:12]
            if file and commit and declaration_commit(file) == commit
            else "Working tree"
        )
    return ServedReport(
        html=html,
        built=datetime.now(UTC),
        declaration=declaration,
        headline=page.headline(),
        runs_label="Eval only"
        if page.selections and not page.training.runs
        else str(len(page.training.runs)),
    )
