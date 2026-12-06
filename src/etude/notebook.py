"""Python and Google Colab notebook integration for Etude reports.

`open_experiment` loads an experiment's cached `Page` from an Etude Server
(zero credentials for public servers such as `lab.manabot.gg`) or from a local
or bucket storage source. Chart views implement `_repr_html_()` so `exp.curve(...)`,
`exp.matrix(...)`, `exp.scorecard(...)`, `exp.series(...)`, and `exp.report()`
render interactive Etude figures inline in Colab and Jupyter.

`build_notebook` converts a declared `Report` into an nbformat-4 `.ipynb`
document, and `publish_notebook` publishes it to a GitHub repository via the
Contents API so every report gets a direct one-click Google Colab link.
"""

from __future__ import annotations

import base64
import hashlib
import json
import os
import urllib.error
import urllib.request
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from html import escape
from pathlib import Path
from typing import TYPE_CHECKING
from urllib.parse import quote

from etude.artifacts import require_https_or_loopback
from etude.deadline import remaining
from etude.errors import EtudeError
from etude.page import Page, build_page, render
from etude.records import Record
from etude.report import (
    Curve,
    FilterValue,
    Markdown,
    Matches,
    Matrix,
    Report,
    ReportPanel,
    Score,
    Scorecard,
    Series,
    Snippet,
)
from etude.run import RunListing
from etude.storage import Storage, default_root, storage_from_uri
from etude.tls import open_http

if TYPE_CHECKING:
    import duckdb

__all__ = (
    "ExperimentView",
    "FigureView",
    "PublishedNotebook",
    "build_notebook",
    "open_experiment",
    "publish_notebook",
)

_DEFAULT_GITHUB_API = "https://api.github.com"


class PublishedNotebook(Record):
    """Receipt returned by `publish_notebook` with direct GitHub and Colab URLs."""

    experiment: str
    repo: str
    branch: str
    path: str
    github_url: str
    colab_url: str
    sha256: str
    commit_sha: str | None = None


@dataclass(frozen=True)
class FigureView:
    """An interactive Etude report or figure that renders inline in Colab/Jupyter."""

    page: Page
    height: int = 460

    def html(self) -> str:
        """Return the self-contained HTML document for this view."""
        return render(self.page)

    def _repr_html_(self) -> str:
        srcdoc = escape(self.html(), quote=True)
        return (
            f'<iframe srcdoc="{srcdoc}" '
            f'style="width:100%;height:{self.height}px;border:0;border-radius:8px;" '
            'loading="lazy"></iframe>'
        )


def _parse_matches(matches: Matches | str | None) -> Matches | None:
    if matches is None or isinstance(matches, Matches):
        return matches
    return Matches(tag=matches)


def _parse_score(score: Score | str | None) -> Score | None:
    if score is None or isinstance(score, Score):
        return score
    if "." not in score:
        raise ValueError(f"score {score!r} must be 'table.value'")
    table, value = score.split(".", 1)
    return Score(table=table, value=value)


@dataclass(frozen=True)
class ExperimentView:
    """Interactive handle for exploring one experiment in Python, Jupyter, or Colab."""

    experiment: str
    page: Page
    server: str | None = None
    storage: Storage | None = None

    def _single_panel_view(self, panel: ReportPanel, *, height: int = 420) -> FigureView:
        focused = self.page.report.model_copy(
            update={
                "lead": panel,
                "body": (),
                "title": panel.title or self.experiment,
                "summary": None,
            }
        )
        # Re-index panel selections when the panel comes from the existing page.
        all_evals = self.page.report.all_eval_panels()
        if panel in all_evals:
            idx = all_evals.index(panel)
            selections = (
                (self.page.panel_selections[idx],) if idx < len(self.page.panel_selections) else ()
            )
            view_report = focused.model_copy(
                update={
                    "evals": (panel,) if isinstance(panel, Curve | Matrix | Scorecard) else (),
                    "lead": None,
                    "body": (),
                }
            )
            sub_page = self.page.model_copy(
                update={"report": view_report, "panel_selections": selections, "article": None}
            )
            return FigureView(page=sub_page, height=height)
        return FigureView(page=self.page.model_copy(update={"article": None}), height=height)

    def report(self, *, height: int = 760) -> FigureView:
        """Render the full experiment report (article + charts) inline."""
        return FigureView(page=self.page, height=height)

    def curve(
        self,
        *,
        title: str = "Score",
        matches: Matches | str | None = None,
        score: Score | str | None = None,
        split: str | None = None,
        opponent: str | None = None,
        filter: Mapping[str, FilterValue] | None = None,
        clock: str | None = None,
        jobs: Sequence[str] = (),
        height: int = 420,
    ) -> FigureView:
        """Render an interactive evaluation curve inline in Colab/Jupyter."""
        panel = Curve(
            title=title,
            matches=_parse_matches(matches),
            score=_parse_score(score),
            split=split,
            opponent=opponent,
            filter=dict(filter or {}),
            clock=clock,
            jobs=tuple(jobs),
        )
        return self._single_panel_view(panel, height=height)

    def matrix(
        self,
        *,
        rows: str,
        columns: str,
        title: str | None = None,
        matches: Matches | str | None = None,
        opponent: str | None = None,
        filter: Mapping[str, FilterValue] | None = None,
        clock: str | None = None,
        jobs: Sequence[str] = (),
        height: int = 420,
    ) -> FigureView:
        """Render an interactive evaluation matrix inline in Colab/Jupyter."""
        panel = Matrix(
            rows=rows,
            columns=columns,
            title=title,
            matches=_parse_matches(matches),
            opponent=opponent,
            filter=dict(filter or {}),
            clock=clock,
            jobs=tuple(jobs),
        )
        return self._single_panel_view(panel, height=height)

    def scorecard(
        self,
        *,
        title: str | None = None,
        score: Score | str | None = None,
        matches: Matches | str | None = None,
        details: Sequence[str] = (),
        clock: str | None = None,
        jobs: Sequence[str] = (),
        height: int = 460,
    ) -> FigureView:
        """Render an interactive scenario scorecard inline in Colab/Jupyter."""
        panel = Scorecard(
            title=title,
            score=_parse_score(score),
            matches=_parse_matches(matches),
            details=tuple(details),
            clock=clock,
            jobs=tuple(jobs),
        )
        return self._single_panel_view(panel, height=height)

    def series(
        self,
        *,
        keys: Sequence[str],
        title: str | None = None,
        unit: str = "",
        scale: str = "linear",
        clock: str | None = None,
        jobs: Sequence[str] = (),
        height: int = 380,
    ) -> FigureView:
        """Render an interactive training metric series inline in Colab/Jupyter."""
        panel = Series(
            title=title or ", ".join(keys),
            keys=tuple(keys),
            unit=unit,
            scale="log" if scale == "log" else "linear",
            clock=clock,
            jobs=tuple(jobs),
        )
        sub = self.page.report.model_copy(
            update={"ml": (panel,), "perf": (), "evals": (), "lead": None, "body": ()}
        )
        return FigureView(
            page=self.page.model_copy(update={"report": sub, "article": None}),
            height=height,
        )

    def statsdb(self) -> duckdb.DuckDBPyConnection:
        """Open the experiment's DuckDB evaluation database when backed by storage."""
        if self.storage is None:
            raise EtudeError(
                "statsdb_requires_storage",
                400,
                detail=(
                    f"{self.experiment} was opened from a public HTTP snapshot; "
                    "pass source='r2://...' or a local runs directory to query raw eval tables"
                ),
            )
        # Evaluation database imports stay optional for lightweight snapshot readers.
        from etude.eval.query import statsdb  # noqa: PLC0415

        return statsdb(self.experiment, self.storage)

    def _repr_html_(self) -> str:
        return self.report()._repr_html_()


def open_experiment(
    experiment: str,
    *,
    server: str | None = None,
    source: str | Path | Storage | None = None,
) -> ExperimentView:
    """Open an experiment for interactive exploration in Python, Jupyter, or Colab.

    When `server` is provided (or `ETUDE_SERVER_URL` is set without `source`),
    reads the cached `Page` payload from `GET /api/public/v1/experiments/<name>/page`.
    When `source` is provided, reads stored runs directly and enables `.statsdb()`.
    """
    chosen_server = server or (None if source is not None else os.environ.get("ETUDE_SERVER_URL"))
    if source is None and chosen_server:
        base = chosen_server.rstrip("/")
        url = f"{base}/api/public/v1/experiments/{quote(experiment, safe='')}/page"
        require_https_or_loopback(url, code="insecure_server_url", label="Etude Server URL")
        request = urllib.request.Request(url, headers={"Accept": "application/json"}, method="GET")
        try:
            with open_http(request, timeout=remaining()) as response:
                raw = response.read().decode("utf-8")
        except urllib.error.HTTPError as error:
            raise EtudeError(
                "server_page_unavailable",
                int(error.code),
                detail=f"{url} returned HTTP {error.code}",
            ) from None
        except urllib.error.URLError as error:
            raise EtudeError(
                "server_unreachable",
                503,
                detail=f"could not reach {base}: {error.reason}",
            ) from None
        decoded = json.loads(raw)
        if isinstance(decoded, dict):
            decoded.pop("generated_ms", None)
        page = Page.model_validate(decoded)
        return ExperimentView(experiment=experiment, page=page, server=base, storage=None)

    if source is None:
        storage: Storage = storage_from_uri(str(default_root()))
    elif isinstance(source, Path):
        storage = storage_from_uri(str(source))
    elif isinstance(source, str):
        storage = storage_from_uri(source)
    else:
        storage = source
    listing = RunListing.read(storage)
    page = build_page(experiment, None, listing)
    return ExperimentView(experiment=experiment, page=page, server=None, storage=storage)


def _code_lines(source: str) -> list[str]:
    lines = source.splitlines()
    return [f"{line}\n" if i < len(lines) - 1 else line for i, line in enumerate(lines)]


def _panel_code(panel: ReportPanel) -> str:
    if isinstance(panel, Curve):
        args = [f"title={panel.title!r}"]
        if isinstance(panel.matches, Matches) and panel.matches.tag:
            args.append(f"matches={panel.matches.tag!r}")
        if panel.score is not None:
            args.append(f"score={f'{panel.score.table}.{panel.score.value}'!r}")
        if panel.opponent:
            args.append(f"opponent={panel.opponent!r}")
        if panel.clock:
            args.append(f"clock={panel.clock!r}")
        if panel.filter:
            args.append(f"filter={panel.filter!r}")
        return f"exp.curve({', '.join(args)})"
    if isinstance(panel, Matrix):
        args = [f"rows={panel.rows!r}", f"columns={panel.columns!r}"]
        if panel.title:
            args.append(f"title={panel.title!r}")
        if panel.matches and panel.matches.tag:
            args.append(f"matches={panel.matches.tag!r}")
        if panel.opponent:
            args.append(f"opponent={panel.opponent!r}")
        return f"exp.matrix({', '.join(args)})"
    if isinstance(panel, Scorecard):
        args = []
        if panel.title:
            args.append(f"title={panel.title!r}")
        if panel.matches and panel.matches.tag:
            args.append(f"matches={panel.matches.tag!r}")
        return f"exp.scorecard({', '.join(args)})"
    if isinstance(panel, Series):
        args = [f"keys={panel.keys!r}", f"title={panel.title!r}"]
        if panel.unit:
            args.append(f"unit={panel.unit!r}")
        if panel.scale != "linear":
            args.append(f"scale={panel.scale!r}")
        return f"exp.series({', '.join(args)})"
    return "exp.report()"


def build_notebook(
    experiment: str,
    report: Report,
    *,
    server: str | None = None,
) -> dict[str, object]:
    """Generate an nbformat-4 `.ipynb` dictionary from an experiment's `Report`."""
    title = report.resolved_title(experiment)
    summary = report.resolved_summary()
    header = f"# {title}"
    if report.tier != "experiment":
        header += f"\n\n*{report.tier.title()}*"
    if summary:
        header += f"\n\n{summary}"
    if report.sources:
        header += "\n\n**Synthesizes:** " + ", ".join(f"`{s}`" for s in report.sources)

    cells: list[dict[str, object]] = [
        {"cell_type": "markdown", "metadata": {}, "source": _code_lines(header)},
    ]
    open_args = f"{experiment!r}, server={server.rstrip('/')!r}" if server else f"{experiment!r}"
    setup = (
        "# Install etude-sdk in Google Colab if needed:\n"
        "# !pip install -q etude-sdk\n"
        "import etude\n\n"
        f"exp = etude.open_experiment({open_args})\n"
        "exp.report()"
    )
    cells.append(
        {
            "cell_type": "code",
            "metadata": {},
            "execution_count": None,
            "outputs": [],
            "source": _code_lines(setup),
        }
    )

    if report.lead is not None:
        code = _panel_code(report.lead)
        if report.lead.caption:
            code = f"# {report.lead.caption}\n{code}"
        cells.append(
            {
                "cell_type": "code",
                "metadata": {},
                "execution_count": None,
                "outputs": [],
                "source": _code_lines(code),
            }
        )

    for block in report.body:
        if isinstance(block, Markdown):
            cells.append(
                {"cell_type": "markdown", "metadata": {}, "source": _code_lines(block.text)}
            )
        elif isinstance(block, Snippet):
            cells.append(
                {
                    "cell_type": "code",
                    "metadata": {},
                    "execution_count": None,
                    "outputs": [],
                    "source": _code_lines(f"# {block.label}\n{block.source}"),
                }
            )
        else:
            code = _panel_code(block)
            if block.caption:
                code = f"# {block.caption}\n{code}"
            cells.append(
                {
                    "cell_type": "code",
                    "metadata": {},
                    "execution_count": None,
                    "outputs": [],
                    "source": _code_lines(code),
                }
            )

    if report.revisit:
        bullets = "\n".join(f"- {item}" for item in report.revisit)
        cells.append(
            {
                "cell_type": "markdown",
                "metadata": {},
                "source": _code_lines(f"## When to revisit\n\n{bullets}"),
            }
        )

    return {
        "nbformat": 4,
        "nbformat_minor": 5,
        "metadata": {
            "kernelspec": {"display_name": "Python 3", "language": "python", "name": "python3"},
            "language_info": {"name": "python", "version": "3.12"},
            "colab": {"name": f"{experiment}.ipynb", "provenance": []},
        },
        "cells": cells,
    }


def _github_request(
    url: str,
    *,
    method: str,
    token: str,
    body: bytes | None = None,
) -> tuple[int, dict[str, object]]:
    require_https_or_loopback(url, code="insecure_github_url", label="GitHub API URL")
    headers = {
        "Accept": "application/vnd.github+json",
        "Authorization": f"Bearer {token}",
        "User-Agent": "etude-sdk",
    }
    if body is not None:
        headers["Content-Type"] = "application/json"
    request = urllib.request.Request(url, data=body, headers=headers, method=method)
    try:
        with open_http(request, timeout=remaining(), redirect=False) as response:
            status = int(response.status)
            raw = response.read().decode("utf-8")
    except urllib.error.HTTPError as error:
        status = int(error.code)
        raw = error.read().decode("utf-8", errors="replace")
        if status == 404 and method == "GET":
            return 404, {}
        raise EtudeError(
            "github_publish_failed",
            status,
            detail=f"GitHub API returned HTTP {status} for {url}",
        ) from None
    except urllib.error.URLError as error:
        raise EtudeError(
            "github_publish_unreachable",
            503,
            detail=f"could not reach GitHub API: {error.reason}",
        ) from None
    parsed = json.loads(raw) if raw else {}
    if not isinstance(parsed, dict):
        raise EtudeError("github_publish_invalid_response", 502, detail="expected JSON object")
    return status, parsed


def publish_notebook(
    experiment: str,
    report: Report,
    *,
    repo: str,
    branch: str = "main",
    path: str | None = None,
    server: str | None = None,
    token: str | None = None,
    message: str | None = None,
    api_base: str = _DEFAULT_GITHUB_API,
) -> PublishedNotebook:
    """Publish a generated `.ipynb` for `report` to GitHub for one-click Colab loading."""
    parts = [part for part in repo.strip("/").split("/") if part]
    if len(parts) != 2:
        raise EtudeError(
            "invalid_github_repo",
            422,
            detail=f"expected owner/repo, got {repo!r}",
        )
    owner, repo_name = parts
    auth = token or os.environ.get("GITHUB_TOKEN") or os.environ.get("GH_TOKEN")
    if not auth:
        raise EtudeError(
            "missing_github_token",
            401,
            detail="set GITHUB_TOKEN or GH_TOKEN to publish notebooks to GitHub",
        )
    target_path = (path or f"{experiment}.ipynb").lstrip("/")
    payload = json.dumps(build_notebook(experiment, report, server=server), indent=2).encode(
        "utf-8"
    )
    digest = hashlib.sha256(payload).hexdigest()

    encoded_path = "/".join(quote(segment, safe="") for segment in target_path.split("/"))
    base = api_base.rstrip("/")
    contents_url = (
        f"{base}/repos/{quote(owner, safe='')}/{quote(repo_name, safe='')}/contents/{encoded_path}"
    )

    existing_status, existing = _github_request(
        f"{contents_url}?ref={quote(branch, safe='')}",
        method="GET",
        token=auth,
    )
    existing_sha = existing.get("sha") if existing_status == 200 else None
    request_body: dict[str, object] = {
        "message": message or f"Publish Etude notebook for {experiment}",
        "content": base64.b64encode(payload).decode("ascii"),
        "branch": branch,
    }
    if isinstance(existing_sha, str) and existing_sha:
        request_body["sha"] = existing_sha

    _, reply = _github_request(
        contents_url,
        method="PUT",
        token=auth,
        body=json.dumps(request_body).encode("utf-8"),
    )
    commit_info = reply.get("commit")
    commit_sha = (
        commit_info.get("sha")
        if isinstance(commit_info, dict) and isinstance(commit_info.get("sha"), str)
        else None
    )
    slug_repo = f"{owner}/{repo_name}"
    return PublishedNotebook(
        experiment=experiment,
        repo=slug_repo,
        branch=branch,
        path=target_path,
        github_url=f"https://github.com/{slug_repo}/blob/{branch}/{target_path}",
        colab_url=f"https://colab.research.google.com/github/{slug_repo}/blob/{branch}/{target_path}",
        sha256=digest,
        commit_sha=commit_sha,
    )
