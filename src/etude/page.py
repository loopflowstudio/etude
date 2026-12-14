"""Project stored training and evaluation evidence into a report.

`build_page` uses the supplied run listing and captured experiment declaration.
`render` embeds its data and chart assets for export and server pages.

Training curves use the stored metrics. Evaluation curves use the matches and
checkpoint positions recorded by each tournament, even if a later declaration
changes its seats. The page carries missing and failed matches alongside scores
so charts can show gaps. Run pages and experiment cards use the same projections.
"""

from __future__ import annotations

import hashlib
import itertools
import json
import re
import sys
import time
from collections import Counter, defaultdict
from collections.abc import Collection, Iterable, Iterator, Mapping, Sequence
from contextlib import suppress
from dataclasses import dataclass, field, replace
from datetime import datetime
from functools import cache
from html import escape
from pathlib import Path
from statistics import fmean
from typing import TYPE_CHECKING, Literal

from pydantic import JsonValue, field_validator

from etude.errors import EtudeError
from etude.eval.records import (
    _PLAYER,
    Benchmark,
    Environment,
    Gap,
    Player,
    Scenario,
    Scenarios,
    Scheduled,
    Tournament,
)
from etude.markdown import Heading, render_markdown
from etude.records import BUILT_IN_NAMES, Record, TableValue
from etude.report import (
    Anchors,
    Attempts,
    Counters,
    Crosstable,
    Curve,
    Elapsed,
    Flame,
    Include,
    Leaderboard,
    Markdown,
    Matches,
    Matrix,
    MetricPanel,
    Pace,
    Ranking,
    Report,
    ReportAuthorship,
    ReportTier,
    Score,
    Scorecard,
    Series,
    Snippet,
    Verdict,
    normalize_report_authorship,
    normalize_report_tier,
)
from etude.run import LocatedRun, RunListing, under
from etude.storage import DirectoryStorage, S3Storage, Storage
from etude.train.block import MetricSelection
from etude.train.read import RunData, read_all, read_located
from etude.train.report import BUCKETS, Trace, Training, shift_clocks, training

if TYPE_CHECKING:
    import duckdb

    from etude.eval.query import _SeatedMatch
    from etude.eval.result import Row
    from etude.eval.tournament import Played
    from etude.experiment_declaration import ExperimentDeclaration
    from etude.jobs import ExperimentState


DEFAULT_REPORT = Report(other_metrics=True)
# Bound unpanelled metrics embedded in HTML reports and live run charts so wide
# combinatorial logs cannot exhaust server or browser memory.
MAX_OTHER_METRICS = 64


class Placement(Record):
    """A seated player and its position, if any.

    `run` and `ordinal` name the training run's checkpoint its key binds it
    to, None for any other. `at` is where it is drawn, by clock: its seats'
    `at`, else its training record's; empty for an unplaced player. `line` is
    the learner it belongs to: its latest seat's, else its training run's
    line; None for an unplaced player or a checkpoint of no line. `placed`: it is
    drawn on a curve, a job's or one of checkpoints no run saved, so bound
    to a run or given an `at`. Unplaced players can be opponents or anchors.
    """

    key: str  # its key (`etude.eval.records.CheckpointPlayer.key` or `Code.key`), as the database holds it
    # Every name its seats gave it, the latest first, joined by "/".
    name: str
    run: str | None
    ordinal: int | None
    # Canonical JSON: one checkpoint at two configs is two models.
    config: str
    at: dict[str, float] = {}
    line: str | None = None
    placed: bool = False


class EnvironmentLabel(Record):
    """An environment the experiment's matches were played in, as the page names it."""

    name: str
    config: dict[str, JsonValue]


class OutsideTournaments(Record):
    """The selection of matches eval runs held outside any tournament, each counted once per
    environment from its latest record. A `Matches` never means these."""

    kind: Literal["outside"] = "outside"


# What a selection counts: as a panel names it, a union of several, or the matches outside.
type Selection = Matches | tuple[Matches, ...] | OutsideTournaments


class Drawn(Record):
    """How a selection is drawn, beside it in `Page.selections`.

    `seated`: every part names a seating, so a curve draws its points
    (`Point`), each held checkpoint as seated. `tournaments`: those its
    matches were called for in, whose coverage says why a checkpoint has no
    value in it.
    """

    seated: bool
    tournaments: tuple[str, ...]


class PanelSelection(Record):
    """The selection an eval panel draws, beside it in `Report.evals`: `selection`, or with
    `control` the one the Evals section's Matches control picks; neither where no
    selection holds the matches the panel names."""

    selection: int | None = None
    control: bool = False

    def choices(self, selections: Sequence[Selection]) -> Iterator[int]:
        """The selected index, or all tournament, tag and outside choices on the control."""
        if self.control:
            for i, selection in enumerate(selections):
                if isinstance(selection, OutsideTournaments) or (
                    isinstance(selection, Matches) and selection.seating is None
                ):
                    yield i
        elif self.selection is not None:
            yield self.selection


class Absent(Record):
    """A column a panel or score names that its table lacks."""

    table: str
    column: str


class Cell(Record):
    """`compare`'s value for one subject, against one opponent, in one selection and split.

    `subject` and `opponent` index `Page.players`, and `environment`
    `Page.environments`; an opponent of None is every opponent, kept only
    where it does not repeat a single opponent or describes an anchor strength.
    Page cells have a placed subject or describe an anchor strength or pair.
    `fixed` counts matches without a placed checkpoint. `split` holds exactly the columns it is split by.
    `commit` is None for each match's latest result, whichever version
    played it; a commit, for the matches as played at it (`Commit`).
    """

    selection: int
    commit: str | None
    environment: int
    score: int
    subject: int
    opponent: int | None
    fixed: bool
    split: dict[str, JsonValue]
    value: float
    interval: tuple[float, float] | None
    rows: int
    matches: int

    def is_anchor(self, players: Sequence[Placement]) -> bool:
        if self.subject == self.opponent:
            return False
        return self.fixed or (
            not players[self.subject].placed
            and self.opponent is not None
            and not players[self.opponent].placed
        )


class Point(Record):
    """A point of a curve of seatings: a checkpoint a seating was held for, where it
    stood, and its score or why it has none.

    `selection` indexes `Page.selections`: one of seatings. It is drawn where
    `run`'s checkpoint `ordinal` stood, or, for one no training run saved, at
    `at` in `line`. A scored point is the first seat's score against the
    second, in one view (`commit`), `score` and `split` as a `Cell` is.
    It pools the matches in its newest `environment` against `opponents`,
    the players it met in the second seat, indexing `Page.players`. It has an
    `interval` with at least two matches and counts any `failed` or `unplayed`
    matches still held for that checkpoint. A point with no `value`
    has `gap` (what its relative seat looked for), `failed` or `unplayed`
    match counts, in every view. `whole` marks a `seeds="one"` seating's
    point, which stands for its job though one seed's checkpoint was held for
    it.
    """

    selection: int
    run: str | None
    ordinal: int | None
    line: str | None
    at: dict[str, float]
    whole: bool = False
    commit: str | None = None
    environment: int | None = None
    score: int | None = None
    split: dict[str, JsonValue] = {}
    value: float | None = None
    interval: tuple[float, float] | None = None
    rows: int = 0
    matches: int = 0
    opponents: tuple[int, ...] = ()
    gap: Gap | None = None
    failed: int = 0
    unplayed: int = 0


class Commit(Record):
    """A commit the experiment's matches were played at, offered where there are several.

    Its view counts each match as played at this commit, from the latest
    eval run that played it there. `etude eval` never plays a delivered match
    again, so a commit's matches are those first played at it, and any an
    eval run held again at it.
    """

    commit: str
    matches: int


class Coverage(Record):
    """How far one checkpoint's matches in one tournament, or outside any (''), have got."""

    run: str
    ordinal: int
    tournament: str
    played: int
    # Failed, and not played since.
    failed: int
    # Wanted by `eval_jobs(state)` and delivered by no eval run.
    unplayed: int


class Failure(Record):
    """A match that failed and was not played since."""

    tournament: str | None
    match: str
    players: tuple[int, ...]  # by seat, indexing `Page.players`
    error: str | None
    environment: int
    commit: str | None


class ScorecardMatch(Record):
    """One policy's outcome over a declared scenario set, one row per reported item."""

    subject: int
    environment: int
    items: tuple[int, ...]
    # Each projected author column is aligned with the reported item indexes.
    columns: dict[str, tuple[TableValue, ...]]


class ScorecardView(Record):
    """The matches and failures for one panel, score and setting of its controls."""

    panel: int  # Report.evals
    score: int  # Page.scores
    selection: int
    commit: str | None
    matches: tuple[int, ...]  # Scorecards.matches
    failures: tuple[int, ...]  # Page.failures


class Scorecards(Record):
    """Panels share each delivery's columns and its environment's declared item order."""

    views: tuple[ScorecardView, ...] = ()
    matches: tuple[ScorecardMatch, ...] = ()
    items: dict[int, tuple[Scenario, ...]] = {}  # Page.environments

    def subjects(self, panel: int, score: int, selection: int | None) -> Iterator[int]:
        """First-seat players in the panel's default commit view."""
        for view in self.views:
            if (view.panel, view.score, view.selection, view.commit) == (
                panel,
                score,
                selection,
                None,
            ):
                yield from (self.matches[i].subject for i in view.matches)


class HeadlinePanel(Record):
    """A primary Curve or Scorecard in its default view. Scorecards restrict the subjects."""

    score: int
    selection: int | None
    subjects: frozenset[int] | None = None


class ArticleBlock(Record):
    """One rendered block in an editorial report article."""

    kind: Literal["markdown", "snippet", "eval", "metric"]
    html: str | None = None
    label: str | None = None
    source: str | None = None
    language: str | None = None
    panel_index: int | None = None
    metric_index: int | None = None
    caption: str | None = None


class RelatedInquiry(Record):
    """Summary link to a research inquiry that an experiment or milestone informs."""

    slug: str
    title: str
    url: str


class RelatedReport(Record):
    """Summary link to a synthesized source experiment or parent milestone."""

    experiment: str
    title: str
    tier: ReportTier = "experiment"
    authorship: ReportAuthorship | None = None
    verdict: Verdict | None = None
    summary: str | None = None
    headline: str | None = None
    report_url: str

    @field_validator("tier", mode="before")
    @classmethod
    def _normalize_tier(cls, value: object) -> object:
        return normalize_report_tier(value)

    @field_validator("authorship", mode="before")
    @classmethod
    def _normalize_authorship(cls, value: object) -> object:
        return normalize_report_authorship(value)


class Article(Record):
    """Pre-rendered editorial article built from `Report.lead` and `Report.body`."""

    title: str
    summary: str | None = None
    tier: ReportTier = "experiment"
    authorship: ReportAuthorship = "agent"
    published_at: datetime | None = None
    verdict: Verdict | None = None
    inquiries: tuple[RelatedInquiry, ...] = ()
    tags: tuple[str, ...] = ()
    sources: tuple[RelatedReport, ...] = ()
    summarized_by: tuple[RelatedReport, ...] = ()
    revisit: tuple[str, ...] = ()
    colab_url: str | None = None
    toc: tuple[Heading, ...] = ()
    lead: ArticleBlock | None = None
    blocks: tuple[ArticleBlock, ...] = ()

    @field_validator("tier", mode="before")
    @classmethod
    def _normalize_tier(cls, value: object) -> object:
        return normalize_report_tier(value)

    @field_validator("authorship", mode="before")
    @classmethod
    def _normalize_authorship(cls, value: object) -> object:
        normalized = normalize_report_authorship(value)
        return "agent" if normalized is None else normalized


@dataclass(frozen=True)
class ReportPreview:
    headline: str | None
    chart: CardChart | None


class Page(Record):
    """Everything the experiment report draws."""

    experiment: str
    source: str
    report: Report
    # "FILE:report" when the file defines it; None for the default.
    origin: str | None
    # Evidence gaps and disagreements to show above the charts.
    notes: tuple[str, ...]
    training: Training
    scores: tuple[Score, ...]
    selections: tuple[Selection, ...]
    # By selection, how it is drawn.
    drawn: tuple[Drawn, ...]
    # By eval panel of the report, the selection it draws.
    panel_selections: tuple[PanelSelection, ...]
    players: tuple[Placement, ...]
    environments: tuple[EnvironmentLabel, ...]
    commits: tuple[Commit, ...]
    cells: tuple[Cell, ...]
    points: tuple[Point, ...] = ()
    scorecards: Scorecards = Scorecards()
    leaderboards: dict[str, dict[str, JsonValue]] = {}
    coverage: tuple[Coverage, ...]
    failures: tuple[Failure, ...]
    latest_result_ms: int | None
    absent: tuple[Absent, ...]
    article: Article | None = None

    # A selective report need only retain one summary from outside its named panels.
    ungrouped_metric: str | None = None

    def _report_clock(self) -> str:
        clocks = [c.name for c in self.training.clocks]
        return self.report.clock if self.report.clock in clocks else clocks[0]

    def _primary_panel(self, kind: type[Curve] | type[Scorecard]) -> int | None:
        all_panels = self.report.all_eval_panels()
        if isinstance(self.report.lead, kind):
            return len(self.report.evals)
        panels = [(i, panel.score) for i, panel in enumerate(all_panels) if isinstance(panel, kind)]
        # A panel following the score control takes precedence over a pinned score.
        return next((i for i, score in panels if score is None), panels[0][0] if panels else None)

    def _headline_panel(self, number: int, panel: Curve | Scorecard) -> HeadlinePanel:
        score = self.scores.index(panel.score) if panel.score is not None else 0
        selection = next(self.panel_selections[number].choices(self.selections), None)
        subjects = None
        if isinstance(panel, Scorecard):
            subjects = frozenset(
                subject
                for subject in self.scorecards.subjects(number, score, selection)
                if self.players[subject].placed
            )
        return HeadlinePanel(score=score, selection=selection, subjects=subjects)

    def preview(self) -> ReportPreview:
        """The first drawable curve for cards and the primary curve or scorecard headline."""
        if not self.scores:
            return ReportPreview(self._training_headline(), None)
        all_panels = self.report.all_eval_panels()
        primary = self._primary_panel(Curve)
        chart = None
        headline = None
        order = list(range(len(all_panels)))
        if primary is not None and primary in order:
            order.remove(primary)
            order.insert(0, primary)
        for i in order:
            panel = all_panels[i]
            if not isinstance(panel, Curve) or (chart and i != primary):
                continue
            picked = self._headline_panel(i, panel)
            drawn = _evaluation_chart(self, picked, title=panel.title)
            if drawn is None:
                continue
            chart = chart or drawn
            if i == primary:
                headline = f"{drawn.metric} {drawn.value}"
        if headline is None and (number := self._primary_panel(Scorecard)) is not None:
            scorecard = all_panels[number]
            assert isinstance(scorecard, Scorecard)
            picked = self._headline_panel(number, scorecard)
            title = scorecard.title or "Scorecard"
            if (drawn := _evaluation_chart(self, picked, title=title)) is not None:
                headline = f"{drawn.metric} {drawn.value}"
        return ReportPreview(headline or self._training_headline(), chart)

    def headline(self) -> str | None:
        """Latest primary evaluation score or training metric for experiment cards."""
        return self.preview().headline

    def _training_headline(self) -> str | None:
        if self.training.clocks:
            clock = self._report_clock()
            measured = self.training.series.get(clock, {})
            for panel in _preview_panels(self.report, self.training, clock):
                if isinstance(panel, Series):
                    for key in panel.keys:
                        values = [
                            value
                            for trace in measured.get(key, ())
                            if (value := trace.latest(log=panel.scale == "log")) is not None
                        ]
                        if values:
                            return f"{key} {format_value_range(values, panel.unit)}"
        return self.ungrouped_metric


def format_value_range(values: Sequence[float], unit: str = "") -> str:
    low, high = min(values), max(values)
    span = f"{low:.4g}" if low == high else f"{low:.4g}–{high:.4g}"
    return f"{span} {unit}".rstrip()


type _MarkKey = tuple[str, int] | tuple[str, tuple[tuple[str, float], ...]]


def _mark_key(player: Placement | Point) -> _MarkKey:
    if player.run is not None and player.ordinal is not None:
        return player.run, player.ordinal
    return player.line or "", tuple(sorted(player.at.items()))


@dataclass(frozen=True)
class _Evaluated:
    value: float
    x: float | None
    whole: bool = False
    config: str | None = None


def _evaluation_chart(page: Page, panel: HeadlinePanel, *, title: str) -> CardChart | None:
    """Draw the default selection, aligning all seeds at each checkpoint."""
    if panel.selection is None or panel.subjects == frozenset():
        return None
    external = [p for p in page.players if p.placed and p.run is None]
    clocks = dict.fromkeys(k for p in external for k in p.at)
    clock = next(
        (c.name for c in page.training.clocks if c.name not in BUILT_IN_NAMES),
        page.report.clock if page.report.clock in clocks else next(iter(clocks), None),
    )
    values = _scored_marks(page, panel.score, panel.selection, clock, panel.subjects)
    if not values:
        return None
    lines: dict[str, dict[float, _Evaluated | None]] = defaultdict(dict)
    for player in external:
        if clock is not None and clock in player.at:
            lines[player.line or ""][player.at[clock]] = values.get(_mark_key(player))

    runs: dict[str, dict[float, _Evaluated | None]] = defaultdict(dict)
    for mark in page.training.checkpoints:
        scored = values.get((mark.run, mark.ordinal))
        if scored is not None and scored.x is None:
            # A seating's own position wins over the checkpoint's recorded clocks.
            x = mark.at.get(clock) if clock is not None else float(mark.ordinal)
            scored = replace(scored, x=x)
        runs[mark.run][mark.align] = scored

    labels = page.report.labels
    baseline = page.report.baseline
    series: list[CardTrace] = []
    dotted: list[int] = []

    def add_series(
        label: str, members: list[dict[float, _Evaluated | None]], baseline: bool
    ) -> None:
        trace = _evaluation_trace(label, members, by_alignment=panel.subjects is not None)
        if trace is not None:
            if baseline:
                dotted.append(len(series))
            series.append(trace)

    for job in page.training.jobs:
        label = labels.get(job.name)
        if label is None and job.launch in labels:
            label = labels[job.launch] + job.name[len(job.launch) :]
        if label is not None and job.label.startswith(job.name):
            label += job.label[len(job.name) :]
        add_series(
            job.label if label is None else label,
            [runs[name] for name in job.runs],
            baseline in (job.name, job.launch),
        )
    for line, marks in sorted(lines.items(), key=lambda item: (not item[0], item[0])):
        name = line or "checkpoints with no job"
        add_series(labels.get(name, name), [marks], baseline == name)

    if not series:
        return None
    measure = page.scores[panel.score]
    return CardChart(
        kind="evaluation",
        title=title,
        metric=f"{measure.table}.{measure.value}",
        value=format_value_range([trace.last for trace in series if trace.last is not None]),
        clock=clock or "checkpoint",
        range=measure.range,
        reference=measure.reference,
        baseline=tuple(dotted),
        series=tuple(series),
    )


def _evaluation_trace(
    label: str, members: list[dict[float, _Evaluated | None]], *, by_alignment: bool
) -> CardTrace | None:
    by_position: dict[float, list[_Evaluated]] = defaultdict(list)
    for marks in members:
        for position, scored in marks.items():
            if scored is not None:
                by_position[position].append(scored)
    points: list[tuple[float, float | None]] = []
    for position, seeds in by_position.items():
        # A seating can choose one seed to represent the whole job.
        whole = [v for v in seeds if v.whole]
        # Scorecard rankings use the latest checkpoint by seed alignment.
        xs = [position] if by_alignment else [v.x for v in whole or seeds if v.x is not None]
        if not xs:
            continue
        value = None
        if whole:
            value = fmean(v.value for v in whole)
        elif len(seeds) == len(members) and len({v.config for v in seeds}) == 1:
            value = fmean(v.value for v in seeds)
        points.append((fmean(xs), value))
    points.sort(key=lambda point: point[0])
    # End at the last scored checkpoint, even when later ones await other seeds.
    while points and points[-1][1] is None:
        points.pop()
    if not points:
        return None
    if len(points) > BUCKETS:
        points = [points[i * (len(points) - 1) // (BUCKETS - 1)] for i in range(BUCKETS)]
    return CardTrace(
        owner=label, x=[x for x, _ in points], mean=[y for _, y in points], last=points[-1][1]
    )


def _scored_marks(
    page: Page, score: int, selection: int, clock: str | None, subjects: frozenset[int] | None
) -> dict[_MarkKey, _Evaluated]:
    values: dict[_MarkKey, _Evaluated] = {}
    if page.drawn[selection].seated:
        for p in page.points:
            if (
                p.selection == selection
                and p.score == score
                and p.commit is None
                and not p.split
                and p.value is not None
            ):
                values[_mark_key(p)] = _Evaluated(
                    p.value, p.at.get(clock) if clock else None, whole=p.whole
                )
        return values

    cells = [
        c
        for c in page.cells
        if c.selection == selection
        and c.score == score
        and c.commit is None
        and not c.split
        and not c.fixed
        and page.players[c.subject].placed
        and (subjects is None or c.subject in subjects)
    ]
    opponents = {
        c.opponent for c in cells if c.opponent is not None and not page.players[c.opponent].placed
    }
    # JavaScript compares strings as UTF-16 code units. Both indexes pick the
    # same first opponent regardless of the host's or browser's locale.
    opponent = min(
        opponents,
        key=lambda i: (page.players[i].name.lower().encode("utf-16-be"), i),
        default=None,
    )
    # For all opponents, compare omits an aggregate identical to a single pair.
    by_subject = {c.subject: c for c in cells} if opponent is None else {}
    by_subject.update((c.subject, c) for c in cells if c.opponent == opponent)
    # Ambiguous positions and inference variants are gaps on the report's curve.
    positions = Counter(
        (p.line or "", p.config, p.at[clock])
        for p in page.players
        if p.placed and clock and clock in p.at
    )
    candidates: dict[_MarkKey, list[int]] = defaultdict(list)
    for i in sorted(by_subject):
        candidates[_mark_key(page.players[i])].append(i)
    for key, matched in candidates.items():
        first = matched[0]
        player = page.players[first]
        if any(page.players[i].config != player.config for i in matched):
            continue
        same_position = (
            positions[player.line or "", player.config, player.at[clock]]
            if clock and clock in player.at
            else len(matched)
        )
        if same_position == 1:
            values[key] = _Evaluated(
                by_subject[first].value,
                player.at.get(clock) if clock else None,
                config=player.config,
            )
    return values


def _source_name(storage: Storage) -> str:
    """The source as a person names it: a directory's path or a bucket's URI, else its name."""
    if isinstance(storage, DirectoryStorage):
        return str(storage.root)
    if isinstance(storage, S3Storage):
        return storage.uri("").rstrip("/")
    return storage.name


def _included_training(
    source: RunListing,
    includes: Sequence[Include],
    *,
    selection: MetricSelection,
) -> list[RunData]:
    """Read training runs named by `Report.include`."""
    extra: list[RunData] = []
    seen: set[str] = set()
    for inc in includes:
        for d in source.declarations:
            if (
                d.file.experiment != inc.experiment
                or d.file.kind == "evaluation"
                or (inc.jobs and d.file.job_name not in inc.jobs)
                or d.key in seen
            ):
                continue
            seen.add(d.key)
            extra.append(
                read_located(
                    source.storage,
                    d,
                    source.keys,
                    selection=selection,
                )
            )
    return extra


def _start_offsets(source: RunListing, trained: Sequence[RunData]) -> dict[str, dict[str, float]]:
    """Resolve each warm-started run's clock offsets from its `start` checkpoint."""
    by_key = {run.key: run for run in trained}
    parents: dict[tuple[str, str], list[LocatedRun]] = defaultdict(list)
    for located in source.declarations:
        if located.file.kind != "evaluation":
            parents[located.file.experiment, located.name].append(located)
    offsets: dict[str, dict[str, float]] = {}
    for run in trained:
        if run.file is None or not run.file.start:
            continue
        parts = run.file.start.split("/", 2)
        if len(parts) != 3:
            continue
        parent_exp, parent_run, cp_file = parts
        candidates = parents.get((parent_exp, parent_run), [])
        if len(candidates) != 1:
            continue
        (parent,) = candidates
        if parent.key not in by_key:
            by_key[parent.key] = read_located(
                source.storage, parent, source.keys, metrics=frozenset()
            )
        checkpoint = next(
            (cp for cp in reversed(by_key[parent.key].checkpoints) if cp.file == cp_file), None
        )
        if checkpoint is None:
            continue
        clocks = {c.name for c in run.clocks} | {"running_hours"}
        shift = {clock: float(value) for clock, value in checkpoint.at.items() if clock in clocks}
        if shift:
            offsets[run.key] = shift
    return offsets


def build_page(
    experiment: str, declaration: ExperimentDeclaration | None, source: RunListing | Storage
) -> Page:
    """Build a report from captured declarations and stored evidence.

    Raises ValueError when the source has no runs for the experiment.
    """
    listing = source if isinstance(source, RunListing) else RunListing.read(source)
    storage = listing.storage
    report = (declaration.report if declaration else None) or DEFAULT_REPORT
    origin = declaration.origin if declaration else None
    wanted = declaration.tournaments if declaration else ()
    selection = run_metrics_selection(report, include_other=report.other_metrics)
    data = read_all(listing, experiment, selection=selection)
    if not data and not report.has_narrative():
        held = sorted({run.file.experiment for run in listing.declarations})
        raise ValueError(
            f"no runs of {experiment!r} in {_source_name(storage)}"
            + (f"; it holds {', '.join(held)}" if held else "; it holds no runs")
        )
    trained = [run for run in data if run.file is None or run.file.kind != "evaluation"]
    has_evals = (
        len(trained) < len(data) or bool(wanted) or any(inc.tournaments for inc in report.include)
    )
    included = _included_training(listing, report.include, selection=selection)
    existing = {run.key for run in trained}
    trained.extend(run for run in included if run.key not in existing)
    offsets = _start_offsets(listing, trained) if report.displace_starts else {}
    if has_evals:
        # Only reports with evaluations need to construct experiment state.
        from etude.experiment_state import state_of  # noqa: PLC0415

        state = state_of(data, experiment, scoped=listing.scoped)
        evals = _read_evals(listing, state, report, wanted, offsets=offsets)
    else:
        _, eval_notes = _selections((), report, outside=False)
        evals = _Evals(notes=eval_notes)
    # Blocks arrive as they are sealed, so a run with no recorded end shows what it played so far.
    unended = [
        run.name
        for run in data
        if run.file and run.file.kind == "evaluation" and run.outcome is None
    ]
    partial = (
        (f"Partial results: no recorded end yet for {', '.join(unended)}.",) if unended else ()
    )
    page = _assemble(
        experiment,
        storage,
        report,
        origin,
        partial,
        trained,
        evals,
        offsets=offsets,
        scoped=listing.scoped,
        selection=selection,
    )
    if not report.other_metrics and any(run.rows for run in trained) and page.headline() is None:
        # Named reports discard ungrouped columns. Retain only the first drawable summary.
        return page.model_copy(update={"ungrouped_metric": _ungrouped_metric(listing, page)})
    return page


def _ungrouped_metric(source: RunListing, page: Page) -> str | None:
    named, timers = set(page.report.keys()), _flames(page.report)
    clock = page._report_clock()
    keys: list[str] = []
    values: list[float] = []
    records = (
        r
        for r in source.declarations
        if r.file.experiment == page.experiment and r.file.kind != "evaluation"
    )
    for located in records:
        if clock not in BUILT_IN_NAMES and not any(c.name == clock for c in located.file.clocks):
            continue
        # Project individual block headers. Once a key has values, later runs
        # need only that key and earlier candidates that may have been gaps.
        run = read_located(
            source.storage,
            located,
            source.keys,
            metrics=frozenset(keys),
            prefixes=() if values else ("",),
        )
        logged = run.metrics()
        if not values:
            keys = list(
                dict.fromkeys(
                    [*keys, *(k for k in logged if k not in named and not k.startswith(timers))]
                )
            )
        present = set(logged)
        with run._reading_blocks():
            for i, key in enumerate(keys):
                if key not in present:
                    continue
                trace = Trace.from_buckets(run.name, run.chart(key, clock, BUCKETS))
                if (latest := trace.latest(log=False)) is not None:
                    if i < len(keys) - 1:
                        del keys[i + 1 :]
                        values.clear()
                    values.append(latest)
                    break
    return f"{keys[-1]} {format_value_range(values)}" if values else None


def _flames(report: Report) -> tuple[str, ...]:
    return tuple(
        dict.fromkeys(
            panel.prefix for panel in report.all_metric_panels() if isinstance(panel, Flame)
        )
    )


def run_metrics_selection(report: Report, *, include_other: bool = True) -> MetricSelection:
    """Bounded metric selector for reports and live run projections."""
    return MetricSelection(
        declared=frozenset(report.keys()),
        prefixes=_flames(report),
        other_limit=MAX_OTHER_METRICS if include_other else 0,
    )


def _omitted_metrics_note(selection: MetricSelection | None) -> tuple[str, ...]:
    if selection is None or not selection.omitted_other:
        return ()
    shown = len(selection.kept_other)
    total = shown + len(selection.omitted_other)
    return (
        f"Showing {shown} of {total} ungrouped metrics; declare Series panels in report()"
        " or read all metrics with etude.train.read.",
    )


class CardTrace(Trace):
    """A job line, with the run's display address when the line represents a seed."""

    run: str | None = None


class CardChart(Record):
    """The measured curve on an experiment card and its formatted endpoint."""

    kind: Literal["evaluation", "training"]
    title: str
    metric: str
    value: str
    clock: str
    unit: str = ""
    log: bool = False
    range: tuple[float, float] | None = None
    reference: float | None = None
    baseline: tuple[int, ...] = ()
    series: tuple[CardTrace, ...]


class Headline(Record):
    """One run's card curves and latest metrics, ranked across runs on the report clock."""

    order: int
    title: str
    clock: str
    unit: str = ""
    log: bool = False
    job: str | None = None
    # A Series keeps the declared key order even if this run never logged some keys.
    # Earlier projections can omit keys until startup reconciliation replaces them.
    keys: tuple[str, ...] = ()
    curves: dict[str, Trace]

    def latest(self) -> list[str]:
        """Latest value of each drawable metric, labelled for the run table."""
        values = []
        for key, trace in self.curves.items():
            if (value := trace.latest(log=self.log)) is not None:
                values.append(f"{key} {value:.4g} {self.unit}".rstrip())
        return values


def _preview_panels(report: Report, data: Training, clock: str) -> tuple[MetricPanel, ...]:
    """Authored ML panels followed by the first drawable ungrouped metric on this clock."""
    if report.other_metrics:
        named, timers = set(report.keys()), _flames(report)
        measured = data.series.get(clock, {})
        for key in data.metrics:
            if key in named or key.startswith(timers):
                continue
            if any(trace.latest(log=False) is not None for trace in measured.get(key, ())):
                return (*report.ml, Series(title=key, keys=(key,)))
    return report.ml


def _headline(report: Report, data: Training, clock: str, *, job: str | None) -> Headline | None:
    measured = data.series.get(clock, {})
    # Runs share declaration order, including the slot reserved for ungrouped metrics.
    for order, panel in enumerate(_preview_panels(report, data, clock)):
        if not isinstance(panel, Series):
            continue
        log = panel.scale == "log"
        curves = {key: measured[key][0] for key in panel.keys if key in measured}
        if not any(trace.latest(log=log) is not None for trace in curves.values()):
            continue
        return Headline(
            order=order,
            title=panel.title,
            clock=clock,
            unit=panel.unit,
            log=log,
            job=job,
            keys=panel.keys,
            curves=curves,
        )
    return None


@dataclass(frozen=True)
class RunCharts:
    payload: str
    overview: str
    headline: Headline | None


def _overview(page: Page) -> Page:
    # Diagnostics can occupy either slot. At most the first two measured metric
    # groups can appear, regardless of which diagnostics the report renderer draws.
    training = page.training
    panels = _preview_panels(page.report, training, page._report_clock())
    report = page.report.model_copy(update={"ml": panels})
    logged = set(training.metrics)
    groups = [
        p.keys
        for p in (*report.ml, *report.perf)
        if isinstance(p, Series | Counters) and not logged.isdisjoint(p.keys)
    ]
    keys = {k for group in groups[:2] for k in group}
    preview = training.model_copy(
        update={
            "metrics": tuple(k for k in training.metrics if k in keys),
            "series": {
                clock: {k: trace for k, trace in traces.items() if k in keys}
                for clock, traces in training.series.items()
            },
            "bands": {},  # Run charts draw one seed.
        }
    )
    return page.model_copy(update={"report": report, "training": preview})


def run_chart_data(
    storage: Storage,
    data: RunData,
    report: Report,
    clock: str,
    *,
    selection: MetricSelection | None = None,
) -> RunCharts:
    """Project the full run and the card from one reading of its bucketed curves."""
    # A run page draws every recorded metric (up to MAX_OTHER_METRICS ungrouped),
    # so its overview and headline also fall back to metrics no panel names.
    report = report.model_copy(update={"other_metrics": True})
    effective = selection or run_metrics_selection(report, include_other=True)
    page = _assemble(
        data.experiment, storage, report, None, (), [data], _Evals(), selection=effective
    )
    job = (data.file.job_name or data.file.job) if data.file else None
    return RunCharts(
        _payload(page.model_dump(mode="json") | {"run_charts": True}),
        _payload(_overview(page).model_dump(mode="json") | {"run_charts": True}),
        _headline(report, page.training, clock, job=job),
    )


def render_overview(charts: str, beside: str) -> str:
    return f'<div class="run-overview"><div>{charts}</div><aside>{beside}</aside></div>'


def render_run(address: str, charts: str, heading: str, beside: str) -> str:
    """Show already-indexed chart data alongside the current run status."""
    return _inline(
        address,
        charts,
        heading,
        beside=beside,
        sections=(("charts", "Charts"),)
        if beside
        else (("charts", "Charts"), ("performance", "Performance")),
    )


def _build_article(experiment: str, report: Report) -> Article | None:
    if not report.has_narrative():
        return None
    slugs: dict[str, int] = {}
    toc: list[Heading] = []
    eval_cursor = len(report.evals)
    metric_cursor = 0
    lead_block: ArticleBlock | None = None
    if report.lead is not None:
        if isinstance(
            report.lead, Curve | Matrix | Scorecard | Ranking | Crosstable | Anchors | Leaderboard
        ):
            lead_block = ArticleBlock(
                kind="eval",
                panel_index=eval_cursor,
                caption=report.lead.caption,
            )
            eval_cursor += 1
        elif isinstance(report.lead, Series | Counters | Flame | Pace | Elapsed | Attempts):
            lead_block = ArticleBlock(
                kind="metric",
                metric_index=metric_cursor,
                caption=report.lead.caption,
            )
            metric_cursor += 1

    blocks: list[ArticleBlock] = []
    first_markdown = True
    for item in report.body:
        if isinstance(item, Markdown):
            rendered = render_markdown(
                item.text,
                seen_slugs=slugs,
                strip_first_h1=first_markdown,
            )
            first_markdown = False
            toc.extend(rendered.headings)
            if rendered.html:
                blocks.append(ArticleBlock(kind="markdown", html=rendered.html))
        elif isinstance(item, Snippet):
            blocks.append(
                ArticleBlock(
                    kind="snippet",
                    label=item.label,
                    source=item.source,
                    language=item.language,
                )
            )
        elif isinstance(
            item, Curve | Matrix | Scorecard | Ranking | Crosstable | Anchors | Leaderboard
        ):
            blocks.append(ArticleBlock(kind="eval", panel_index=eval_cursor, caption=item.caption))
            eval_cursor += 1
        elif isinstance(item, Series | Counters | Flame | Pace | Elapsed | Attempts):
            blocks.append(
                ArticleBlock(kind="metric", metric_index=metric_cursor, caption=item.caption)
            )
            metric_cursor += 1

    return Article(
        title=report.resolved_title(experiment),
        summary=report.resolved_summary(),
        tier=report.tier,
        authorship=report.resolved_authorship(),
        published_at=report.published_at,
        verdict=report.verdict,
        inquiries=tuple(
            RelatedInquiry(slug=slug, title=slug, url=f"/inquiries/{slug}")
            for slug in report.inquiries
        ),
        tags=report.tags,
        sources=tuple(
            RelatedReport(
                experiment=source,
                title=source,
                report_url=f"/reports/{source}",
            )
            for source in report.sources
        ),
        revisit=report.revisit,
        colab_url=report.colab_url,
        toc=tuple(toc),
        lead=lead_block,
        blocks=tuple(blocks),
    )


def _assemble(
    experiment: str,
    storage: Storage,
    report: Report,
    origin: str | None,
    notes: tuple[str, ...],
    trained: Sequence[RunData],
    evals: _Evals,
    *,
    offsets: Mapping[str, Mapping[str, float]] = {},
    scoped: bool = True,
    selection: MetricSelection | None = None,
) -> Page:
    measured = training(
        trained, prefixes=_flames(report), offsets=offsets, scoped=scoped, selection=selection
    )
    if "ml" not in report.model_fields_set:
        # Defaults offer the RL metrics that exist; explicit panels still
        # diagnose missing keys, including a misspelt metric name.
        report = report.model_copy(
            update={
                "ml": tuple(
                    panel.model_copy(update={"keys": kept_keys})
                    for panel in report.ml
                    if isinstance(panel, Series | Counters)
                    and (kept_keys := tuple(key for key in panel.keys if key in measured.metrics))
                )
            }
        )
    return Page(
        experiment=experiment,
        source=_source_name(storage),
        report=report,
        origin=origin,
        notes=(*notes, *_omitted_metrics_note(selection), *_without_hours(trained), *evals.notes),
        training=measured,
        scores=evals.scores or report.scores(),
        selections=evals.selections,
        drawn=evals.drawn,
        panel_selections=tuple(
            _panel_selection(panel.matches, evals.selections) for panel in report.all_eval_panels()
        ),
        players=evals.players,
        environments=evals.environments,
        commits=evals.commits,
        cells=evals.cells,
        points=evals.points,
        scorecards=evals.scorecards,
        leaderboards=evals.leaderboards,
        coverage=evals.coverage,
        failures=evals.failures,
        latest_result_ms=evals.latest_result_ms,
        absent=evals.absent,
        article=_build_article(experiment, report),
    )


def _without_hours(trained: Sequence[RunData]) -> tuple[str, ...]:
    """A note naming the runs whose checkpoints lack Etude's clocks, and why.

    A checkpoint saved before Etude recorded them gets them from its run's
    attempt records (`etude.train.read`); without those it stands nowhere on
    them, so an axis or a seat on one leaves it out.
    """
    lacking = [
        run
        for run in trained
        if any(clock not in saved.at for saved in run.checkpoints for clock in BUILT_IN_NAMES)
    ]
    if not lacking:
        return ()
    unread = [run.name for run in lacking if not run.writers]
    why = (
        f" The attempt records (metrics/WRITER.json) of {', '.join(unread)} are not in this"
        " source to derive them from."
        if unread
        else ""
    )
    return (
        f"No {' or '.join(BUILT_IN_NAMES)} for some checkpoints of"
        f" {', '.join(run.name for run in lacking)}, saved before Etude recorded these clocks:"
        f" charts and seats on them leave those checkpoints out.{why}",
    )


@dataclass(frozen=True)
class _Evals:
    """The evals half of a page, empty for an experiment with no eval run and no eval()."""

    scores: tuple[Score, ...] = ()
    selections: tuple[Selection, ...] = ()
    drawn: tuple[Drawn, ...] = ()
    players: tuple[Placement, ...] = ()
    environments: tuple[EnvironmentLabel, ...] = ()
    commits: tuple[Commit, ...] = ()
    cells: tuple[Cell, ...] = ()
    points: tuple[Point, ...] = ()
    scorecards: Scorecards = Scorecards()
    leaderboards: dict[str, dict[str, JsonValue]] = field(default_factory=dict)
    coverage: tuple[Coverage, ...] = ()
    failures: tuple[Failure, ...] = ()
    latest_result_ms: int | None = None
    absent: tuple[Absent, ...] = ()
    notes: tuple[str, ...] = ()


def _read_evals(
    source: RunListing,
    state: ExperimentState,
    report: Report,
    wanted: Sequence[Tournament],
    *,
    offsets: Mapping[str, Mapping[str, float]] = {},
) -> _Evals:
    # Only reports with evaluations load the evaluation query code.
    from etude.eval.query import _open_statsdb  # noqa: PLC0415

    held, refused = _held_tournaments(wanted, state, source, includes=report.include)
    # Blocks may come from workers: run only rollup SQL the report's declaration states.
    approved = frozenset(rollup.digest for each in wanted for rollup in each.definition.rollups)
    if any(inc.tournaments or inc.jobs for inc in report.include):
        scoped_listing, extra_exps, cache_suffix = _included_statsdb_listing(
            source, state.experiment, report.include
        )
        db = _open_statsdb(
            state.experiment,
            scoped_listing,
            approved=approved,
            extra_experiments=extra_exps,
            cache_suffix=cache_suffix,
        )
    else:
        db = _open_statsdb(state.experiment, source, approved=approved)
    try:
        saved = _saved_checkpoints(db, offsets=offsets)
        players, placement, unplaced_checkpoints = _players(
            db,
            saved,
            {(run.stored.key if run.stored else run.name): run.line for run in state.runs},
            offsets=offsets,
        )
        outside = _load(db, held)
        commits = _commits(db)
        selections, notes = _selections(held, report, outside=outside)
        environments = _environments(db, held)
        place = {identity: number for number, identity in enumerate(environments)}
        player_ids = {player.key: i for i, player in enumerate(players)}
        held_idx = _held_index(db, held, player_ids, [p.key for p in players if p.placed], place)
        failures = _failures(db, held, player_ids, place)
        seated = _seated_checkpoints(held, selections, saved, offsets=offsets)
        scored = _score_evals(
            db, selections, player_ids, place, commits, report, seated, failures, held_idx,
            {place[key]: e.scenarios for key, e in environments.items() if e.scenarios is not None},
        )  # fmt: skip
        cells, hidden_cells = _newest_environment(
            (_without_environment(cell), cell.environment, cell) for cell in scored.cells
        )
        points, hidden_points = _newest_environment(
            (key, point.environment, point) for key, point in scored.points
        )
        latest = db.sql("select max(wall_ms) from matches").fetchone()
        evals = _Evals(
            scores=scored.scores,
            selections=tuple(selections),
            drawn=tuple(held_idx.drawn(selection, held) for selection in selections),
            players=tuple(players),
            environments=tuple(
                EnvironmentLabel(
                    name=f"{e.name} · scenarios {e.scenarios.identity[:8]}"
                    if e.scenarios is not None
                    else e.name,
                    config=e.config,
                )
                for e in environments.values()
            ),
            commits=commits,
            cells=tuple(c for c in cells if players[c.subject].placed or c.is_anchor(players)),
            scorecards=scored.scorecards,
            leaderboards=scored.leaderboards,
            points=(
                *points,
                *(
                    point
                    for selection in seated.values()
                    for point in selection.checkpoints.values()
                    if point.gap is not None or point.failed or point.unplayed
                ),
            ),
            coverage=_coverage(saved, held, _outside_played(db, players)),
            failures=failures,
            latest_result_ms=None if latest is None else latest[0],
            absent=scored.absent,
        )
        score_notes = _score_notes(
            evals, report, unplaced_checkpoints, hidden_cells, hidden_points, scored.overlaps
        )
        return replace(evals, notes=(*refused, *placement, *notes, *score_notes, *scored.notes))
    finally:
        db.close()


def _included_statsdb_listing(
    source: RunListing,
    experiment: str,
    includes: Sequence[Include],
) -> tuple[RunListing, tuple[str, ...], str]:
    """Select only `experiment`'s keys plus the included runs/tournaments for a scoped statsdb."""
    selected = {
        key: source.objects[key]
        for run in source.declarations
        if run.file.experiment == experiment
        for folder in run.folders
        for key in under(source.keys, folder)
    }
    for inc in includes:
        selected.update(_included_files(source, inc, training=True))
    digest = hashlib.sha256(
        json.dumps([inc.model_dump(mode="json") for inc in includes], sort_keys=True).encode()
    ).hexdigest()[:12]
    scoped = source.subset(selected)
    extra = tuple(dict.fromkeys(inc.experiment for inc in includes if inc.experiment != experiment))
    return scoped, extra, f"inc-{digest}"


def _included_files(
    source: RunListing, include: Include, *, training: bool
) -> dict[str, str | None]:
    """Files for selected tournaments, plus learner identity and checkpoints for statsdb."""
    selected: dict[str, str | None] = {}
    for run in source.declarations:
        if run.file.experiment != include.experiment:
            continue
        evaluation = run.file.kind == "evaluation"
        if evaluation:
            name = run.file.name
            if not any(
                name == t or (name.startswith(f"{t}-") and len(name) == len(t) + 13)
                for t in include.tournaments
            ):
                continue
        elif not training or (include.jobs and run.file.job_name not in include.jobs):
            continue
        for folder in run.folders:
            for key in under(source.keys, folder):
                rel = key[len(folder) :]
                if (
                    evaluation
                    or rel == "run.json"
                    or (rel.startswith("checkpoints/") and rel.endswith(".json"))
                ):
                    selected[key] = source.objects[key]
    return selected


@dataclass(frozen=True)
class _HeldTournament:
    """One tournament: every match it calls for, with seating and tags, the held checkpoints
    its relative seats find nothing for, and how far it got."""

    name: str
    experiment: str
    tournament: Tournament
    schedule: tuple[Scheduled, ...]
    gaps: tuple[Gap, ...]
    played: Played


def _held_tournaments(
    asked: Sequence[Tournament],
    state: ExperimentState,
    source: RunListing,
    *,
    includes: Sequence[Include] = (),
) -> tuple[list[_HeldTournament], tuple[str, ...]]:
    """Each tournament as held so far, and a note for each one drawn otherwise than asked.

    A tournament `eval_jobs(state)` returns is what it wants now; any other the
    experiment's eval runs hold is everything they were held for. Where
    `eval_jobs(state)` now defines one otherwise than its eval runs were held
    with, such as a later revision of its file with another environment
    digest, the page draws what they recorded: reading needs no agreement,
    only scheduling new games (`etude eval`) does.
    """
    # Load evaluation queries only where used, as in `_read_evals`.
    from etude.eval.records import TournamentRun, assemble  # noqa: PLC0415
    from etude.eval.tournament import StoredRuns, played  # noqa: PLC0415
    from etude.experiment_state import read_tournament_lines  # noqa: PLC0415

    wanted: dict[str, Tournament] = {}
    for tournament in asked:
        wanted.setdefault(tournament.definition.name, tournament)
    refused: list[str] = []
    # Read once for every tournament drawn: a page plays nothing, so nothing changes meanwhile.
    experiment = state.experiment
    runs = StoredRuns.read(experiment, source)
    for name, held in runs.tournaments.items():
        try:
            recorded = assemble(held)
        except EtudeError as error:
            wanted.pop(name, None)
            refused.append(
                f"Tournament {name} is not shown: its eval runs disagree ({error.code})."
            )
            continue
        requested = wanted.get(name)
        if requested is not None:
            try:
                assemble([*held, TournamentRun(tournament=requested.definition)])
                continue
            except EtudeError as error:
                refused.append(
                    f"Tournament {name} is drawn as its eval runs recorded it:"
                    f" eval_jobs(state) now defines it otherwise ({error.code})."
                )
        wanted[name] = recorded
    held_tournaments: dict[str, _HeldTournament] = {}

    def add_tournaments(definitions: dict[str, Tournament], stored: StoredRuns) -> None:
        lines = read_tournament_lines(source, state, definitions.values())
        for name, given in sorted(definitions.items()):
            if name in held_tournaments:
                continue
            try:
                found = played(
                    given.definition,
                    experiment=stored.experiment,
                    checkpoints=given.checkpoints,
                    enter=given.entrants,
                    lines=lines,
                    runs=stored,
                )
            except EtudeError as error:
                label = (
                    f"Tournament {name}"
                    if stored is runs
                    else f"Included tournament {name} ({stored.experiment})"
                )
                refused.append(f"{label} is not shown: it is refused ({error.code}).")
                continue
            tournament, gaps = given.resolve(lines, experiment=stored.experiment)
            held_tournaments[name] = _HeldTournament(
                name, stored.experiment, tournament, tuple(tournament.schedule()), gaps, found
            )

    add_tournaments(wanted, runs)
    for inc in includes:
        if not inc.tournaments:
            continue
        inc_objects = _included_files(source, inc, training=False)
        if not inc_objects:
            continue
        inc_listing = source.subset(inc_objects)
        inc_runs = StoredRuns.read(inc.experiment, inc_listing)
        inc_wanted: dict[str, Tournament] = {}
        for t_name in inc.tournaments:
            held_runs = inc_runs.tournaments.get(t_name)
            if not held_runs:
                continue
            try:
                inc_wanted[t_name] = assemble(held_runs)
            except EtudeError as error:
                refused.append(
                    f"Included tournament {t_name} ({inc.experiment}) is not shown:"
                    f" its eval runs disagree ({error.code})."
                )
        add_tournaments(inc_wanted, inc_runs)
    return list(held_tournaments.values()), tuple(refused)


def _players(
    db: duckdb.DuckDBPyConnection,
    saved: dict[tuple[str, str], _Saved],
    lines: dict[str, str],
    *,
    offsets: Mapping[str, Mapping[str, float]] = {},
) -> tuple[list[Placement], tuple[str, ...], list[int]]:
    """Every player seated, placed by its seat, else by the training run that saved it;
    with placement notes and the indices of checkpoints lacking a position.

    `lines` gives each training run's line. Where seat and training record
    differ on a clock, the seat's value is drawn: it is what the evaluation
    declared. Where seats disagree, on an `at` or a line, the latest is
    drawn, so a later evaluation corrects a wrong one.
    """
    found = db.sql(
        "select player, names, kind, config, checkpoint, artifact, seated_at, lines"
        " from players order by player"
    ).fetchall()
    players: list[Placement] = []
    notes: list[str] = []
    unplaced_checkpoints: list[int] = []
    for key, names, kind, config, checkpoint, artifact, given, named in found:
        name = "/".join(json.loads(names))
        bound = saved.get((checkpoint, artifact))
        offset = offsets.get(bound.run) if bound is not None else None
        recorded = {} if bound is None else bound.at
        seated_at: list[dict[str, float]] = json.loads(given)
        seated = shift_clocks(_merged(seated_at), offset)
        if _disagree(seated_at):
            earlier = "; ".join(_described(each) for each in seated_at if each != seated)
            notes.append(
                f"{name} is drawn at {_described(seated)}, as its latest seat says;"
                f" earlier seats said {earlier}."
            )
        seat_lines: list[str] = json.loads(named)
        line = seat_lines[0] if seat_lines else None
        if len(seat_lines) > 1:
            notes.append(
                f"{name} follows {line}, as its latest seat says;"
                f" earlier seats said {', '.join(seat_lines[1:])}."
            )
        for clock in sorted(seated.keys() & recorded.keys()):
            if seated[clock] != recorded[clock]:
                notes.append(
                    f"{name}: seated at {clock} {seated[clock]:g};"
                    f" its training record says {recorded[clock]:g}."
                )
        if (
            kind in {"model", "composition"}
            and checkpoint is not None
            and bound is None
            and not seated
        ):
            unplaced_checkpoints.append(len(players))
        at = recorded | seated
        players.append(
            Placement(
                key=key,
                name=name,
                run=None if bound is None else bound.run,
                ordinal=None if bound is None else bound.ordinal,
                config=json.dumps(json.loads(config or "{}"), sort_keys=True),
                at=at,
                # A run read after the training runs were is its own line until the next build.
                line=line if line is not None or bound is None else lines.get(bound.run, bound.run),
                placed=bound is not None or bool(at),
            )
        )
    return players, tuple(notes), unplaced_checkpoints


def _merged(seated_at: list[dict[str, float]]) -> dict[str, float]:
    """Where seats put a player, latest first: their `at`s merged, the latest winning, so a
    match recorded before Etude's built-in hour clocks agrees with one that also says where
    they stood."""
    merged: dict[str, float] = {}
    for at in reversed(seated_at):
        merged.update(at)
    return merged


def _disagree(seated_at: list[dict[str, float]]) -> bool:
    """Whether two `at`s give a clock they both name different values."""
    seen: dict[str, float] = {}
    for at in seated_at:
        if any(seen.get(clock, value) != value for clock, value in at.items()):
            return True
        seen.update(at)
    return False


def _described(at: dict[str, float]) -> str:
    return ", ".join(f"{clock} {value:g}" for clock, value in sorted(at.items()))


@dataclass(frozen=True)
class _Saved:
    """The training run's checkpoint a key names, and where the run's clocks stood."""

    run: str
    ordinal: int
    at: dict[str, float]


def _saved_checkpoints(
    db: duckdb.DuckDBPyConnection,
    *,
    offsets: Mapping[str, Mapping[str, float]] = {},
) -> dict[tuple[str, str], _Saved]:
    """Resolve a checkpoint key and digest to its unambiguous producer.

    A run that saved two ordinals under one file name holds one key; it is
    bound to the later.
    """
    # Loaded only while building the evaluation report.
    from etude.eval.query import _CHECKPOINT_PRODUCERS  # noqa: PLC0415

    found = db.sql(_CHECKPOINT_PRODUCERS).fetchall()
    return {
        (key, artifact): _Saved(run, ordinal, shift_clocks(json.loads(at), offsets.get(run)))
        for key, artifact, run, _, ordinal, at in found
    }


@dataclass(frozen=True, order=True)
class _HeldFor:
    """A seating of a tournament held for one checkpoint, by the checkpoint's key, encoded."""

    tournament: str
    seating: str
    checkpoint: str


@dataclass(frozen=True)
class _SeatedCheckpoints:
    checkpoints: dict[str, Point]
    scheduled: dict[_SeatedMatch, set[str]]


def _seated_checkpoints(
    held: Sequence[_HeldTournament],
    selections: Sequence[Selection],
    saved: dict[tuple[str, str], _Saved],
    *,
    offsets: Mapping[str, Mapping[str, float]] = {},
) -> dict[int, _SeatedCheckpoints]:
    """Locate each selection's held checkpoints and the matches called for them."""
    # Load evaluation queries only where used, as in `_read_evals`.
    from etude.eval.query import _SeatedMatch  # noqa: PLC0415
    from etude.eval.records import player_checkpoint  # noqa: PLC0415

    refs = {str(ref.key): ref for each in held for ref in each.tournament.checkpoints}
    scheduled: dict[_HeldFor, set[_SeatedMatch]] = {}
    failed_matches: dict[_HeldFor, set[str]] = {}
    unplayed_matches: dict[_HeldFor, set[str]] = {}
    for each in held:
        failed_keys = {match.key for match in each.played.failed}
        new_keys = {match.key for match in each.played.new}
        environment = each.tournament.definition.environment.identity
        for called in each.schedule:
            if called.seating is None:
                continue
            held_for = called.checkpoint
            if held_for is None:
                leaf = player_checkpoint(called.match.players[0])
                if leaf is None:
                    continue
                held_for = leaf.key
                refs.setdefault(str(held_for), leaf)
            key = _HeldFor(each.name, called.seating, str(held_for))
            matches = scheduled.setdefault(key, set())
            match = called.match.key
            if match in failed_keys:
                failed_matches.setdefault(key, set()).add(match)
            if match in new_keys:
                unplayed_matches.setdefault(key, set()).add(match)
            if len(called.match.players) >= 2:
                first, second = called.match.players[:2]
                matches.add(_SeatedMatch(environment, match, first.key, second.key))
    gaps = {
        _HeldFor(each.name, gap.seating, str(gap.checkpoint)): gap
        for each in held
        for gap in each.gaps
    }
    one_seed = {
        (each.name, seating.name)
        for each in held
        if isinstance(each.tournament.definition, Benchmark)
        for seating in each.tournament.definition.seatings
        if seating.seeds == "one"
    }
    by_seating: dict[str, list[_HeldFor]] = {}
    for key in scheduled.keys() | gaps.keys():
        by_seating.setdefault(key.seating, []).append(key)
    seated: dict[int, _SeatedCheckpoints] = {}
    for number, selection in enumerate(selections):
        if not _seated(selection):
            continue
        matched = {
            key
            for part in _parts(selection)
            if part.seating is not None
            for key in by_seating.get(part.seating, ())
            if part.tournament in (None, key.tournament)
        }
        chosen: dict[str, list[_HeldFor]] = {}
        for key in sorted(matched):
            chosen.setdefault(key.checkpoint, []).append(key)
        selected = seated[number] = _SeatedCheckpoints(checkpoints={}, scheduled={})
        for checkpoint, here in chosen.items():
            ref = refs[checkpoint]
            place = saved.get((checkpoint, ref.artifact.sha256 or ""))
            offset = offsets.get(place.run) if place is not None else None
            at = shift_clocks(ref.at, offset) if ref.at else ({} if place is None else place.at)
            selected.checkpoints[checkpoint] = Point(
                selection=number,
                run=None if place is None else place.run,
                ordinal=None if place is None else place.ordinal,
                line=ref.line,
                at=at,
                whole=any((key.tournament, key.seating) in one_seed for key in here),
                gap=next((gaps[key] for key in here if key in gaps), None),
                failed=len({match for key in here for match in failed_matches.get(key, ())}),
                unplayed=len({match for key in here for match in unplayed_matches.get(key, ())}),
            )
            for key in here:
                for seated_match in scheduled.get(key, ()):
                    selected.scheduled.setdefault(seated_match, set()).add(checkpoint)
    return seated


def _parts(selection: Selection) -> tuple[Matches, ...]:
    """What a selection names, as panels name matches: none for the matches outside."""
    if isinstance(selection, OutsideTournaments):
        return ()
    return selection if isinstance(selection, tuple) else (selection,)


def _seated(selection: Selection) -> bool:
    """Whether every part of a selection names a seating, so it is drawn as seated."""
    parts = _parts(selection)
    return bool(parts) and all(part.seating is not None for part in parts)


def _panel_selection(
    wanted: Matches | tuple[Matches, ...] | None, selections: Sequence[Selection]
) -> PanelSelection:
    """The selection a panel naming `wanted` draws: the control's with none, or naming
    no part; else the one `_selections` made for it, or the one its parts fit."""
    if wanted is None or wanted == Matches():
        return PanelSelection(control=True)
    if wanted in selections:
        return PanelSelection(selection=selections.index(wanted))
    if isinstance(wanted, tuple):
        return PanelSelection()
    fits = next(
        (
            i
            for i, s in enumerate(selections)
            if isinstance(s, Matches)
            and wanted.tournament in (None, s.tournament)
            and (s.seating, s.tag) == (wanted.seating, wanted.tag)
        ),
        None,
    )
    return PanelSelection(selection=fits)


def _load(db: duckdb.DuckDBPyConnection, held: Sequence[_HeldTournament]) -> bool:
    """Temp tables `compare` selects rows by; whether any match was held outside a tournament.

    `_page_held` (view, tournament, run, match): for view '', each delivered
    match and the eval run whose rows count, under tournament '' for those an
    eval run held outside any (`OutsideTournaments`); for a commit, each match
    as played at it (`_commits`).
    """
    # Load evaluation queries only where used, as in `_read_evals`.
    from etude.eval.block import stage  # noqa: PLC0415

    stage(
        db,
        "_page_held",
        {"view": "VARCHAR", "tournament": "VARCHAR", "run": "VARCHAR", "match": "VARCHAR"},
        [["", each.name, d.run, d.match.key] for each in held for d in each.played.delivered],
    )
    # Each match an eval run delivered outside a tournament, once per environment from its
    # latest record (`matches.newest`), as a tournament counts its own.
    db.execute(
        """
        insert into _page_held
        select '', '', m.run, m.match from matches m join runs r using (run)
        where m.newest = 1 and (r.environment, m.match) in (
            select e.environment, d.match from matches d join runs e using (run)
            where d.state = 'done' and e.tournament is null
        )
        """
    )
    found = db.sql("select count(*) from runs where tournament is null").fetchone()
    return found is not None and found[0] > 0


def _commits(db: duckdb.DuckDBPyConnection) -> tuple[Commit, ...]:
    """Each commit's view in `_page_held`, where the delivered matches were played at several.

    A commit's view holds each delivered match some done record seats it
    in, from the latest such eval run in each environment the latest view
    holds, so it never pools environments the latest view keeps apart.
    """
    db.execute(
        """
        insert into _page_held
        select commit, tournament, run, match from (
            select s.commit, h.tournament, m.run, m.match, row_number() over (
                partition by s.commit, h.tournament, r.environment, m.match order by m.newest
            ) as latest
            from (select h.tournament, h.match, r.environment
                  from _page_held h join runs r using (run) where h.view = '') h
            join matches m on m.match = h.match and m.state = 'done'
            join runs r on r.run = m.run and r.environment = h.environment
            join (select distinct run, match, commit from seats where commit is not null) s
              on s.run = m.run and s.match = m.match
        ) where latest = 1
        """
    )
    found = db.sql(
        "select view, count(distinct (h.tournament, r.environment, h.match))"
        " from _page_held h join runs r using (run)"
        " where view != '' group by view order by view"
    ).fetchall()
    if len(found) < 2:
        db.execute("delete from _page_held where view != ''")
        return ()
    return tuple(Commit(commit=commit, matches=matches) for commit, matches in found)


type _RunMatch = tuple[str, str]
type _ViewSelection = tuple[str | None, int]


@dataclass(frozen=True)
class _Delivery:
    """One delivered match, ranked within its environment (1 is newest)."""

    subject: int
    environment: int
    rank: int


@dataclass(frozen=True)
class _HeldIndex:
    """Match deliveries by view and tournament, with their scheduled seatings and tags."""

    by_view_tournament: dict[tuple[str, str], set[_RunMatch]]
    by_tournament_seating: dict[tuple[str, str], set[str]]
    by_tournament_tag: dict[tuple[str, str], set[str]]
    anchor_matches: set[_RunMatch]
    deliveries: dict[_RunMatch, _Delivery]

    def newest_once(self, pairs: set[_RunMatch]) -> set[_RunMatch]:
        """Each match in `pairs` once per environment, from its newest delivery (`matches.newest`)."""
        best: dict[tuple[int, str], tuple[int, str]] = {}
        for run, match in pairs:
            delivery = self.deliveries[run, match]
            key = (delivery.environment, match)
            prior = best.get(key)
            if prior is None or delivery.rank < prior[0]:
                best[key] = (delivery.rank, run)
        return {(run, match) for (_, match), (_, run) in best.items()}

    def matches(self, selection: Selection, *, view: str) -> set[_RunMatch]:
        """The `(run, match)` pairs a selection counts in `view`."""
        if isinstance(selection, tuple):
            unioned: set[_RunMatch] = set()
            for part in selection:
                unioned.update(self.matches(part, view=view))
            return self.newest_once(unioned)
        if isinstance(selection, OutsideTournaments):
            return set(self.by_view_tournament.get((view, ""), ()))
        if selection.tournament is None:
            pairs = {
                pair
                for held_view, tournament in self.by_view_tournament
                if held_view == view and tournament
                for pair in self._selected(tournament, selection, view)
            }
            return self.newest_once(pairs)
        return self._selected(selection.tournament, selection, view)

    def _selected(self, tournament: str, selection: Matches, view: str) -> set[_RunMatch]:
        pairs = self.by_view_tournament.get((view, tournament), set())
        allowed = self._scheduled(tournament, selection)
        return pairs if allowed is None else {pair for pair in pairs if pair[1] in allowed}

    def _scheduled(self, tournament: str, selection: Matches) -> Collection[str] | None:
        if selection.seating is not None:
            return self.by_tournament_seating.get((tournament, selection.seating), ())
        if selection.tag is not None:
            return self.by_tournament_tag.get((tournament, selection.tag), ())
        return None

    def _parts_in(self, tournament: str, selection: Selection) -> Iterator[Collection[str] | None]:
        """Each matching part's scheduled keys. None selects the whole tournament."""
        for part in _parts(selection):
            if part.tournament in (None, tournament):
                yield self._scheduled(tournament, part)

    def drawn(self, selection: Selection, held: Sequence[_HeldTournament]) -> Drawn:
        return Drawn(
            seated=_seated(selection),
            tournaments=tuple(
                each.name
                for each in held
                if any(keys is None or keys for keys in self._parts_in(each.name, selection))
            ),
        )

    def includes_failure(self, selection: Selection, failure: Failure) -> bool:
        if failure.tournament is None:
            return isinstance(selection, OutsideTournaments)
        return any(
            keys is None or failure.match in keys
            for keys in self._parts_in(failure.tournament, selection)
        )


def _held_index(
    db: duckdb.DuckDBPyConnection,
    held: Sequence[_HeldTournament],
    players: Mapping[str, int],
    placed: Sequence[str],
    environments: Mapping[str, int],
) -> _HeldIndex:
    by_view_tournament: dict[tuple[str, str], set[_RunMatch]] = {}
    deliveries: dict[_RunMatch, _Delivery] = {}
    anchors: set[_RunMatch] = set()
    several_unplaced = len(players) - len(placed) > 1
    # The match key fixes all seats, across runs and commit views.
    for view, tournament, run, match, environment, newest, player, has_placed in db.execute(
        """
        with lineups as (
            select match, min(player) filter (where seat = 0) as first_seat,
                bool_or(player in (select unnest(?::JSON::VARCHAR[]))) as has_placed
            from seats group by match
        )
        select h.view, h.tournament, h.run, h.match, r.environment, m.newest, l.first_seat, l.has_placed
        from _page_held h join runs r using (run) join matches m using (run, match)
        join lineups l using (match)
        """,
        # Bind one string to avoid per-key conversion in DuckDB.
        [json.dumps(placed)],
    ).fetchall():
        pair = (run, match)
        by_view_tournament.setdefault((view, tournament), set()).add(pair)
        deliveries[pair] = _Delivery(
            players[player],
            environments[environment],
            newest if newest is not None else sys.maxsize,
        )
        if not has_placed and several_unplaced:
            anchors.add(pair)
    by_tournament_seating: dict[tuple[str, str], set[str]] = defaultdict(set)
    by_tournament_tag: dict[tuple[str, str], set[str]] = defaultdict(set)
    for each in held:
        for called in each.schedule:
            match = called.match.key
            if called.seating is not None:
                by_tournament_seating[each.name, called.seating].add(match)
            for tag in called.tags:
                by_tournament_tag[each.name, tag].add(match)
    return _HeldIndex(
        by_view_tournament=by_view_tournament,
        by_tournament_seating=by_tournament_seating,
        by_tournament_tag=by_tournament_tag,
        anchor_matches=anchors,
        deliveries=deliveries,
    )


def _selections(
    held: Sequence[_HeldTournament], report: Report, *, outside: bool
) -> tuple[list[Selection], tuple[str, ...]]:
    """Each tournament, the matches outside one, each tag and each seating a panel names;
    and what is amiss."""
    tournaments = dict.fromkeys(each.name for each in held)
    declared_seatings = [
        (each.name, seating)
        for each in held
        if isinstance(each.tournament.definition, Benchmark)
        for seating in each.tournament.definition.seatings
    ]
    tags = sorted({(name, tag) for name, seating in declared_seatings for tag in seating.tags})
    seatings = {
        (tournament, seating.name)
        for name, seating in declared_seatings
        for tournament in (name, None)
    }
    selections: dict[Selection, None] = dict.fromkeys(
        Matches(tournament=name) for name in tournaments
    )
    if outside:
        selections[OutsideTournaments()] = None
    selections.update(dict.fromkeys(Matches(tournament=t, tag=tag) for t, tag in tags))
    notes: list[str] = []
    undeclared = "which no tournament declares."
    for panel in report.all_eval_panels():
        if panel.matches is None:
            continue
        title = f"{type(panel).__name__} panel"
        unknown: list[str] = []
        for chosen in dict.fromkeys(_parts(panel.matches)):
            if chosen.seating is not None and (chosen.tournament, chosen.seating) not in seatings:
                name = repr(chosen.seating)
                if chosen.tournament is not None:
                    name += f" in {chosen.tournament!r}"
                unknown.append(name)
                continue
            if chosen.tournament is not None and chosen.tournament not in tournaments:
                notes.append(f"A {title} names tournament {chosen.tournament!r}, {undeclared}")
            if chosen.tag is not None and not any(
                tag == chosen.tag and chosen.tournament in (None, t) for t, tag in tags
            ):
                notes.append(f"A {title} names tag {chosen.tag!r}, {undeclared}")
                continue
            # A seating or tag named without a tournament covers every tournament holding it.
            if chosen.seating is not None or chosen.tag is not None:
                selections[chosen] = None
        if unknown:
            noun = "seating" if len(unknown) == 1 else "seatings"
            shown = (
                " and ".join(unknown)
                if len(unknown) <= 2
                else f"{', '.join(unknown[:2])} and {len(unknown) - 2} more"
            )
            notes.append(f"A {title} names {noun} {shown}, {undeclared}")
    # Union selections follow their components so result-aware resolution can use
    # the component cells. SQL unions rows before compare computes any statistic.
    selections.update(
        dict.fromkeys(
            panel.matches for panel in report.all_eval_panels() if isinstance(panel.matches, tuple)
        )
    )
    return list(selections), tuple(notes)


def _resolve_matches(
    wanted: Matches, selections: Sequence[Selection], present: set[int]
) -> Matches | None:
    """The selection a union's part counts: itself where the page made it, else one its
    names fit, preferring one with values in this view and score (`present`)."""
    if wanted in selections:
        return wanted
    candidates = [
        (i, s)
        for i, s in enumerate(selections)
        if isinstance(s, Matches)
        and (wanted.tournament is None or s.tournament == wanted.tournament)
        and s.tag == wanted.tag
        and s.seating == wanted.seating
    ]
    return next(
        (s for i, s in candidates if i in present), candidates[0][1] if candidates else None
    )


def _environments(
    db: duckdb.DuckDBPyConnection, held: Sequence[_HeldTournament]
) -> dict[str, Environment]:
    """Each environment the eval runs played in, by identity, the newest latest match first."""
    found = db.sql(
        """
        with played as (
            select r.environment, any_value(r.run) as run, max(m.wall_ms) as latest
            from runs r left join matches m using (run)
            group by r.environment
        )
        select played.environment, e.environment
        from played join kept.environments e using (run)
        order by played.latest desc nulls last, played.environment
        """
    ).fetchall()
    environments = {
        identity: Environment.model_validate_json(encoded) for identity, encoded in found
    }
    # A failure discovered in local runs need not have reached the source yet.
    for each in held:
        if each.played.failed:
            environment = each.tournament.definition.environment
            environments.setdefault(environment.identity, environment)
    return environments


@dataclass(frozen=True)
class _Overlap:
    selection: int
    commit: str | None
    score: int
    subject: int
    environment: int


@dataclass(frozen=True)
class _ScoredEvals:
    scores: tuple[Score, ...]
    cells: list[Cell]
    points: list[tuple[tuple[object, ...], Point]]
    scorecards: Scorecards
    leaderboards: dict[str, dict[str, JsonValue]]
    absent: tuple[Absent, ...]
    notes: tuple[str, ...]
    overlaps: set[_Overlap]


def _score_evals(
    db: duckdb.DuckDBPyConnection,
    selections: Sequence[Selection],
    players: Mapping[str, int],
    place: Mapping[str, int],
    commits: Sequence[Commit],
    report: Report,
    seated: Mapping[int, _SeatedCheckpoints],
    failures: Sequence[Failure],
    held_idx: _HeldIndex,
    scenarios: Mapping[int, Scenarios],
) -> _ScoredEvals:
    """Compute comparisons for the page's cells and first-seat points.

    `place` indexes environments by identity, newest latest match first.
    """
    # Load evaluation queries only where used, as in `_read_evals`.
    from etude.eval.query import (  # noqa: PLC0415
        KEYS,
        NUMERIC,
        _match_scores,
    )
    from etude.eval.run import ETUDE_TABLES  # noqa: PLC0415

    # A rollup's totals have no matches to compare over.
    rollups = {name for (name,) in db.sql("select name from kept.rollups").fetchall()}
    columns: dict[str, dict[str, str]] = {
        table: {name: kind for name, kind, *_ in db.sql(f'describe "{table}"').fetchall()}
        for (table,) in db.sql("show tables").fetchall()
        if table not in ETUDE_TABLES and table not in rollups
    }
    scores = report.scores(
        tuple(
            Score(table=table, value=name)
            for table in sorted(columns)
            for name, kind in columns[table].items()
            if kind in NUMERIC and name not in KEYS
        )
    )
    has_groups = db.sql('select 1 from "groups" limit 1').fetchone() is not None
    views = (None, *(each.commit for each in commits))
    # Cache non-union selection match sets once across all scores and splits.
    selection_sets: dict[_ViewSelection, set[_RunMatch]] = {
        (commit, chosen): held_idx.matches(selection, view=commit or "")
        for commit in views
        for chosen, selection in enumerate(selections)
        if not isinstance(selection, tuple)
    }
    cells: list[Cell] = []
    points: list[tuple[tuple[object, ...], Point]] = []
    absent: list[Absent] = []
    teams: set[str] = set()
    held_where = "(run, match) in (select distinct run, match from _page_held)"
    for number, score in enumerate(scores):
        held = columns.get(score.table, {})
        if missing := [c for c in (score.value, score.per) if c is not None and c not in held]:
            absent.extend(Absent(table=score.table, column=c) for c in missing)
            continue
        named = [c for c in report.columns() if c in held]
        absent += [Absent(table=score.table, column=c) for c in report.columns() if c not in held]
        splits = [
            by for size in range(len(named) + 1) for by in itertools.combinations(named, size)
        ]
        # Fetch per-match sufficient stats once per (score, split), then partition in memory.
        split_rows = {
            by: _match_scores(
                db,
                table=score.table,
                value=score.value,
                per=score.per,
                where=held_where,
                by=by,
                has_groups=has_groups,
            )
            for by in splits
            if held_idx.deliveries
        }
        for commit in views:
            view = commit or ""
            # Components precede unions; only this view's results resolve them.
            recorded: set[int] = set()
            for chosen, selection in enumerate(selections):
                if isinstance(selection, tuple):
                    resolved_selection = tuple(
                        resolved
                        for wanted in selection
                        if (resolved := _resolve_matches(wanted, selections, recorded)) is not None
                    )
                    active_matches = held_idx.matches(resolved_selection, view=view)
                else:
                    active_matches = selection_sets[(commit, chosen)]
                if not active_matches:
                    continue
                if checkpoint_selection := seated.get(chosen):
                    for score_rows in split_rows.values():
                        for pooled in score_rows.seated(
                            active_matches, checkpoint_selection.scheduled
                        ):
                            point = checkpoint_selection.checkpoints[pooled.checkpoint]
                            key = (
                                chosen,
                                pooled.checkpoint,
                                commit,
                                number,
                                json.dumps(pooled.split, sort_keys=True),
                            )
                            scored = point.model_copy(
                                update={
                                    "commit": commit,
                                    "environment": place[pooled.environment],
                                    "score": number,
                                    "split": pooled.split,
                                    "value": pooled.estimate.value,
                                    "interval": pooled.estimate.interval,
                                    "rows": pooled.estimate.rows,
                                    "matches": pooled.estimate.matches,
                                    "opponents": tuple(
                                        sorted(players[o] for o in pooled.opponents)
                                    ),
                                    "gap": None,
                                }
                            )
                            points.append((key, scored))
                anchors = active_matches & held_idx.anchor_matches
                for fixed, pairs in ((False, active_matches), (True, anchors)):
                    for scores_by_match in split_rows.values():
                        for found in scores_by_match.comparisons(pairs, against_all=fixed):
                            if len(found.subject) != 1 or (
                                found.opponent and len(found.opponent) != 1
                            ):
                                teams.add(f"{score.table}.{score.value}")
                                continue
                            recorded.add(chosen)
                            cells.append(
                                Cell(
                                    selection=chosen,
                                    commit=commit,
                                    environment=place[found.environment],
                                    score=number,
                                    subject=players[found.subject[0]],
                                    opponent=None
                                    if found.opponent is None
                                    else players[found.opponent[0]],
                                    fixed=fixed,
                                    split=found.split,
                                    value=found.value,
                                    interval=found.interval,
                                    rows=found.rows,
                                    matches=found.matches,
                                )
                            )
    # "Against all" repeats the only opponent a subject met.
    met: dict[tuple[int, str | None, int, int], set[int]] = {}
    for cell in cells:
        if cell.opponent is not None:
            met.setdefault(_met(cell), set()).add(cell.opponent)
    kept = [c for c in cells if c.opponent is not None or c.fixed or len(met.get(_met(c), ())) != 1]
    notes = (
        (
            f"Team results for {', '.join(sorted(teams))} are recorded, "
            "but report charts only draw individual players. "
            "Read the team scores with etude.eval.query.statsdb or compare.",
        )
        if teams
        else ()
    )
    cards, overlaps = _scorecards(
        db, report, scores, selections, columns, selection_sets, held_idx, failures, kept, scenarios,
    )  # fmt: skip
    boards = _leaderboards(db, report, scores)
    return _ScoredEvals(
        scores, kept, points, cards, boards, tuple(dict.fromkeys(absent)), notes, overlaps
    )


def _leaderboards(
    db: duckdb.DuckDBPyConnection,
    report: Report,
    scores: Sequence[Score],
) -> dict[str, dict[str, JsonValue]]:
    """Compute Bradley-Terry `RatingTable` payloads for every declared `Leaderboard` panel."""
    panels = [
        (i, panel)
        for i, panel in enumerate(report.all_eval_panels())
        if isinstance(panel, Leaderboard)
    ]
    if not panels:
        return {}
    # Only reports with leaderboard panels load the NumPy Bradley-Terry fitter.
    from etude.eval.ladder import MatchOutcome, fit_bradley_terry  # noqa: PLC0415

    existing_tables = {str(row[0]) for row in db.sql("show tables").fetchall()}
    player_names = {
        str(row[0]): str(row[1]) for row in db.sql("select player, name from players").fetchall()
    }
    raw_players: dict[str, Player] = {}
    seat_cols = {str(col[0]) for col in db.sql("describe seats").fetchall()}
    if "player_json" in seat_cols:
        for player_key, player_json in db.sql(
            "select distinct s.player, s.player_json from seats s"
        ).fetchall():
            with suppress(Exception):
                raw_players[str(player_key)] = _PLAYER.validate_json(str(player_json))

    boards: dict[str, dict[str, JsonValue]] = {}
    for index, panel in panels:
        score = panel.score or (scores[0] if scores else None)
        if score is None or score.table not in existing_tables:
            continue
        table_cols = {str(row[0]) for row in db.sql(f'describe "{score.table}"').fetchall()}
        if score.value not in table_cols:
            continue
        eff_col = (
            panel.efficiency_column
            if panel.efficiency_column and panel.efficiency_column in table_cols
            else None
        )
        eff_sql = f', avg(t."{eff_col}"::double) as eff' if eff_col else ", null as eff"
        tourn_rows = db.execute(
            "select count(*) from schedule where tournament = ?", [panel.tournament]
        ).fetchone()
        use_schedule = bool(tourn_rows and int(tourn_rows[0]) > 0)
        join_sql = (
            "join schedule sc on sc.match = m.match and sc.tournament = ? " if use_schedule else ""
        )
        params: list[object] = [panel.tournament] if use_schedule else []
        rows = db.execute(
            f"""
            with per_seat as (
                select t.run, t.match, t.seat, avg(t."{score.value}"::double) as val {eff_sql}
                from "{score.table}" t
                group by t.run, t.match, t.seat
            ),
            seated as (
                select m.match, m.state, s.seat, s.player, ps.val, ps.eff
                from matches m
                {join_sql}
                join seats s on s.run = m.run and s.match = m.match
                left join per_seat ps on ps.run = m.run and ps.match = m.match and ps.seat = s.seat
                where m.newest
            )
            select a.match, a.state, a.player, b.player, a.val, a.eff, b.eff
            from seated a
            join seated b on a.match = b.match and a.seat = 0 and b.seat = 1
            order by a.match
            """,
            params,
        ).fetchall()
        replays_by_match: dict[str, str] = {}
        if panel.replay_blob and "blobs" in existing_tables:
            for mkey, digest_val in db.execute(
                "select match, sha256 from blobs where name like ? order by match, name",
                [f"{panel.replay_blob}%"],
            ).fetchall():
                replays_by_match.setdefault(str(mkey), str(digest_val))

        outcomes = [
            MatchOutcome(
                match_key=str(mkey),
                seat_a=str(sa),
                seat_b=str(sb),
                score_a=float(val) if state == "done" and val is not None else None,
                block=str(mkey),
                efficiency_a=float(ea) if ea is not None else None,
                efficiency_b=float(eb) if eb is not None else None,
                replay_digest=replays_by_match.get(str(mkey)),
            )
            for mkey, state, sa, sb, val, ea, eb in rows
        ]
        if not outcomes or any(item.score_a is None for item in outcomes):
            continue
        try:
            table = fit_bradley_terry(
                outcomes,
                anchor=panel.rating.anchor,
                origin=panel.rating.origin,
                scale=panel.rating.scale,
                seat_aware=panel.rating.seat_aware,
                bootstrap_replicates=panel.rating.bootstrap_replicates,
                seed=panel.rating.seed,
                players=raw_players,
                names=player_names,
            )
        except EtudeError:
            continue
        boards[str(index)] = table.model_dump(mode="json")
    return boards


def _scorecard_rows(
    db: duckdb.DuckDBPyConnection,
    table: str,
    columns: Sequence[str],
    pairs: set[_RunMatch],
) -> dict[_RunMatch, list[Row]]:
    """Fetch the first seat's author rows from the selected deliveries."""
    # The projection comes from the table schema after validating score and panel names.
    columns_sql = ", ".join(f'r."{name}"' for name in columns)
    runs, matches = zip(*pairs, strict=True)
    rows: dict[_RunMatch, list[Row]] = defaultdict(list)
    for run, match, *values in db.execute(
        f"""
        with selected as (
            select unnest(?::VARCHAR[]) as run, unnest(?::VARCHAR[]) as match
        )
        select r.run, r.match, {columns_sql}
        from "{table}" r join selected using (run, match)
        where r.seat = 0
        order by all
        """,
        [runs, matches],
    ).fetchall():
        rows[run, match].append(dict(zip(columns, values, strict=True)))
    return rows


@dataclass(frozen=True)
class _ProjectedMatch:
    """A delivery's shared index and the columns requested by panels that select it."""

    index: int
    columns: set[str]


def _scorecards(
    db: duckdb.DuckDBPyConnection,
    report: Report,
    scores: Sequence[Score],
    selections: Sequence[Selection],
    columns: Mapping[str, Mapping[str, str]],
    selection_sets: Mapping[_ViewSelection, set[_RunMatch]],
    held: _HeldIndex,
    failures: Sequence[Failure],
    cells: Sequence[Cell],
    scenarios: Mapping[int, Scenarios],
) -> tuple[Scorecards, set[_Overlap]]:
    """Select views first, then fetch each table's required rows and columns once."""
    panels = [
        (i, panel)
        for i, panel in enumerate(report.all_eval_panels())
        if isinstance(panel, Scorecard)
    ]
    if not scenarios or not panels:
        return Scorecards(), set()

    declared: dict[str, set[int]] = defaultdict(set)
    for environment, definition in scenarios.items():
        declared[definition.table].add(environment)
    # Curves prefer the newest environment with a score over a newer unscored delivery.
    compared: dict[tuple[int, str | None, int, int], int] = {}
    for cell in cells:
        if not cell.split and cell.environment in declared.get(scores[cell.score].table, ()):
            key = _met(cell)
            compared[key] = min(cell.environment, compared.get(key, cell.environment))

    projected: dict[_RunMatch, _ProjectedMatch] = {}
    overlaps: set[_Overlap] = set()

    def select_view(
        panel: int,
        selected: int,
        commit: str | None,
        number: int,
        pairs: set[_RunMatch],
        environments: set[int],
        names: set[str],
    ) -> ScorecardView | None:
        ranked = []
        played = set()
        for pair in pairs:
            match = held.deliveries[pair]
            if match.environment in environments:
                played.add(match.subject)
                preferred = compared.get((selected, commit, number, match.subject))
                rank = -1 if match.environment == preferred else match.environment
                ranked.append((match.subject, rank, pair))
        kept, hidden = _newest_environment(ranked)
        for pair in hidden:
            match = held.deliveries[pair]
            overlaps.add(_Overlap(selected, commit, number, match.subject, match.environment))
        failed, _ = _newest_environment(
            (f.players[0], f.environment, i)
            for i, f in enumerate(failures)
            if f.environment in environments
            and f.players[0] not in played
            and (commit is None or commit == f.commit)
            and held.includes_failure(selections[selected], f)
        )
        if not kept and not failed:
            return None
        indexes = []
        for pair in sorted(kept):
            if pair not in projected:
                projected[pair] = _ProjectedMatch(len(projected), set())
            projection = projected[pair]
            projection.columns.update(names)
            indexes.append(projection.index)
        return ScorecardView(
            panel=panel,
            score=number,
            selection=selected,
            commit=commit,
            matches=tuple(indexes),
            failures=tuple(failed),
        )

    views = []
    for panel_number, panel in panels:
        choices = set(_panel_selection(panel.matches, selections).choices(selections))
        measure = panel.score or report.score
        for number, score in enumerate(scores):
            if score.table not in declared or (measure is not None and measure != score):
                continue
            names = {score.value, *panel.details}
            if score.per is not None:
                names.add(score.per)
            for (commit, selected), pairs in selection_sets.items():
                if selected not in choices:
                    continue
                view = select_view(
                    panel_number, selected, commit, number, pairs, declared[score.table], names
                )
                if view is not None:
                    views.append(view)

    return _read_scorecards(
        db, views, projected, columns, held.deliveries, failures, scenarios
    ), overlaps


def _read_scorecards(
    db: duckdb.DuckDBPyConnection,
    views: Sequence[ScorecardView],
    projected: Mapping[_RunMatch, _ProjectedMatch],
    columns: Mapping[str, Mapping[str, str]],
    deliveries: Mapping[_RunMatch, _Delivery],
    failures: Sequence[Failure],
    scenarios: Mapping[int, Scenarios],
) -> Scorecards:
    """Encode selected matches in view-index order, including inventories for failed policies."""
    used = {failures[i].environment for view in views for i in view.failures}
    by_table: dict[str, set[_RunMatch]] = defaultdict(set)
    for pair in projected:
        environment = deliveries[pair].environment
        used.add(environment)
        by_table[scenarios[environment].table].add(pair)
    items = {env: scenarios[env].items for env in sorted(used)}
    item_indexes = {
        env: {item.name: i for i, item in enumerate(group)} for env, group in items.items()
    }
    matches = {}
    for table, selected_pairs in by_table.items():
        schema = columns.get(table, {})
        names = {
            name for pair in selected_pairs for name in projected[pair].columns if name in schema
        }
        projection = ("item", *sorted(names - {"item"}))
        rows = _scorecard_rows(db, table, projection, selected_pairs) if "item" in schema else {}
        for pair in selected_pairs:
            delivery = deliveries[pair]
            matches[pair] = _scorecard_match(
                delivery,
                rows.get(pair, ()),
                sorted(projected[pair].columns & names),
                item_indexes[delivery.environment],
                table,
            )
    return Scorecards(
        views=tuple(views), matches=tuple(matches[pair] for pair in projected), items=items
    )


def _scorecard_match(
    delivery: _Delivery,
    rows: Sequence[Row],
    columns: Sequence[str],
    indexes: Mapping[str, int],
    table: str,
) -> ScorecardMatch:
    items = []
    for row in rows:
        item = row["item"]
        if not isinstance(item, str) or item not in indexes:
            raise ValueError(f"Undeclared item {item!r} in scenario table {table!r}")
        items.append(indexes[item])
    return ScorecardMatch(
        subject=delivery.subject,
        environment=delivery.environment,
        items=tuple(items),
        columns={
            name: tuple(row[name] for row in rows)
            for name in columns
            if any(row[name] is not None for row in rows)
        },
    )


def _newest_environment[K, T](
    values: Iterable[tuple[K, int | None, T]],
) -> tuple[list[T], list[T]]:
    """Separate each value's newest environment from the others, without pooling."""
    # A lower index is a newer environment.
    keyed = list(values)
    newest: dict[K, int] = {}
    for key, environment, _ in keyed:
        if environment is not None:
            newest[key] = min(environment, newest.get(key, environment))
    kept = [value for key, environment, value in keyed if environment == newest.get(key)]
    hidden = [value for key, environment, value in keyed if environment != newest.get(key)]
    return kept, hidden


def _panel_kinds(evals: _Evals, report: Report) -> dict[tuple[int, int], set[str]]:
    """Which panels can display each (selection, score) through their pins or controls."""
    kinds: dict[tuple[int, int], set[str]] = defaultdict(set)
    for panel in report.all_eval_panels():
        resolved = _panel_selection(panel.matches, evals.selections)
        measure = (
            panel.score if isinstance(panel, Curve | Scorecard) and panel.score else report.score
        )
        for i in resolved.choices(evals.selections):
            for number, score in enumerate(evals.scores):
                if measure is None or measure == score:
                    kinds[i, number].add(panel.kind)
    return kinds


def _score_notes(
    evals: _Evals,
    report: Report,
    unplaced_checkpoints: Sequence[int],
    hidden_cells: Sequence[Cell],
    hidden_points: Sequence[Point],
    scorecard_overlaps: set[_Overlap],
) -> tuple[str, ...]:
    """Explain missing anchor positions and environment choices for reachable panels."""
    if (
        not unplaced_checkpoints
        and not hidden_cells
        and not hidden_points
        and not scorecard_overlaps
    ):
        return ()
    players = evals.players
    panels = _panel_kinds(evals, report)
    # The Opponent control offers named opponents and explicit aggregates. If it
    # has neither, it defaults to "all opponents", backed by sole-opponent cells.
    opponents: dict[tuple[int, str | None, int], set[int | None]] = defaultdict(set)
    has_aggregate: set[tuple[int, str | None, int, int]] = set()
    for c in evals.cells:
        if c.fixed or not players[c.subject].placed:
            continue
        if c.opponent is None or not players[c.opponent].placed:
            opponents[c.selection, c.commit, c.score].add(c.opponent)
        if c.opponent is None:
            has_aggregate.add(_met(c))

    def drawn_anchors(c: Cell) -> tuple[int, ...]:
        if not c.is_anchor(players):
            return ()
        kinds = panels.get((c.selection, c.score), ())
        if "anchors" in kinds:
            return (c.subject,) if c.opponent is None else (c.subject, c.opponent)
        if (
            "curve" in kinds
            and not evals.drawn[c.selection].seated
            and not c.fixed
            and c.opponent in opponents.get((c.selection, c.commit, c.score), ())
        ):
            return (c.subject,)
        return ()

    notes: list[str] = []
    if unplaced_checkpoints:
        anchors = {i for c in evals.cells for i in drawn_anchors(c)}
        if names := [players[i].name for i in unplaced_checkpoints if i in anchors]:
            notes.append(
                "Drawn as anchors, seated without an `at` and saved by no training run of the"
                f" experiment: {', '.join(names)}."
            )

    def visible(c: Cell) -> bool:
        kinds = panels.get((c.selection, c.score))
        if not kinds:
            return False
        if drawn_anchors(c):
            return True
        if c.fixed:
            return False
        if "crosstable" in kinds and c.opponent is not None and c.subject != c.opponent:
            a, b = players[c.subject], players[c.opponent]
            if a.placed and b.placed and (a.line or "") == (b.line or ""):
                return True
        if kinds.isdisjoint(("curve", "matrix", "ranking")):
            return False
        if evals.drawn[c.selection].seated:
            return False
        if not players[c.subject].placed:
            return False
        if c.opponent is None or not players[c.opponent].placed:
            return True
        choices = opponents.get((c.selection, c.commit, c.score), ())
        return _met(c) not in has_aggregate and (not choices or None in choices)

    reported = [c for c in hidden_cells if visible(c)]
    counts = Counter(c.environment for c in reported)
    counts.update(
        overlap.environment
        for overlap in scorecard_overlaps.difference(
            _Overlap(c.selection, c.commit, c.score, c.subject, c.environment)
            for c in reported
            if not c.split
        )
    )
    counts.update(
        p.environment
        for p in hidden_points
        if p.score is not None
        and p.environment is not None
        and (p.at or p.run is not None)
        and not panels.get((p.selection, p.score), set()).isdisjoint(("curve", "matrix", "ranking"))
    )
    for number, count in sorted(counts.items()):
        noun = "value was" if count == 1 else "values were"
        notes.append(
            f"{count} {noun} also played in {_environment_name(evals.environments[number])};"
            " the page shows each from the environment whose latest match is newest."
        )
    return tuple(notes)


def _without_environment(cell: Cell) -> tuple[object, ...]:
    """A cell's identity, whatever environment it was played in."""
    return (
        cell.selection, cell.commit, cell.score, cell.subject, cell.opponent, cell.fixed,
        json.dumps(cell.split, sort_keys=True),
    )  # fmt: skip


def _environment_name(environment: EnvironmentLabel) -> str:
    if not environment.config:
        return environment.name
    return f"{environment.name} {json.dumps(environment.config, sort_keys=True)}"


def _met(cell: Cell) -> tuple[int, str | None, int, int]:
    """The opponents a subject met are counted within one selection, view and score."""
    return (cell.selection, cell.commit, cell.score, cell.subject)


@dataclass(frozen=True, order=True)
class _CheckpointIn:
    """A training run's checkpoint in one tournament."""

    run: str
    ordinal: int
    tournament: str


def _outside_played(
    db: duckdb.DuckDBPyConnection, players: Sequence[Placement]
) -> Counter[_CheckpointIn]:
    """Matches each training checkpoint played outside a tournament, under tournament ''."""
    bound = {
        each.key: _CheckpointIn(each.run, each.ordinal, "")
        for each in players
        if each.run is not None and each.ordinal is not None
    }
    played: Counter[_CheckpointIn] = Counter()
    for player, count in db.sql(
        """
        select s.player, count(distinct h.match) from _page_held h
        join seats s on s.run = h.run and s.match = h.match
        where h.view = '' and h.tournament = '' group by s.player
        """
    ).fetchall():
        if (checkpoint := bound.get(player)) is not None:
            played[checkpoint] += count
    return played


def _coverage(
    saved: dict[tuple[str, str], _Saved],
    held: Sequence[_HeldTournament],
    outside: Counter[_CheckpointIn],
) -> tuple[Coverage, ...]:
    """Each checkpoint's matches in each tournament, and outside any under tournament '':
    played, failed since, and not yet played."""
    # Report entry point: evaluation imports stay out of non-evaluation pages.
    from etude.eval.records import player_checkpoints  # noqa: PLC0415

    played: Counter[_CheckpointIn] = Counter(outside)
    failed: Counter[_CheckpointIn] = Counter()
    unplayed: Counter[_CheckpointIn] = Counter()
    for each in held:
        for counts, matches in (
            (played, [d.match for d in each.played.delivered]),
            (failed, each.played.failed),
            (unplayed, each.played.new),
        ):
            for match in matches:
                keys = {
                    (str(c.key), c.artifact.sha256)
                    for player in match.players
                    for c in player_checkpoints(player)
                    if c.artifact.sha256 is not None
                }
                for key in keys & saved.keys():
                    counts[_CheckpointIn(saved[key].run, saved[key].ordinal, each.name)] += 1
    return tuple(
        Coverage(
            run=key.run,
            ordinal=key.ordinal,
            tournament=key.tournament,
            played=played[key],
            failed=failed[key],
            unplayed=unplayed[key],
        )
        for key in sorted(played.keys() | failed.keys() | unplayed.keys())
    )


def _failures(
    db: duckdb.DuckDBPyConnection,
    held: Sequence[_HeldTournament],
    players: Mapping[str, int],
    places: Mapping[str, int],
) -> tuple[Failure, ...]:
    """Each failed match `played` counts, and each outside a tournament that no eval run has
    played since in its environment, with the error its eval run recorded."""
    errors = {
        (experiment, environment, match): (error, commit)
        for experiment, environment, match, error, commit in db.sql("""
            select r.experiment, r.environment, m.match, m.error, s.commit
            from matches m join runs r using (run)
            join seats s on s.run = m.run and s.match = m.match and s.seat = 0
            where m.state = 'failed'
            qualify row_number() over (
                partition by r.experiment, r.environment, m.match
                order by m.wall_ms desc, m.run desc
            ) = 1
            """).fetchall()
    }
    failed = []
    for each in held:
        environment = each.tournament.definition.environment.identity
        for match in each.played.failed:
            error, commit = errors.get((each.experiment, environment, match.key), (None, None))
            failed.append(
                Failure(
                    tournament=each.name,
                    match=match.key,
                    players=tuple(players[seat.key] for seat in match.players),
                    error=error,
                    environment=places[environment],
                    commit=commit,
                )
            )
    outside = db.sql(
        """
        select r.environment, m.match, list(s.player order by s.seat), m.error,
            max(s.commit) filter (where s.seat = 0)
        from matches m join runs r using (run)
        join seats s on s.run = m.run and s.match = m.match
        where m.state = 'failed' and r.tournament is null
            and not exists (
                select 1 from matches d join runs e using (run)
                where d.state = 'done' and d.match = m.match and e.environment = r.environment
            )
        group by r.environment, m.run, m.match, m.error, m.wall_ms
        qualify row_number() over (
            partition by r.environment, m.match order by m.wall_ms desc, m.run desc
        ) = 1
        order by m.match, r.environment
        """
    ).fetchall()
    failed.extend(
        Failure(
            tournament=None,
            match=match,
            players=tuple(players[key] for key in seated),
            error=error,
            environment=places[environment],
            commit=commit,
        )
        for environment, match, seated, error, commit in outside
    )
    return tuple(failed)


def render(page: Page, *, heading: str = "") -> str:
    """Render the report with its charts and data embedded."""
    return _inline(page.experiment, _payload(page.model_dump(mode="json")), heading)


def _payload(data: dict[str, object]) -> str:
    stamp = {"generated_ms": time.time_ns() // 1_000_000}
    return json.dumps(data | stamp, allow_nan=False).replace("<", "\\u003c")


_FONT_ASSETS = frozenset(
    {
        "libre-baskerville-400.woff2",
        "libre-baskerville-700.woff2",
        "libre-baskerville-400-italic.woff2",
        "atkinson-next.woff2",
        "atkinson-next-italic.woff2",
        "spline-sans-mono.woff2",
    }
)


@cache
def read_asset(name: str) -> str:
    """Read a packaged page asset once."""
    return (Path(__file__).with_name("page_assets") / name).read_text(encoding="utf-8")


@cache
def read_font_asset(name: str) -> bytes | None:
    """Read a bundled OFL WOFF2 font asset by exact filename, or None if unknown."""
    if name not in _FONT_ASSETS:
        return None
    return (Path(__file__).with_name("page_assets") / "fonts" / name).read_bytes()


def _inline(
    title: str,
    payload: str,
    heading: str,
    *,
    beside: str = "",
    sections: tuple[tuple[str, str], ...] = (("perf", "Perf"), ("ml", "ML details")),
) -> str:
    # Substitute in the template once; run data and console text can contain any marker.
    metrics = "".join(
        f'<section class="sec" id="{key}"><h2>{label} <span id="{key}-sub"></span>'
        f'<div class="sec-controls" id="{key}-controls"></div></h2>'
        f'<div class="grid" id="{key}-body"></div></section>'
        for key, label in sections
    )
    fields = {
        "__UPLOT_CSS__": read_asset("vendor/uPlot.min.css"),
        "__PAGE_CSS__": read_asset("page.css"),
        "__UPLOT_JS__": read_asset("vendor/uPlot.iife.min.js"),
        "__CHARTS_JS__": read_asset("charts.js"),
        "__TITLE__": escape(title),
        "__DATA__": payload,
        "<!--page-heading-->": heading,
        "<!--metric-tabs-->": "".join(
            f'<a href="#{key}" data-s="{key}">{label}</a>' for key, label in sections
        ),
        "<!--metric-sections-->": (render_overview(metrics, beside) if beside else metrics),
    }
    return re.sub("|".join(map(re.escape, fields)), lambda m: fields[m[0]], read_asset("page.html"))
