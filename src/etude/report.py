"""What an experiment's report shows, declared in Python in the experiment file.

    # ppo.py: experiment "ppo", beside its training_jobs() and eval_jobs(state)
    def report() -> Report:
        return Report(
            verdict="promoted",
            tags=("search", "tla"),
            revisit=("value head Brier drops below 0.15",),
            score=Score(table="plays", value="won", reference=0.5),
            lead=Curve(
                title="Win rate vs native-v4",
                caption="Loosening beta unlocks +12.5 points at matched latency.",
                matches=Matches(tag="heuristic"),
                opponent="native-v4",
            ),
            body=markdown_file(
                "reports/ppo.md",
                slots={"confirm": Curve(matches=Matches(tag="confirm"))},
            ),
        )

`etude report ppo.py` exports a self-contained HTML file. `etude server` draws
the same panels and narrative from a captured `ExperimentDeclaration`. A report
can carry up to one `lead` figure at the top with a short explanation, followed
by deeper `Markdown` prose, inline panels, and collapsible `Snippet` cells in
`body`. `evals`, `perf`, and `ml` configure the experiment's interactive query
explorer alongside or instead of a narrative write-up.

Panels name data, never rendering, and draw; seatings say who plays whom
(`etude.eval.records.Seating`). Eval panels name columns of the score's eval
table (`Matrix(rows=..., columns=...)`, `Ranking(by=...)`, `Curve(split=...)`)
and which matches they count (`Matches`). Metric panels name logged metric keys.
The declarations can be imported without opening an evaluation database.
"""

from __future__ import annotations

import inspect
import textwrap
from collections.abc import Callable, Mapping, Sequence
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Annotated, Literal, Self

from pydantic import Field, field_validator, model_validator

from etude.markdown import (
    exclude_sections,
    extract_lead_paragraph,
    extract_section,
    extract_title,
    split_slots,
)
from etude.records import Record, TableIdentifier

__all__ = (
    "Report",
    "Include",
    "Score",
    "Matches",
    "Curve",
    "Matrix",
    "Scorecard",
    "Ranking",
    "Anchors",
    "BradleyTerry",
    "Leaderboard",
    "ML",
    "Crosstable",
    "Series",
    "Counters",
    "Flame",
    "Pace",
    "Elapsed",
    "Attempts",
    "Markdown",
    "Snippet",
    "markdown_file",
)

type Verdict = Literal["open", "promoted", "rejected", "inconclusive", "kept", "deferred"]
type ReportTier = Literal["milestone", "experiment"]
type ReportAuthorship = Literal["agent", "human"]
type FilterValue = str | int | float | bool


def normalize_report_tier(value: object) -> object:
    """Collapse legacy paper/digest spellings into the canonical two-level tier."""
    if isinstance(value, str):
        cleaned = value.strip().lower()
        if cleaned in {"milestone", "digest", "paper"}:
            return "milestone"
        if cleaned == "experiment":
            return "experiment"
    return value


def normalize_report_authorship(value: object) -> object:
    """Normalize stored authorship without ever inferring human editing."""
    if value is None:
        return None
    if isinstance(value, str):
        cleaned = value.strip().lower()
        if cleaned == "human":
            return "human"
        if cleaned in {"agent", "human-edited"}:
            return "agent"
    return value


def resolve_report_authorship(
    authorship: ReportAuthorship | None,
) -> ReportAuthorship:
    """Default every report to agent-written unless explicitly marked human."""
    return "human" if authorship == "human" else "agent"


def normalize_published_at(value: object) -> object:
    """Normalize an optional ISO date or datetime into a UTC-aware datetime."""
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.astimezone(UTC) if value.tzinfo is not None else value.replace(tzinfo=UTC)
    if isinstance(value, date):
        return datetime(value.year, value.month, value.day, tzinfo=UTC)
    if isinstance(value, str):
        cleaned = value.strip()
        if not cleaned:
            return None
        if len(cleaned) == 10 and cleaned[4] == "-" and cleaned[7] == "-":
            parsed_date = date.fromisoformat(cleaned)
            return datetime(parsed_date.year, parsed_date.month, parsed_date.day, tzinfo=UTC)
        parsed = datetime.fromisoformat(cleaned.replace("Z", "+00:00"))
        return parsed.astimezone(UTC) if parsed.tzinfo is not None else parsed.replace(tzinfo=UTC)
    return value


class Include(Record):
    """Training runs and eval tournaments from another experiment to draw alongside this one."""

    experiment: str
    jobs: tuple[str, ...] = ()
    tournaments: tuple[str, ...] = ()


class Score(Record):
    """The eval value panels show: sum(`value`) / sum(`per`) over `table`'s rows, or its mean.

    `reference` is the value that means even, such as 0.5 for a score: drawn as
    a line, and the matrix's neutral colour. It is computed as
    `etude.eval.query.compare` computes it, with its interval over whole matches.
    `unit` labels the counted table rows; it does not change their granularity.
    `range` fixes the curve's y-axis, such as (0, 1) for a rate, so that charts of
    one kind compare at a glance; without it the axis fits the values shown.
    """

    table: str
    value: str
    per: str | None = None
    reference: float | None = None
    unit: str = "rows"
    range: tuple[float, float] | None = None

    @model_validator(mode="after")
    def ordered_range(self) -> Self:
        if self.range is not None and not self.range[0] < self.range[1]:
            raise ValueError(f"range {self.range} must run from low to high")
        return self


class Matches(Record):
    """Which matches a panel counts: a tournament's, or one seating or tag of it.

    `tournament` names a benchmark or round robin; `seating` names one seating
    of a benchmark, and `tag` the seatings tagged with it (`Seating.tags`). With
    no `tournament`, a seating or tag covers every tournament holding it, each
    match counted once, and otherwise the section's control picks one. Give the names the experiment's
    `eval_jobs(state)` gives, such as `LADDER.name`.
    """

    tournament: str | None = None
    seating: str | None = None
    tag: str | None = None

    @model_validator(mode="after")
    def one_part(self) -> Self:
        if self.seating is not None and self.tag is not None:
            raise ValueError("matches_name_a_seating_or_a_tag_not_both")
        return self


class Curve(Record):
    """Scores over training, a line per job or external learner line; `split` draws one
    chart per column value. Set `score` to pin this curve to its own measure.

    Optional `caption`, `opponent`, `filter`, `clock`, and `jobs` pin the view
    when embedded as a report's `lead` or inside `body`.
    """

    kind: Literal["curve"] = "curve"
    title: str = "Score"
    score: Score | None = None
    split: str | None = None
    matches: Matches | tuple[Matches, ...] | None = None
    caption: str | None = None
    opponent: str | None = None
    filter: dict[str, FilterValue] = {}
    clock: str | None = None
    jobs: tuple[str, ...] = ()

    @model_validator(mode="after")
    def nonempty_matches(self) -> Self:
        if self.matches == ():
            raise ValueError("curve_matches_must_not_be_empty")
        return self


class Matrix(Record):
    """`columns` across and `rows` down, at one checkpoint of each job: its final by default."""

    kind: Literal["matrix"] = "matrix"
    rows: str
    columns: str
    title: str | None = None
    matches: Matches | None = None
    caption: str | None = None
    opponent: str | None = None
    filter: dict[str, FilterValue] = {}
    clock: str | None = None
    jobs: tuple[str, ...] = ()


class Scorecard(Record):
    """Rank policies on the score table's declared scenarios.

    Open a cell for its expected items, including those without rows.
    `details` names extra columns to show there.
    """

    kind: Literal["scorecard"] = "scorecard"
    details: tuple[TableIdentifier, ...] = ()
    title: str | None = None
    score: Score | None = None
    matches: Matches | None = None
    caption: str | None = None
    opponent: str | None = None
    filter: dict[str, FilterValue] = {}
    clock: str | None = None
    jobs: tuple[str, ...] = ()


class Ranking(Record):
    """The score for each value of the column `by`, one bar per job; a row filters the page."""

    kind: Literal["ranking"] = "ranking"
    by: str
    title: str | None = None
    matches: Matches | None = None
    caption: str | None = None
    opponent: str | None = None
    filter: dict[str, FilterValue] = {}
    clock: str | None = None
    jobs: tuple[str, ...] = ()


class Crosstable(Record):
    """Each checkpoint of one line against each other checkpoint of it, ordered by the clock.

    A row's score against a column; the diagonal is empty and an unplayed pair
    shows as such. Tabbed by learner line.
    """

    kind: Literal["crosstable"] = "crosstable"
    title: str = "Head to head between checkpoints"
    matches: Matches | None = None
    caption: str | None = None
    opponent: str | None = None
    filter: dict[str, FilterValue] = {}
    clock: str | None = None
    jobs: tuple[str, ...] = ()


class Anchors(Record):
    """Unplaced players (code, or checkpoints with no position) against each other.

    The panel shows each anchor's score against the others and its strength
    over matches that seat no placed checkpoint. A curve against one unplaced
    opponent draws other unplaced players' scores against it as reference lines.
    """

    kind: Literal["anchors"] = "anchors"
    title: str = "Anchors"
    matches: Matches | None = None
    caption: str | None = None
    opponent: str | None = None
    filter: dict[str, FilterValue] = {}
    clock: str | None = None
    jobs: tuple[str, ...] = ()


class BradleyTerry(Record):
    """Seat-aware Bradley-Terry Elo rating configuration with block bootstrap CIs."""

    kind: Literal["bradley_terry"] = "bradley_terry"
    anchor: str = Field(min_length=1)
    origin: float = 1000.0
    scale: float = Field(default=400.0, gt=0)
    seat_aware: bool = True
    bootstrap_replicates: int = Field(default=1000, ge=0)
    seed: int = 0


class Leaderboard(Record):
    """Ranked population standings, compute-efficiency axis, payoff matrix and replay links."""

    kind: Literal["leaderboard"] = "leaderboard"
    tournament: str = Field(min_length=1)
    title: str = "Leaderboard"
    panel: str = "standing"
    rating: BradleyTerry
    score: Score | None = None
    matches: Matches | None = None
    efficiency_column: TableIdentifier | None = None
    efficiency_label: str = "ms / decision"
    group_by_author: bool = True
    replay_blob: str | None = None
    replay_viewer_url: str | None = None
    caption: str | None = None

    @model_validator(mode="after")
    def _default_matches(self) -> Self:
        if self.matches is None:
            object.__setattr__(self, "matches", Matches(tournament=self.tournament))
        return self


class Series(Record):
    """Logged metrics on one axis, so give keys of one unit; absent keys are listed, not drawn."""

    kind: Literal["series"] = "series"
    title: str
    keys: tuple[str, ...]
    unit: str = ""
    scale: Literal["linear", "log"] = "linear"
    caption: str | None = None
    clock: str | None = None
    jobs: tuple[str, ...] = ()


class Counters(Record):
    """Metrics expected to stay at zero, shown as a status per job and where they were not."""

    kind: Literal["counters"] = "counters"
    title: str
    keys: tuple[str, ...]
    caption: str | None = None


class Flame(Record):
    """Where the time went: an icicle of the seconds logged under `prefix`, per job.

    Each key under the prefix is seconds spent since the previous row, nested by
    `/` (`time/collection`, `time/collection/inference`). A node's total is the
    sum over the run's rows; what its children do not account for is drawn as
    "unattributed", and wall time no top-level timer covers as "untimed".
    """

    kind: Literal["flame"] = "flame"
    title: str = "Where the time went"
    prefix: str = "time/"
    caption: str | None = None


class Pace(Record):
    """Each step clock per wall second between checkpoints; a gap where an attempt began."""

    kind: Literal["pace"] = "pace"
    title: str = "Pace"
    caption: str | None = None


class Elapsed(Record):
    """Wall hours from a run's first start to each of its checkpoints."""

    kind: Literal["elapsed"] = "elapsed"
    title: str = "Time to each checkpoint"
    caption: str | None = None


class Attempts(Record):
    """Writer lifetimes: starts, hosts and last rows (the historical panel name)."""

    kind: Literal["attempts"] = "attempts"
    title: str = "Writers"
    caption: str | None = None


def _resolve_author_path(path: str | Path, *, skip_frames: int = 1) -> Path:
    """Resolve a relative Markdown path beside the calling author Python file when possible."""
    candidate = Path(path)
    if candidate.is_absolute():
        return candidate
    here = Path(__file__).resolve()
    frame = inspect.currentframe()
    try:
        for _ in range(skip_frames):
            if frame is not None:
                frame = frame.f_back
        while frame is not None:
            filename = frame.f_code.co_filename
            if filename and not filename.startswith("<"):
                caller = Path(filename).resolve()
                if caller != here:
                    beside = caller.parent / candidate
                    if beside.is_file():
                        return beside
                    break
            frame = frame.f_back
    finally:
        del frame
    return candidate


class Markdown(Record):
    """A frozen block of Markdown prose embedded directly in a report."""

    kind: Literal["markdown"] = "markdown"
    text: str

    @classmethod
    def file(
        cls,
        path: str | Path,
        *,
        section: str | None = None,
        include_heading: bool = True,
        exclude: tuple[str, ...] = (),
    ) -> Markdown:
        """Read a Markdown file (or one heading section of it) into a frozen block."""
        resolved = _resolve_author_path(path, skip_frames=2)
        text = resolved.read_text(encoding="utf-8")
        if section is not None:
            text = extract_section(text, section, include_heading=include_heading)
        if exclude:
            text = exclude_sections(text, exclude)
        return cls(text=text.strip())

    @classmethod
    def section(
        cls,
        path: str | Path,
        heading: str,
        *,
        include_heading: bool = True,
    ) -> Markdown:
        """Read one heading section of a Markdown file into a frozen block."""
        resolved = _resolve_author_path(path, skip_frames=2)
        text = extract_section(
            resolved.read_text(encoding="utf-8"),
            heading,
            include_heading=include_heading,
        )
        return cls(text=text.strip())


class Snippet(Record):
    """A collapsible code or query cell embedded in a report and exported to notebooks."""

    kind: Literal["snippet"] = "snippet"
    label: str = Field(min_length=1)
    source: str
    language: str = "python"

    @classmethod
    def from_function(cls, fn: Callable[..., object], *, label: str | None = None) -> Snippet:
        """Capture an authored function's source code into a frozen collapsible snippet."""
        target = inspect.unwrap(fn)
        source = textwrap.dedent(inspect.getsource(target)).strip()
        name = getattr(target, "__name__", "code")
        return cls(label=label or name.replace("_", " "), source=source, language="python")


type EvalPanel = Annotated[
    Curve | Matrix | Scorecard | Ranking | Crosstable | Anchors | Leaderboard,
    Field(discriminator="kind"),
]
type MetricPanel = Annotated[
    Series | Counters | Flame | Pace | Elapsed | Attempts, Field(discriminator="kind")
]
type ReportPanel = Annotated[
    Curve
    | Matrix
    | Scorecard
    | Ranking
    | Crosstable
    | Anchors
    | Leaderboard
    | Series
    | Counters
    | Flame
    | Pace
    | Elapsed
    | Attempts,
    Field(discriminator="kind"),
]
type BodyBlock = Annotated[
    Markdown
    | Snippet
    | Curve
    | Matrix
    | Scorecard
    | Ranking
    | Crosstable
    | Anchors
    | Leaderboard
    | Series
    | Counters
    | Flame
    | Pace
    | Elapsed
    | Attempts,
    Field(discriminator="kind"),
]


def markdown_file(
    path: str | Path,
    *,
    section: str | None = None,
    include_heading: bool = True,
    exclude: tuple[str, ...] = (),
    slots: Mapping[str, BodyBlock | Sequence[BodyBlock]] = {},
) -> tuple[BodyBlock, ...]:
    """Read a Markdown file and splice typed Etude blocks at `<!-- etude:NAME -->` markers.

    Fails immediately if any marker lacks a slot or any declared slot is unused.
    """
    resolved = _resolve_author_path(path, skip_frames=2)
    text = resolved.read_text(encoding="utf-8")
    if section is not None:
        text = extract_section(text, section, include_heading=include_heading)
    if exclude:
        text = exclude_sections(text, exclude)
    parts = split_slots(text)
    used: set[str] = set()
    blocks: list[BodyBlock] = []
    for part in parts:
        if part.kind == "markdown":
            blocks.append(Markdown(text=part.value))
        else:
            name = part.value
            if name not in slots:
                raise ValueError(
                    f"{resolved.name}: markdown slot <!-- etude:{name} --> has no matching entry in slots"
                )
            used.add(name)
            entry = slots[name]
            if isinstance(entry, Record):
                blocks.append(entry)
            else:
                blocks.extend(entry)
    unused = sorted(set(slots) - used)
    if unused:
        names = ", ".join(unused)
        raise ValueError(
            f"{resolved.name}: unused markdown slots ({names}); add <!-- etude:NAME --> markers"
        )
    return tuple(blocks)


PERF: tuple[MetricPanel, ...] = (Pace(), Elapsed(), Attempts(), Flame())
ML: tuple[MetricPanel, ...] = (
    Counters(title="Numerical stability", keys=("rl/nonfinite_count",)),
    Series(title="Losses", keys=("rl/loss", "rl/policy_loss", "rl/value_loss")),
    Series(title="Policy entropy", keys=("rl/entropy",), unit="nats"),
    Series(title="KL divergence", keys=("rl/kl",), scale="log"),
    Series(title="Gradient norm", keys=("rl/gradient_norm",), unit="L2"),
    Series(title="Learning rate", keys=("rl/learning_rate",)),
)


class Report(Record):
    """An experiment's report and interactive dashboard configuration.

    Narrative fields (`title`, `summary`, `verdict`, `tags`, `revisit`, `lead`,
    `body`, `colab_url`) render an editorial reading view with up to one `lead`
    figure at the top followed by Markdown prose, inline figures, and
    collapsible code snippets. `evals`, `perf`, and `ml` power the interactive
    explorer dashboard.
    """

    title: str | None = None
    summary: str | None = None
    tier: ReportTier = "experiment"
    authorship: ReportAuthorship | None = None
    published_at: datetime | None = None
    verdict: Verdict | None = None
    inquiries: tuple[str, ...] = ()
    tags: tuple[str, ...] = ()
    sources: tuple[str, ...] = ()
    revisit: tuple[str, ...] = ()
    colab_url: str | None = None
    lead: ReportPanel | None = None
    body: tuple[BodyBlock, ...] = ()

    evals: tuple[EvalPanel, ...] = (Curve(), Anchors())
    score: Score | None = None
    clock: str | None = None
    baseline: str | None = None
    labels: dict[str, str] = {}
    include: tuple[Include, ...] = ()
    displace_starts: bool = False
    other_metrics: bool = False
    perf: tuple[MetricPanel, ...] = PERF
    ml: tuple[MetricPanel, ...] = ML

    @field_validator("tier", mode="before")
    @classmethod
    def _normalize_tier(cls, value: object) -> object:
        return normalize_report_tier(value)

    @field_validator("authorship", mode="before")
    @classmethod
    def _normalize_authorship(cls, value: object) -> object:
        return normalize_report_authorship(value)

    @field_validator("published_at", mode="before")
    @classmethod
    def _normalize_published_at(cls, value: object) -> object:
        return normalize_published_at(value)

    @model_validator(mode="after")
    def _clean_metadata(self) -> Self:
        inquiries = tuple(dict.fromkeys(i.strip() for i in self.inquiries if i.strip()))
        tags = tuple(dict.fromkeys(t.strip() for t in self.tags if t.strip()))
        sources = tuple(dict.fromkeys(s.strip() for s in self.sources if s.strip()))
        revisit = tuple(dict.fromkeys(item.strip() for item in self.revisit if item.strip()))
        if inquiries != self.inquiries:
            object.__setattr__(self, "inquiries", inquiries)
        if tags != self.tags:
            object.__setattr__(self, "tags", tags)
        if sources != self.sources:
            object.__setattr__(self, "sources", sources)
        if revisit != self.revisit:
            object.__setattr__(self, "revisit", revisit)
        return self

    def resolved_authorship(self) -> ReportAuthorship:
        """Authorship level: `human` only when explicitly set, otherwise `agent`."""
        return resolve_report_authorship(self.authorship)

    def has_narrative(self) -> bool:
        """Whether this report declares editorial prose, a lead figure, or synthesized sources."""
        return self.lead is not None or bool(self.body) or bool(self.sources)

    def resolved_title(self, experiment: str) -> str:
        """Display title: explicit `title`, else first H1 in `body`, else `experiment`."""
        if self.title:
            return self.title
        for block in self.body:
            if isinstance(block, Markdown):
                found = extract_title(block.text)
                if found:
                    return found
        return experiment

    def resolved_summary(self) -> str | None:
        """Short takeaway: explicit `summary`, else first prose paragraph in `body`."""
        if self.summary:
            return self.summary
        for block in self.body:
            if isinstance(block, Markdown):
                found = extract_lead_paragraph(block.text)
                if found:
                    return found
        return None

    def narrative_eval_panels(self) -> tuple[EvalPanel, ...]:
        """Eval panels declared in `lead` and `body`, in display order."""
        panels: list[EvalPanel] = []
        if self.lead is not None and isinstance(
            self.lead, Curve | Matrix | Scorecard | Ranking | Crosstable | Anchors | Leaderboard
        ):
            panels.append(self.lead)
        for block in self.body:
            if isinstance(
                block, Curve | Matrix | Scorecard | Ranking | Crosstable | Anchors | Leaderboard
            ):
                panels.append(block)
        return tuple(panels)

    def all_eval_panels(self) -> tuple[EvalPanel, ...]:
        """Every eval panel the page must compute: `evals` first, then `lead` and `body`."""
        return (*self.evals, *self.narrative_eval_panels())

    def all_metric_panels(self) -> tuple[MetricPanel, ...]:
        """Every metric panel named in `lead`, `body`, `perf`, and `ml`."""
        panels: list[MetricPanel] = []
        if self.lead is not None and isinstance(
            self.lead, Series | Counters | Flame | Pace | Elapsed | Attempts
        ):
            panels.append(self.lead)
        for block in self.body:
            if isinstance(block, Series | Counters | Flame | Pace | Elapsed | Attempts):
                panels.append(block)
        panels.extend(self.perf)
        panels.extend(self.ml)
        return tuple(panels)

    def scores(self, discovered: tuple[Score, ...] = ()) -> tuple[Score, ...]:
        """Page score order, with defaults first and each pinned measure once."""
        defaults = (self.score,) if self.score is not None else discovered
        pinned = (
            p.score
            for p in self.all_eval_panels()
            if isinstance(p, Curve | Scorecard | Leaderboard) and p.score is not None
        )
        return tuple(dict.fromkeys((*defaults, *pinned)))

    def columns(self) -> tuple[str, ...]:
        """Every eval table column a panel names, in first-named order."""
        named: list[str | None] = []
        for panel in self.all_eval_panels():
            if isinstance(panel, Curve):
                named.append(panel.split)
            elif isinstance(panel, Matrix):
                named += [panel.rows, panel.columns]
            elif isinstance(panel, Ranking):
                named.append(panel.by)
            if isinstance(panel, Curve | Matrix | Scorecard | Ranking | Crosstable | Anchors):
                named.extend(panel.filter.keys())
        return tuple(dict.fromkeys(name for name in named if name is not None))

    def keys(self) -> tuple[str, ...]:
        """Every metric key named in `lead`, `body`, `perf`, or `ml`."""
        return tuple(
            dict.fromkeys(
                key
                for panel in self.all_metric_panels()
                if isinstance(panel, Series | Counters)
                for key in panel.keys
            )
        )
