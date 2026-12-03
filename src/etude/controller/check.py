"""Validate a Python experiment's declarations against offline state.

Each declaration stage runs once. Training and evaluation use the runtime's
readers with explicit state, so the launcher and its storage stay outside
this path.
"""

from __future__ import annotations

import sys
from collections.abc import Iterable, Iterator, Sequence
from contextlib import nullcontext, redirect_stdout
from decimal import Decimal
from pathlib import Path
from typing import Literal

from pydantic import computed_field, field_serializer

from etude.call import changed_config, config_type
from etude.controller.declarations import (
    asked,
    read_training_jobs,
    require_checkout,
    require_training_options,
    with_queued_runs,
)
from etude.controller.diagnostics import Issue, causes, declaration
from etude.controller.experiment import (
    EvalFunction,
    ExperimentCommand,
    declared_report,
    read_experiment,
    require_jobs,
)
from etude.errors import (
    EtudeError,
    LauncherError,
    SourceLocation,
)
from etude.eval.records import Benchmark, Match, RoundRobin, TournamentKind
from etude.eval.tournament import StoredRuns, played
from etude.eval.worker import _released_import_fix
from etude.experiment import TrainingRuns, read_tournament_lines, stored_state
from etude.jobs import Evaluation, ExperimentState, evaluation_group
from etude.records import Record
from etude.run import RunListing
from etude.spec import Job
from etude.storage import DirectoryStorage


class PlannedRun(Record):
    address: str
    max_hours: float | None
    max_usd: Decimal | None


class PlannedTournament(Record):
    name: str
    kind: TournamentKind
    entrants: int | None = None
    checkpoints: int | None = None
    matches: int
    games: int | None
    max_hours: float | None
    max_usd: Decimal | None


class Check(Record):
    file: Path
    experiment: str
    issues: tuple[Issue, ...] = ()
    training: tuple[PlannedRun, ...] = ()
    evals: tuple[PlannedTournament, ...] = ()
    source: Path | None = None
    kind: Literal["experiment", "local_recipe", "report_only"] = "experiment"
    eval_skipped: bool = False

    @computed_field  # type: ignore[prop-decorator]  # Pydantic serializes this property.
    @property
    def ok(self) -> bool:
        return all(issue.severity != "error" for issue in self.issues)

    @field_serializer("issues", when_used="json")
    def _json_issues(self, issues: tuple[Issue, ...]) -> tuple[Issue, ...]:
        return tuple(
            issue.model_copy(update={"file": SourceLocation(issue.file, issue.line).display_file})
            for issue in issues
        )


def check_file(
    file: Path,
    given: Sequence[str] = (),
    *,
    experiment: str | None = None,
    source: Path | None = None,
) -> Check:
    """Read declarations, validate them independently, and prepare no work."""
    name = experiment or file.stem
    try:
        definition = read_experiment(file, experiment=name)
        require_training_options(given, definition)
        if definition.train is None and definition.report is None:
            require_jobs(definition)
    except (EtudeError, LauncherError) as error:
        issue = Issue.from_error(error, file)
        if issue.fix is None:
            for cause in causes(error):
                if isinstance(cause, ImportError) and (fix := _released_import_fix(cause)):
                    issue = issue.model_copy(update={"fix": fix})
                    break
        return Check(file=file, experiment=name, source=source, issues=(issue,))

    issues: list[Issue] = []
    training: list[PlannedRun] = []
    evals: list[PlannedTournament] = []
    listing = RunListing.read(DirectoryStorage(source)) if source is not None else None
    state = ExperimentState(experiment=name) if listing is None else stored_state(listing, name)
    recipe = definition.train
    kind: Literal["experiment", "local_recipe", "report_only"] = "experiment"
    if definition.training is None and definition.eval is None:
        kind = "local_recipe" if recipe is not None else "report_only"
    try:
        if definition.training is not None:
            requests = read_training_jobs(
                file, given, experiment=definition.name, state=state, function=definition.training
            )
            known = TrainingRuns(state.runs, requested=(request.id for request in requests))
            requests = [
                request
                for request in requests
                if known.find(request.id, request.job, request.seed) is None
            ]
            for request in requests:
                assert request.id is not None  # Declarations have assigned addresses.
                training.append(
                    PlannedRun(
                        address=request.id,
                        max_hours=request.job.max_hours,
                        max_usd=request.job.max_usd,
                    )
                )
            state = with_queued_runs(state, requests)
        elif recipe is not None:
            with declaration(file, recipe):
                config = config_type(recipe)
                if all(not field.is_required() for field in config.model_fields.values()):
                    default = changed_config(config, "{}")
                    config.model_validate_json(default.model_dump_json(round_trip=True))
    except (EtudeError, LauncherError) as error:
        issues.append(Issue.from_error(error, file))

    eval_skipped = False
    if (evaluate := definition.eval) is not None:
        try:
            evals.extend(_plan_evaluations(file, evaluate, state, listing))
        except EtudeError as error:
            if (
                definition.training is not None
                and issues
                and error.code in {"run_not_found", "policy_not_found"}
            ):
                eval_skipped = True
            else:
                issues.append(Issue.from_error(error, file))
        except LauncherError as error:
            issues.append(Issue.from_error(error, file))
    try:
        declared_report(definition)
    except (EtudeError, LauncherError) as error:
        issues.append(Issue.from_error(error, file))
    return Check(
        file=file,
        experiment=name,
        issues=tuple(issues),
        training=tuple(training),
        evals=tuple(evals),
        source=source,
        kind=kind,
        eval_skipped=eval_skipped,
    )


def _plan_evaluations(
    file: Path, evaluate: EvalFunction, state: ExperimentState, listing: RunListing | None
) -> Iterator[PlannedTournament]:
    """Yield each valid schedule even if a later tournament fails to lower."""
    with declaration(file, evaluate):
        jobs = asked(evaluate, state)
    if not jobs:
        return
    stored = StoredRuns.read(state.experiment, listing) if listing is not None else None
    with declaration(file, evaluate):
        pending: Iterable[Sequence[Match] | None]
        if listing is not None:
            tournaments = [job.recorded(state.experiment) for job in jobs]
            lines = read_tournament_lines(listing, state, tournaments, include_standing=False)
            pending = (
                played(
                    recorded.tournament,
                    experiment=state.experiment,
                    checkpoints=recorded.checkpoints,
                    enter=recorded.entrants,
                    lines=lines,
                    runs=stored,
                ).new
                for recorded in tournaments
            )
        else:
            lines = state.lines
            # None lets lower() schedule every match in a first launch.
            pending = [None] * len(jobs)
        for job, matches in zip(jobs, pending, strict=True):
            lowered = job.lower(state, matches, lines)
            require_checkout(lowered, evaluate)
            (spec,) = evaluation_group(lowered).evaluations
            yield _plan_tournament(lowered, spec)


def _plan_tournament(job: Job, spec: Evaluation) -> PlannedTournament:
    held = spec.tournament
    # Several seatings can describe the same match.
    matches = {match.key: match for match in spec.matches}
    games = (
        None if held.tournament.kind == "suite" else sum(match.games for match in matches.values())
    )
    return PlannedTournament(
        name=held.tournament.name,
        kind=held.tournament.kind,
        entrants=None
        if isinstance(held.tournament, Benchmark)
        else len({p.key for p in held.entrants}),
        checkpoints=None
        if isinstance(held.tournament, RoundRobin)
        else len({ref.key for ref in held.checkpoints}),
        matches=len(matches),
        games=games,
        max_hours=job.max_hours,
        max_usd=job.max_usd,
    )


def show_check(
    file: Path,
    given: Sequence[str],
    *,
    experiment: str | None,
    source: Path | None,
    format: Literal["text", "json"],
) -> int:
    with redirect_stdout(sys.stderr) if format == "json" else nullcontext():
        checked = check_file(file, given, experiment=experiment, source=source)
    if format == "json":
        print(checked.model_dump_json())
    else:
        _show_text(checked, given)
    return 0 if checked.ok else 1


def _show_text(checked: Check, given: Sequence[str]) -> None:
    file = checked.file
    for issue in checked.issues:
        where = SourceLocation(issue.file, issue.line)
        print(f"{where}: {issue.severity}: {issue.message}")
        if issue.fix:
            # Continuation lines align with the code after "  fix: ".
            fix = issue.fix.replace("\n", "\n       ")
            print(f"  fix: {fix}")
    if checked.eval_skipped:
        print("eval_jobs: not checked until training_jobs passes")
    if checked.issues:
        errors = sum(issue.severity == "error" for issue in checked.issues)
        warnings = len(checked.issues) - errors
        counts = [_count(n, label) for n, label in ((errors, "error"), (warnings, "warning")) if n]
        print(f"{file}: {', '.join(counts)}")
    if not checked.ok:
        return
    arguments = list(given)
    if checked.experiment != file.stem:
        arguments.extend(("--experiment", checked.experiment))
    command = ExperimentCommand(file, arguments)
    if checked.kind == "local_recipe":
        print(f"{file}: ok, local recipe: {command.format('run')}; nothing to launch")
        return
    if checked.kind == "report_only":
        print(f"{file}: ok, report only: {command.format('report')}; nothing to launch")
        return
    if checked.source is not None:
        print(f"{file}: ok, from local runs in {checked.source}")
    else:
        print(f"{file}: ok, as a first launch sees it (no stored runs)")
    if checked.training:
        timed = [run.max_hours for run in checked.training if run.max_hours is not None]
        caps = [run.max_usd for run in checked.training if run.max_usd is not None]
        total = f"training  {_count(len(checked.training), 'run')}"
        if timed:
            hours = sum(timed)
            unit = "machine-hour" if hours == 1 else "machine-hours"
            total += f", up to {hours:g} {unit}"
            if len(timed) < len(checked.training):
                total += f" across {_count(len(timed), 'run')} with max_hours"
        if caps:
            total += f", ${sum(caps):.2f}"
            if len(caps) < len(checked.training):
                total += f" across {_count(len(caps), 'run')} with max_usd"
        print(total)
        for run in checked.training:
            print(f"  {run.address}  {_budget(run.max_hours, run.max_usd)}")
    if checked.evals:
        print("eval")
        for tournament in checked.evals:
            counts = [
                _count(count, label)
                for count, label in (
                    (tournament.checkpoints, "checkpoint"),
                    (tournament.entrants, "entrant"),
                )
                if count is not None
            ]
            selected = f"{tournament.kind.replace('_', ' ')}  {', '.join(counts)}"
            schedule = _count(tournament.matches, "match", plural="matches")
            if tournament.games:
                schedule += f"  {_count(tournament.games, 'game')}"
            elif not tournament.matches and tournament.checkpoints == 0 and not tournament.entrants:
                schedule += "  (none stored yet)"
            print(
                f"  {tournament.name}  {selected}  {schedule}"
                f"  {_budget(tournament.max_hours, tournament.max_usd)}"
            )
    if checked.training or any(tournament.matches for tournament in checked.evals):
        print(f"next: {command.format('run', source=checked.source)}")
        planned: tuple[PlannedRun | PlannedTournament, ...] = (*checked.training, *checked.evals)
        if any(job.max_hours is None for job in planned):
            print(f"Colab quote: {command.format('run', rent='NAME', quote=True)}")
        else:
            print(f"GPU quote: {command.format('run', gpu='NAME', quote=True)}")
    else:
        print("nothing to launch" if checked.source is None else "nothing left to launch")


def _budget(hours: float | None, usd: Decimal | None) -> str:
    time = f"max_hours {hours:g}" if hours is not None else "no max_hours: Colab only"
    cap = f"max_usd {usd:.2f}" if usd is not None else "no max_usd: owned pools only"
    return f"{time}  {cap}"


def _count(number: int, noun: str, *, plural: str | None = None) -> str:
    name = noun if number == 1 else plural or noun + "s"
    return f"{number} {name}"
