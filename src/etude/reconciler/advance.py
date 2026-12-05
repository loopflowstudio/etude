"""Reconcile an experiment file against its stored results and scheduler records.

`advance` reads one state, declares training then evaluation, and hands down
new runs. The scheduler's public records are the only memory of a hand-down.
"""

from collections import defaultdict
from collections.abc import Sequence
from contextlib import nullcontext
from dataclasses import dataclass, field
from decimal import Decimal
from itertools import chain
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Literal

from etude.errors import EtudeError, LauncherError
from etude.eval.pool import Terminated
from etude.eval.records import TournamentRun, digest, find_line_experiments
from etude.eval.result import EvalResult
from etude.eval.tournament import Played, StoredRuns, played
from etude.experiment import observe
from etude.experiment_state import TrainingRuns, read_tournament_lines, stored_state
from etude.jobs import (
    EvalGroup,
    EvalJob,
    Evaluation,
    ExperimentState,
    TrainingRunSummary,
    _group_key,
    _hold_group,
    evaluation_group,
    fetch_checkpoints,
    group_evaluations,
)
from etude.launch import client
from etude.launch.listing import show_quote
from etude.launch.records import Standing, require_spending_limit
from etude.launch.rental import AutomaticRental
from etude.launch.target import LaunchTarget
from etude.push import ServerSigner, configured_origin, print_server
from etude.reconciler.declarations import (
    asked,
    capture_for_submission,
    format_known_run,
    publish_local_experiment,
    read_training_jobs,
    require_checkout,
    select_runs,
    with_queued_runs,
)
from etude.reconciler.diagnostics import declaration
from etude.reconciler.experiment import ExperimentFile
from etude.reconciler.smoke import smoke_file
from etude.run import RunListing
from etude.spec import Job, RunRequest, Smoke, Until
from etude.stopping import Stopped, _stop_on_signal
from etude.storage import Storage


@dataclass
class TournamentDecision:
    """What one pass found and did for a tournament; filled in as the pass decides."""

    tournament: str
    new: int
    running: int
    failed: int = 0
    played: int = 0
    recorded: bool = False
    launched: str | None = None
    state: Literal["queued", "running", "would launch", "would queue", "not queued"] | None = None
    reason: str | None = None
    stopped: tuple[str, ...] = ()


@dataclass(frozen=True)
class FailedTraining:
    """The declaration selects a retry. The observed run identifies its original target."""

    job: str
    seed: int | None
    prior: TrainingRunSummary


@dataclass(frozen=True)
class Pass:
    """The outcome of one reconciliation, including work owned by its caller."""

    tournaments: tuple[TournamentDecision, ...]
    submitted: tuple[str, ...]
    refused: tuple[str, ...]
    failed_training: tuple[FailedTraining, ...]

    def require_eval_delivery(self) -> None:
        stopped = {run for each in self.tournaments for run in each.stopped}
        if stopped:
            raise EtudeError("launched_pass_failed", 409, detail=", ".join(sorted(stopped)))


@dataclass(frozen=True)
class _PendingEvaluation:
    job: Job
    spec: Evaluation
    decision: TournamentDecision


@dataclass
class _EnvironmentClaims:
    """Live tournament owners and failed allocations, both keyed by match."""

    owners: dict[str, set[str]] = field(default_factory=dict)
    failed: dict[str, str] = field(default_factory=dict)

    def needs_record(self, tournament: str, found: Played) -> bool:
        # A live worker may still deliver its record after another run delivers its match.
        if not (found.new or found.failed or found.delivered):
            return False
        matches = chain(found.new, found.failed, (each.match for each in found.delivered))
        return not self.owners or all(
            tournament not in self.owners.get(match.key, ()) for match in matches
        )


def advance(
    experiment: ExperimentFile,
    *,
    source: Storage,
    target: LaunchTarget | None = None,
    directory: Path | str | None = None,
    retry_failed: bool = False,
    quote: bool = False,
    smoke_file_first: bool = False,
    given: Sequence[str] = (),
    job: str | None = None,
    seed: int | None = None,
    resume: bool | Literal["unfinished"] = False,
    until: Until | None = None,
    scoped: bool = False,
    retained: tuple[Standing, ...] | None = None,
    declare_local: bool = True,
) -> Pass:
    """One pass. Existing addresses stay put; explicit retries preserve delivered matches.

    `scoped` lists only this experiment, and any other its tournament lines
    name: only for a source in Etude's own layout, such as derived delivery storage.
    A configured server receives the experiment's declaration when `declare_local`
    asks for it or when this pass plays matches here.
    """
    listing = RunListing.read(source, experiments=(experiment.name,) if scoped else None)
    state = observe(listing, experiment.name, retained=retained)
    limit = target.limit(experiment.name) if target is not None else None
    committed = limit.committed_usd if limit is not None else Decimal(0)

    def plan_spend(job: Job) -> str | None:
        nonlocal committed
        # The scheduler checks a resume against the run's existing commitment.
        if limit is None or resume:
            return None
        ask = job.max_usd or Decimal(0)
        if limit.allows(committed, ask):
            committed += ask
            return None
        return (
            f"limit {limit.format_usd(limit.max_usd)}: {limit.format_committed(committed)}; "
            f"asks {limit.format_usd(ask)}"
        )

    print(
        f"{experiment.name}: state from {source.uri('run.json').removesuffix('/run.json')}: "
        f"{_count(len(state.runs), 'training run')}, {_count(len(state.eval_runs), 'eval run')}"
        + (f"; {limit.format_committed(show_limit=True)}" if limit is not None else ""),
        flush=True,
    )
    # A training selection or resume is a pass over those runs alone.
    evaluate = job is None and seed is None and not resume and until is None
    # A run on a pool without storage keeps its records on its host; evaluation from
    # elsewhere sees none of its checkpoints, so say so rather than find nothing to play.
    elsewhere = [run.address for run in state.runs if run.ended and run.stored is None]
    if evaluate and experiment.eval is not None and elsewhere:
        print(
            f"{experiment.name}: {', '.join(elsewhere)} ended without records in this source; "
            "its checkpoints cannot be evaluated from here\n"
            "  fix: pass --source with its host's track ($ETUDE_HOME/machine/track on a "
            "joined host), or give its pool storage",
            flush=True,
        )
    new: list[RunRequest] = []
    requests: list[RunRequest] = []
    refused: list[str] = []
    failed_training: list[FailedTraining] = []
    # One line per declared run, keyed by address; a new run's line waits for its placement.
    lines: dict[str | None, tuple[str, str | None]] = {}
    uids: dict[str, str | None] = {}
    if target is not None and callable(experiment.training):
        assert experiment.file is not None
        requests = read_training_jobs(
            experiment.file,
            given,
            experiment=experiment.name,
            state=state,
            function=experiment.training,
        )
        known = TrainingRuns(state.runs, requested=(r.id for r in requests))
        if job is not None or seed is not None:
            requests = select_runs(requests, job=job, seed=seed)
        if resume is True and len(requests) != 1:
            raise LauncherError("select one run with --job and --seed")
        for request in requests:
            prior = known.find(request.id, request.job, request.seed)
            if resume:
                standing = prior.standing if prior else None
                if resume == "unfinished" and (
                    standing is None
                    or not standing.status.done
                    or standing.status.outcome == "succeeded"
                ):
                    continue
                identity = standing.record.id if standing else request.id
                request = request.model_copy(
                    update={
                        "id": identity,
                        "resume": True,
                        "job": request.job.model_copy(update={"until": until or request.job.until}),
                    }
                )
            elif prior is not None:
                lines[request.id] = format_known_run(request, prior), prior.address
                uids[prior.address] = prior.uid
                if prior.state in {"failed", "stopped"} or (
                    prior.state == "running" and prior.standing is None
                ):
                    failed_training.append(FailedTraining(request.job.name, request.seed, prior))
                continue
            if reason := plan_spend(request.job):
                lines[request.id] = f"{request.id}  new, not queued: {reason}", None
                assert request.id is not None
                refused.append(request.id)
                continue
            new.append(request)
            lines[request.id] = f"{request.id}  new", None
    jobs: list[EvalJob] = []
    if experiment.eval is not None and evaluate:
        try:
            jobs = asked(experiment.eval, with_queued_runs(state, new), local=target is None)
        except EtudeError:
            # A policy of a run left out by the spending limit may be missing.
            for line, _ in lines.values():
                print(line)
            raise
    tournaments = [job.recorded(experiment.name) for job in jobs]
    others = find_line_experiments(tournaments) - {experiment.name}
    policy_lines = read_tournament_lines(
        RunListing.read(source, experiments=others) if scoped and others else listing,
        state,
        tournaments,
        read=observe if target is not None or retained is None else stored_state,
    )
    smoke = Smoke()
    if smoke_file_first and not quote:
        assert experiment.file is not None
        before = (
            smoke_file(experiment, requests)
            if callable(experiment.training)
            else smoke_file(experiment, steps=("eval", "report"), source=source)
        )
        new = before.stamp(new)
        smoke = Smoke(steps=before.rest)
    planned = list(new)
    by_environment: dict[str, _EnvironmentClaims] = defaultdict(_EnvironmentClaims)
    for run in state.eval_runs:
        if run.state not in {"queued", "running", "failed"}:
            continue
        for schedule in run._tournament_matches:
            claims = by_environment[schedule.environment]
            matches = run.matches[schedule.span]
            if run.state == "failed":
                claims.failed.update(dict.fromkeys(matches, run.address))
            else:
                for key in matches:
                    claims.owners.setdefault(key, set()).add(schedule.tournament)
    taken = {run.address for run in state.eval_runs}
    decisions: list[TournamentDecision] = []
    stored = StoredRuns.read(experiment.name, listing) if jobs else None
    groups: dict[str, list[_PendingEvaluation]] = {}
    to_record: list[tuple[TournamentDecision, TournamentRun]] = []
    for evaluation, declared in zip(jobs, tournaments, strict=True):
        name = declared.tournament.name
        claims = by_environment[declared.tournament.environment.identity]
        found = played(
            declared.tournament,
            experiment=experiment.name,
            checkpoints=declared.checkpoints,
            enter=declared.entrants,
            runs=stored,
            lines=policy_lines,
        )
        new_matches = found.pending(retry_failed=retry_failed)
        pending = [match for match in new_matches if match.key not in claims.owners]
        done = TournamentDecision(
            tournament=name,
            new=len(pending),
            running=len(new_matches) - len(pending),
            # Retryable failures are replayed with the new matches, not counted twice.
            failed=0 if retry_failed else len(found.failed) - len(found.retry),
        )
        if claims.failed and not retry_failed:
            retryable = {match.key for match in found.retry}
            ready = []
            stopped: set[str] = set()
            for match in pending:
                key = match.key
                if key in claims.failed and key not in retryable:
                    stopped.add(claims.failed[key])
                else:
                    ready.append(match)
            done.stopped = tuple(sorted(stopped))
            pending = ready
        decisions.append(done)
        if not pending and (quote or not claims.needs_record(name, found)):
            continue
        function = experiment.eval
        assert function is not None
        with (
            declaration(experiment.file, function) if experiment.file is not None else nullcontext()
        ):
            if not pending:
                to_record.append((done, evaluation.resolved(state, policy_lines)))
                continue
            executable = evaluation.lower(state, pending, policy_lines)
            if target is not None:
                require_checkout(executable, function)
            (spec,) = evaluation_group(executable).evaluations
            groups.setdefault(_group_key(executable, spec), []).append(
                _PendingEvaluation(job=executable, spec=spec, decision=done)
            )
            for match in pending:
                claims.owners[match.key] = {name}
    server = ServerSigner.configured() if target is None and not quote else None
    # Hosted reports draw the wanted tournaments as captured: matches to play here
    # mean `eval_jobs(state)` now wants checkpoints an earlier capture lacked.
    if server is not None and (declare_local or groups):
        publish_local_experiment(server, experiment, state, tournaments=tournaments)
    failed_here: EtudeError | None = None
    for group in groups.values():
        members = [each.spec for each in group]
        executables = [each.job for each in group]
        if target is None:
            try:
                held = _play_here(members, executables[0], state, source, directory, server)
            except EtudeError as error:
                if error.code != "match_failed":
                    raise
                # Failed outcomes are stored, so tournaments sharing them are recorded below.
                failed_here = error
                break
            for each, result in zip(group, held, strict=True):
                each.decision.played = result.played
            continue
        executable = group_evaluations(executables, members)
        keys = sorted(m.key for spec in members for m in spec.matches)
        stem = f"{experiment.name}/evals-{digest(keys)[:12]}"
        identity = stem
        number = 2
        while identity in taken:
            identity = f"{stem}-{number}"
            number += 1
        request = RunRequest(id=identity, job=executable, smoke=smoke)
        reason = plan_spend(executable)
        if reason is None:
            planned.append(request)
            taken.add(identity)
        else:
            refused.append(identity)
        for each in group:
            each.decision.state = "not queued" if reason else None
            each.decision.reason = reason
            each.decision.launched = identity if reason is None else None
    quoted = None
    submitted: tuple[str, ...] = ()
    origin = None
    if planned:
        assert target is not None
        if quote:
            quoted = target.preview(planned)
            # A run outside the first wave would wait in the queue, as launch places it.
            wave = {machine.run for machine in quoted.machines}
            for request in new:
                verb = "launch" if request.id in wave else "queue"
                lines[request.id] = f"{request.id}  new, would {verb}", None
            for decision in decisions:
                if decision.launched:
                    decision.state = "would launch" if decision.launched in wave else "would queue"
        else:
            if isinstance(target, AutomaticRental):
                require_spending_limit(experiment.name, limit)
            origin = configured_origin()
            captured = (
                capture_for_submission(
                    experiment, state, tournaments=tournaments if evaluate else None
                )
                if origin
                else None
            )
            submitted = target.submit(planned, declaration=captured)
            placed: dict[str | None, Standing] = {
                item.record.id: item for item in client.standing(experiment.name)
            }
            uids.update((item.record.id, item.record.uid) for item in placed.values())
            for request in new:
                lines[request.id] = f"{request.id}  new, {placed[request.id].placement}", request.id
            for decision in decisions:
                if decision.launched:
                    decision.state = placed[decision.launched].placement
    try:
        for decision, resolved in to_record:
            assert stored is not None
            decision.recorded = stored.record_tournament(
                resolved, directory=directory, source=source, server=server
            )
    finally:
        # A failed write must still leave the addresses of any submitted runs visible.
        has_links = not quote and (
            any(address is not None for _, address in lines.values())
            or any(d.launched is not None for d in decisions)
        )
        if target is not None and has_links and not planned:
            origin = configured_origin()
        for line, address in lines.values():
            print(line)
            if not quote and address is not None:
                print_server(uids[address], origin=origin)
        if quoted is not None:
            show_quote(quoted)
        for decision in decisions:
            _show_tournament(decision)
        if not quote:
            for address in dict.fromkeys(d.launched for d in decisions if d.launched is not None):
                print_server(uids[address], origin=origin)
    if failed_here is not None:
        raise failed_here
    return Pass(tuple(decisions), submitted, tuple(refused), tuple(failed_training))


def _play_here(
    specs: Sequence[Evaluation],
    executable: Job,
    state: ExperimentState,
    source: Storage,
    directory: Path | str | None,
    server: ServerSigner | None,
) -> tuple[EvalResult, ...]:
    """Play with the same verified artifacts a launched run receives as inputs."""
    with _stop_on_signal() as stop, TemporaryDirectory(prefix="etude-eval-") as folder:
        here = fetch_checkpoints(
            tuple(match for spec in specs for match in spec.matches),
            state,
            (),
            Path(folder),
        )
        try:
            return _hold_group(
                EvalGroup(evaluations=tuple(spec.relocate(here) for spec in specs)),
                launched=None,
                checkout=executable.repo,
                directory=directory,
                storages=[source],
                assigned=False,
                stop=stop,
                server=server,
            )
        except Terminated as error:
            raise Stopped(str(error)) from error


def _show_tournament(done: TournamentDecision) -> None:
    line = f"eval {done.tournament}: "
    if done.new or done.running or done.failed:
        line += f"{done.new} new, {done.running} running, {done.failed} failed"
    else:
        line += "nothing to play"
    if done.launched:
        line += f", {done.state} {done.launched}"
    elif done.played:
        line += f", {done.played} played"
    elif done.state:
        line += f", {done.state}"
        if done.reason:
            line += f": {done.reason}"
    if done.recorded:
        line += ", recorded"
    if done.stopped:
        line += f"; failed runs {', '.join(done.stopped)} (--retry-failed retries them)"
    print(line, flush=True)


def _count(number: int, noun: str) -> str:
    return f"{number} {noun}" if number == 1 else f"{number} {noun}s"
