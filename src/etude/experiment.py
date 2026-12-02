"""Read an experiment's stored and scheduler state without keeping pass memory.

`observe` reads a source once and merges the launcher's public `standing`;
`state_of` does the same for a page's already-read data, using only local records.
Author-facing types are defined in `etude.jobs`.
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Iterable, Sequence
from dataclasses import replace
from decimal import Decimal
from pathlib import Path

import etude.jobs as jobs
from etude.checkpoints import PolicyKey
from etude.errors import EtudeError
from etude.eval.records import Line, Match, Tournament, TournamentRun, find_line_experiments
from etude.identity import run_address
from etude.launch import client
from etude.launch.records import Standing
from etude.records import RunRecord
from etude.run import LocatedRun, RunListing, run_key
from etude.spec import Job, declared_address
from etude.storage import Storage
from etude.train.read import RunData, RunSources, read_all
from etude.train.records import ParentRun
from etude.train.report import job_names

__all__ = ("observe",)


def observe(
    source: RunListing | Storage | Path | str,
    experiment: str,
    *,
    keys: Sequence[str] | None = None,
    declarations: Sequence[LocatedRun] | None = None,
    retained: tuple[Standing, ...] | None = None,
) -> jobs.ExperimentState:
    """The experiment's training runs under a directory or bucket and their stored checkpoints.

    A checkpoint whose file Etude did not store, so no digest, is left out:
    nothing can be evaluated without its bytes. Runs' records alone are read:
    no metric block or index.
    """
    return state_of(
        read_all(source, experiment, metrics=frozenset(), keys=keys, declarations=declarations),
        experiment,
        retained=client.standing(experiment) if retained is None else retained,
        scoped=source.scoped if isinstance(source, RunListing) else True,
    )


def stored_state(listing: RunListing, experiment: str) -> jobs.ExperimentState:
    """Observe an experiment from delivered files alone."""
    return state_of(
        read_all(listing, experiment, metrics=frozenset()),
        experiment,
        retained=(),
        scoped=listing.scoped,
    )


def read_tournament_lines(
    listing: RunListing,
    state: jobs.ExperimentState,
    tournaments: Iterable[Tournament | TournamentRun],
    *,
    include_standing: bool = True,
) -> tuple[Line, ...]:
    """Read the lines reachable by these tournaments, sharing one source discovery."""
    found = list(state.lines)
    for name in sorted(find_line_experiments(tournaments) - {state.experiment}):
        outside = observe(listing, name) if include_standing else stored_state(listing, name)
        found.extend(line.seen_from(state.experiment) for line in outside.lines)
    return tuple(found)


class TrainingRuns:
    """Resolve submitted addresses and unambiguous older spellings within one experiment."""

    def __init__(
        self, runs: Iterable[jobs.TrainingRunSummary], *, requested: Iterable[str | None]
    ) -> None:
        claimed = set(requested)
        self._addresses: dict[str, jobs.TrainingRunSummary | None] = {}
        self._uids: dict[str, jobs.TrainingRunSummary] = {}
        self._aliases: dict[str, jobs.TrainingRunSummary | None] = {}
        for run in runs:
            if run.uid is not None:
                self._uids[run.uid] = run
            for address in {run.address, run.stored_address} - {None}:
                assert address is not None
                self._addresses[address] = None if address in self._addresses else run
            data = run.stored
            if data is None or data.file is None:
                continue
            if (
                run.status is None
                and data.address not in claimed
                and data.file.continues is None
                and run.seed is not None
                and (data.file.job_name or data.file.job)
            ):
                alias = declared_address(run.experiment, run.launch, run.seed)
                # Two unclaimed roots leave the declared spelling unresolved.
                self._aliases[alias] = None if alias in self._aliases else run

    def find(
        self, address: str | None, job: Job, seed: int | None, *, uid: str | None = None
    ) -> jobs.TrainingRunSummary | None:
        if uid is not None and uid in self._uids:
            return self._uids[uid]
        if address is None:
            return None
        if address in self._addresses:
            exact = self._addresses[address]
            return exact if exact and (uid is None or exact.uid is None) else None
        root = self._aliases.get(address)
        if (
            root
            and (uid is None or root.uid is None)
            and root.launch == job.name
            and root.seed == seed
            and job.continuation_json is None
        ):
            return root
        return None


def state_of(
    every: Sequence[RunData],
    experiment: str,
    *,
    retained: tuple[Standing, ...] | None = None,
    scoped: bool = True,
) -> jobs.ExperimentState:
    """The experiment's training runs among runs already read, as `observe` finds them.

    A run that recorded no end has failed once this computer's launcher says
    so, and so ends at its last stored checkpoint.
    """
    ours = [
        data
        for data in every
        if data.file is not None
        and data.experiment == experiment
        and data.file.kind != "evaluation"
    ]
    job = job_names(ours)
    retained = client.standing(experiment, local=True) if retained is None else retained
    runs = {
        data.key: jobs.TrainingRunSummary(
            name=data.name,
            experiment=data.experiment,
            job=job[data.key].name,
            launch=job[data.key].launch,
            line=data.name,
            continues=data.file.continues if data.file else None,
            state=data.stored_state,
            checkpoints=jobs.Checkpoints(),
            seed=data.file.seed if data.file else None,
            stored=data,
            last_write=data.last_write,
        )
        for data in ours
    }
    launches = find_eval_groups(retained)
    evals = _evaluations(every, experiment, launches)
    eval_addresses: dict[str, list[str]] = defaultdict(list)
    for key, observed in evals.items():
        eval_addresses[observed.address].append(key)
    training_runs = TrainingRuns(runs.values(), requested=(item.record.id for item in retained))
    committed = Decimal(0)
    for item in retained:
        record = item.record
        committed += item.committed_usd
        name = record.id.removeprefix(experiment + "/")
        if (group := launches.get(record.id)) is not None:
            keys: list[str] = []
            schedules: list[jobs._TournamentMatches] = []
            for evaluation in group.evaluations:
                start = len(keys)
                keys.extend(
                    Match.model_validate(m.model_dump(), context={"experiment": experiment}).key
                    for m in evaluation.matches
                )
                schedules.append(
                    jobs._TournamentMatches(
                        tournament=evaluation.definition.name,
                        environment=evaluation.definition.environment.identity,
                        span=slice(start, len(keys)),
                    )
                )
            key = run_key(record)
            summary = evals.pop(key, None)
            if summary is None and record.uid is not None:
                summary = evals.pop(record.id, None)
            if summary is None and record.uid is None:
                candidates = eval_addresses.get(record.id, ())
                if len(candidates) == 1:
                    summary = evals.pop(candidates[0], None)
            summary = summary or jobs.EvalRunSummary(name=name, state="queued")
            summary = replace(summary, matches=tuple(keys), _tournament_matches=tuple(schedules))
            evals[key] = _join_allocation(summary, item)
            continue
        spec = record.launch.spec
        training = training_runs.find(record.id, spec, record.seed, uid=record.uid)
        address = training.address if training else record.id
        previous = training.uid if training else None
        key = record.uid or previous or address
        if training is not None and (previous or address) != key:
            runs.pop(previous or address)
        if training is None:
            training = jobs.TrainingRunSummary.queued(name, experiment, spec.name, record.seed)
        if training.continues is None and (raw := spec.continuation_json) is not None:
            edge = ParentRun.model_validate_json(raw).continuation(
                spec.until.clock if spec.until else None
            )
            training = replace(training, continues=edge)
        runs[key] = _join_allocation(training, item)
    return jobs.ExperimentState(
        experiment=experiment,
        runs=_training_lines(runs, scoped=scoped),
        eval_runs=tuple(evals.values()),
        committed_usd=committed,
    )


def _training_lines(
    runs: dict[str, jobs.TrainingRunSummary],
    *,
    scoped: bool,
) -> tuple[jobs.TrainingRunSummary, ...]:
    sources = RunSources(
        (
            (address, record)
            for address, run in runs.items()
            for record in (
                run.stored.file if run.stored else None,
                run.standing.record if run.standing else None,
            )
            if record is not None
        ),
        scoped=scoped,
    )
    ancestry = sources.ancestry(
        {address: edge for address, run in runs.items() if (edge := run.continues) is not None}
    )
    summaries = []
    for address, ancestors in ancestry.items():
        run = runs[address]
        first = runs[ancestors.first]
        parent = runs[ancestors.parent] if ancestors.parent else None
        saved = jobs.Checkpoints(
            record.model_copy(
                update={
                    "run": run.name,
                    "experiment": run.experiment,
                    "line": ancestors.line,
                    "policy": PolicyKey(
                        experiment=run.experiment,
                        job=first.job,
                        seed=first.seed,
                        role=record.role,
                    ),
                }
            )
            for record in (run.stored.checkpoints if run.stored else ())
            if record.artifact.sha256 is not None and record.artifact.size_bytes is not None
        )
        summaries.append(
            replace(
                run,
                parent_address=(parent.stored_address or parent.address) if parent else None,
                line=ancestors.line,
                _line_key=ancestors.line_key,
                checkpoints=saved,
            )
        )
    return tuple(summaries)


def find_eval_groups(retained: Sequence[Standing]) -> dict[str, jobs.EvalGroup]:
    launches = {}
    for item in retained:
        try:
            launches[item.record.id] = jobs.evaluation_group(item.record.launch.spec)
        except EtudeError as error:
            if error.code != "not_an_evaluation_job":
                raise
    return launches


def locate_evaluation_members(
    folders: dict[str, RunRecord], launches: dict[str, jobs.EvalGroup]
) -> dict[str, str]:
    """Map physical tournament folders to the launch that owns their results."""
    owners = {
        folder + member + "/": run_key(record)
        for folder, record in folders.items()
        for member in record.members or ()
    }
    legacy = {
        (address, spec.address)
        for address, group in launches.items()
        for spec in group.evaluations
        if spec.experiment is not None
    }
    for folder, record in folders.items():
        if folder in owners or record.members is not None:
            continue
        # A retained launch alone cannot claim a standalone tournament of the same name.
        member = run_address(record.id, record.experiment)
        suffix = "/" + member + "/"
        if not folder.endswith(suffix):
            continue
        parent = folder.removesuffix(suffix)
        parent_record = folders.get(parent + "/")
        if parent_record and parent_record.members is not None:
            continue  # A portable group declares its entire membership.
        parts = parent.split("/")
        for candidate in ("/".join(parts[-2:]), parts[-1]):
            if (candidate, member) in legacy:
                owners[folder] = candidate
                break
    return owners


def _evaluations(
    every: Sequence[RunData], experiment: str, launches: dict[str, jobs.EvalGroup]
) -> dict[str, jobs.EvalRunSummary]:
    copies = [
        d for d in every if d.file and d.file.kind == "evaluation" and d.experiment == experiment
    ]
    owners = locate_evaluation_members(
        {d.eval_folder: d.file for d in copies if d.eval_folder and d.file}, launches
    )
    inputs: dict[str, list[RunData]] = defaultdict(list)
    for data in copies:
        owner = owners.get(data.eval_folder or "")
        inputs[owner or data.key].append(data)

    summaries: dict[str, jobs.EvalRunSummary] = {}
    for address, files in inputs.items():
        # A copied launch may have a newer writer or a later delivery of that writer's end.
        root = max(
            (data for data in files if data.eval_folder not in owners),
            key=lambda d: (
                d.writers[-1].started_ms if d.writers else -1,
                d.outcome is not None,
                d.last_write.timestamp() if d.last_write else 0,
            ),
            default=None,
        )
        state = root.stored_state if root else "running"
        summaries[address] = jobs.EvalRunSummary(
            name=root.name if root else address.removeprefix(experiment + "/"),
            state=state,
            last_write=max((d.last_write for d in files if d.last_write), default=None),
            stored=root,
            file_state=state,
        )
    return summaries


def _join_allocation[Run: (jobs.TrainingRunSummary, jobs.EvalRunSummary)](
    run: Run, item: Standing
) -> Run:
    """Join the accepted file outcome to the allocation that could have written it."""
    status = item.status
    data = run.stored
    writers = data.writers if data else ()
    latest = writers[-1] if writers else None
    outcome = data.outcome if data else None
    # read_located accepts the latest writer's end, or an anonymous legacy end.
    # After an explicit resume, only an end attributed to the new allocation counts.
    ended_here = False
    if outcome and latest and status.attempt is not None:
        if latest.attempt == status.attempt:
            ended_here = outcome.writer == latest.writer
        elif latest.attempt and status.attempt:
            outcome = None
    if data and data.file and data.file.members is not None:
        if status.phase == "queued" or (status.attempt is not None and not ended_here):
            outcome = None
    if item.record.launch.resume_after and not ended_here:
        outcome = None

    phase = status.phase
    state: jobs.RunState
    allocation_phase: jobs.AllocationPhase | None = None
    if outcome and (outcome.state != "stopped" or (status.done and status.outcome == "succeeded")):
        state = outcome.state
    elif status.done:
        state = "finished" if status.outcome == "succeeded" else "failed"
    elif ended_here and phase != "queued":
        # The writer stopped, but the launcher still owns continuation.
        state, allocation_phase = item.placement, "stopped"
    elif (
        phase in ("renting", "setting_up")
        and status.attempt is not None
        and any(w.attempt == status.attempt for w in writers)
    ):
        state = "running"
    else:
        state = item.placement
        allocation_phase = phase if phase in ("renting", "setting_up", "stopping") else None
    return replace(run, state=state, standing=item, allocation_phase=allocation_phase)
