"""The provisioner's scheduler places admitted runs and reconciles their sessions.

A run may use a pool's machines you own, rent from an on-demand, or both; a
free owned machine is always used before anything is rented. Each pool and
on-demand (a supply) has its own placement lock, and `tick` visits every pool
before any on-demand.

Four rules hold whatever fails:

1. A rental's identity is stored and claimed before the provider is asked for it.
   Only the claimer asks, once. A lost reply is looked up, never asked again.
2. A rental carries its own deadline and independent best-effort shutdown.
3. A run's code starts at most once per attempt; its session enforces it.
4. A rental has ended only on a dated confirmation, never on an empty listing.

`tick` may run in any number of processes at once. Versioned writes decide who
takes each step.
"""

from __future__ import annotations

import hashlib
import json
import math
import subprocess
import time
from collections.abc import Callable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import TYPE_CHECKING, get_args
from uuid import uuid4

from etude.deadline import limit_time, remaining
from etude.errors import EtudeError, LauncherError, explain, sanitize
from etude.identity import resume_conflicts
from etude.launch.commands import ProviderKind
from etude.launch.errors import (
    DispatchRefused,
    ProviderRejected,
    ProviderUnavailable,
    Refused,
)
from etude.launch.executor import Execution, ProviderService
from etude.launch.logging import bounded
from etude.launch.pacing import Pacer, pace_state
from etude.launch.provisioner.machines import (
    Allocation,
    Safeguards,
    creation_guard,
)
from etude.launch.records import (
    CAPACITY_REFUSED,
    RETRYABLE,
    STOCK_IMAGE,
    TRY_EXEMPT,
    Availability,
    Capacity,
    Diagnostic,
    Hardware,
    HourlyRate,
    Image,
    LogProducer,
    LogSelection,
    LogSnapshot,
    LogStream,
    Machine,
    MachineStatus,
    MachineTemplate,
    Offer,
    OnDemand,
    PlacementWait,
    Pool,
    Provider,
    Quote,
    Rental,
    RentalCost,
    RentalSupply,
    RentalTerms,
    RunAttempt,
    RunConsole,
    RunObservation,
    Session,
    Spend,
    Stale,
    Standing,
    Status,
    Storage,
    Supply,
    Target,
    affordable_seconds,
    refusal,
)
from etude.launch.scheduler.costs import (
    Budget,
    Place,
    has_unbilled_time,
    price_rental,
    rental_cost,
    run_share,
)
from etude.launch.scheduler.placement import (
    Placement,
    PlannedRun,
    WaitingRun,
    funded_group,
    quote_placements,
    rental_wave,
)
from etude.launch.scheduler.resources import UsageVector, effective_capacity
from etude.launch.schemas import (
    Finished,
    Observation,
    Packet,
    Progress,
    Work,
    describe_attempt,
)
from etude.launch.storage.bucket import longest_grant
from etude.push import (
    ServerGrantTarget,
    ServerSigner,
)
from etude.records import Cause, Outcome, RunRecord
from etude.spec import Job, RunRequest
from etude.storage_timeout import StorageUnavailable
from etude.transport import attribute, observe

if TYPE_CHECKING:
    from etude.launch.store import LauncherStore

Clock = Callable[[], datetime]
# How the scheduler reaches a machine you own, or the provider behind an on-demand.
Reach = Callable[[Machine | OnDemand], Execution]
# Upload runs' source archives to the named storage before a machine there needs them.
StageSources = Callable[[str, Sequence[RunRecord]], None]
# How often a pass may fetch a running job's log.
_JOB_LOG_SECONDS = 30.0
# A log read without a supply's `log_seconds`: one stalled bucket must not hold
# the pass that ends every other machine at its deadline.
_LOG_SECONDS = 30.0
_BILL_INTERVAL = timedelta(hours=1)
_OFFER_TTL = timedelta(seconds=60)
_RATE_LIMIT_INITIAL = timedelta(minutes=1)
_RATE_LIMIT_MAX = timedelta(minutes=30)


def _remaining_budget(
    job: Job, paid: Sequence[RunAttempt], spent: Decimal, now: datetime
) -> Budget:
    seconds = sum(
        max(0, ((a.finished_at or now) - a.started_at).total_seconds())
        for a in paid
        if a.started_at is not None
    )
    return Budget.from_job(job, elapsed=seconds, spent=spent)


def _utcnow() -> datetime:
    return datetime.now(UTC)


def _id() -> str:
    return uuid4().hex[:12]


def _refused(session: Session, *, owned: bool = False) -> str:
    if owned:
        return (
            f"machine refused ({session.machine}): {session.refusal}"
            if session.refusal is not None
            else f"machine refused ({session.machine})"
        )
    return (
        f"provider refused: {session.refusal}"
        if session.refusal is not None
        else "provider refused capacity"
    )


def _paid(attempts: Sequence[RunAttempt]) -> list[RunAttempt]:
    """Attempts that held a machine: a definite refusal acquired none."""
    return [attempt for attempt in attempts if attempt.cause != CAPACITY_REFUSED]


def _tries(attempts: Sequence[RunAttempt]) -> int:
    return sum(attempt.cause not in TRY_EXEMPT for attempt in attempts)


_NO_CUDA = "no free machine with CUDA"


def _folder_wait(
    folders: Mapping[str, Session], machine: str | None, storage: str | None
) -> str | None:
    for run, holder in folders.items():
        if holder.storage is None:
            if holder.machine != machine:
                return f"run {run!r} keeps its files on machine {holder.machine!r}"
        elif storage is None:
            return f"run {run!r} keeps its files in storage {holder.storage!r}; choose a pool with storage"
    return None


@dataclass(frozen=True)
class _OpenSession:
    session: Session
    machine: Machine
    capacity: Capacity
    used: UsageVector


def _new_session(id: str, supply: Supply, machine: Machine, now: datetime) -> Session:
    """A session not yet claimed; only a rented machine's starts by itself."""
    return Session(
        id=id,
        supply=supply.name,
        machine=machine.name,
        storage=machine.storage,
        planned_at=now,
        claimed_at=None,
        provider_id=None,
        started_at=None,
        refused_at=None,
        ended_at=None,
        version=1,
        autorun=machine.kind == "rented",
    )


class Scheduler:
    def __init__(
        self,
        store: LauncherStore,
        services: Mapping[str, Reach],
        clock: Clock = _utcnow,
        sleep: Callable[[float], None] = time.sleep,
        *,
        sign_run: Callable[[RunRecord], ServerSigner | None] | None = None,
        stage_sources: StageSources | None = None,
        retain_clients: bool = True,
        placement_waits: Mapping[str, PlacementWait] | None = None,
    ) -> None:
        self._store = store
        self._services = {
            name: service
            if isinstance(service, ProviderService)
            else ProviderService(
                service,
                safeguards=getattr(service, "safeguards", Safeguards()),
                stock_image=getattr(service, "stock_image", name in get_args(ProviderKind)),
                startup_seconds=getattr(service, "startup_seconds", 0),
            )
            for name, service in services.items()
        }
        self._reached: dict[tuple[str, str, str | None, MachineTemplate | None], Execution] = {}
        self._trouble = dict(placement_waits or {})
        self._billed_at: datetime | None = None
        self._offers: dict[MachineTemplate, tuple[datetime, Offer]] = {}
        self._provider_quiet: dict[str, tuple[datetime, timedelta]] = {}
        # By attempt: how much of a running job's log was stored when last fetched, and when.
        self._job_logs: dict[str, tuple[int, datetime]] = {}
        self._grants: dict[str, float] = {}  # by storage: a storage never changes once added
        self._clock = clock
        self._sleep = sleep
        self._sign_run = sign_run
        self._stage_sources = stage_sources
        self._retain_clients = retain_clients

    def _usd_per_hour(self, session: Session) -> Decimal:
        rental = self._store.rental_for(session)
        return Decimal(0) if rental is None else rental.usd_per_hour

    def _kept_rental(self, session: Session) -> bool:
        rental = self._store.rental_for(session)
        return rental is not None and rental.kept

    def _live(self, session: Session, now: datetime) -> bool:
        rental = self._store.rental_for(session)
        return (
            session.ended_at is None
            and session.refused_at is None
            and (rental is None or now < rental.deadline)
        )

    # What a caller uses

    def set_provider(self, provider: Provider) -> None:
        """Record an account that supplies machines on demand. Its service must be one held here."""
        if provider.kind not in self._services:
            raise LauncherError(f"unsupported provider kind {provider.kind!r}")
        self._store.set_provider(provider)

    def providers(self) -> tuple[Provider, ...]:
        return self._store.providers()

    def add_storage(self, storage: Storage) -> None:
        """Record a place in a bucket for rentals' records. It cannot be changed afterwards."""
        self._store.add_storage(storage)

    def storages(self) -> tuple[Storage, ...]:
        return self._store.storages()

    def add_pool(self, pool: Pool) -> None:
        """Make a pool of machines you own available to launch on."""
        self._store.add_pool(pool)

    def _validate_template(self, supply: RentalSupply) -> None:
        self._rental_service(supply)
        if problem := supply.ondemand.template.refusal(supply.provider_kind):
            raise LauncherError(problem)

    def add_ondemand(self, ondemand: OnDemand) -> None:
        """Make an on-demand available to rent from. Its provider's service must be held here."""
        account = self._store.find_provider(ondemand.template.provider)
        # Not yet stored, so its provider kind is resolved as `rental_supply` would.
        kind = account.kind if account else ondemand.template.provider
        self._validate_template(RentalSupply(ondemand=ondemand, provider_kind=kind))
        # Fixed here, so changing the provider later cannot move a live rental's records.
        named = ondemand.storage or (account.storage if account else None)
        if named is not None:
            ondemand = ondemand.model_copy(update={"storage": self._store.storage(named).name})
        self._store.add_ondemand(ondemand)

    def ondemands(self) -> tuple[OnDemand, ...]:
        return self._store.ondemands()

    def set_startup(self, name: str, seconds: float | None) -> None:
        """Change a pool's or on-demand's startup allowance for future sessions; None removes it."""
        supply = self._store.supply(name)
        if isinstance(supply, Pool):
            self._store.set_pool_startup(name, seconds)
        else:
            self._store.change_ondemand(
                OnDemand.model_validate({**supply.model_dump(), "startup_seconds": seconds})
            )

    def set_ondemand_max(self, name: str, maximum: int) -> None:
        """Bound automatic renting; machines already rented keep their windows."""
        if maximum < 0:
            raise LauncherError("an on-demand's machine limit must be zero or greater")
        self._store.change_ondemand(
            self._store.ondemand(name).model_copy(update={"max_machines": maximum})
        )

    def set_ondemand_image(self, name: str, image: Image) -> None:
        """Change the image an on-demand's next machines boot. Running ones are untouched."""
        supply = self._store.rental_supply(name)
        template = supply.ondemand.template.model_copy(update={"image": image})
        changed = supply.ondemand.model_copy(update={"template": template})
        self._validate_template(RentalSupply(ondemand=changed, provider_kind=supply.provider_kind))
        self._store.change_ondemand(changed)

    def set_default(self, pool: str | None = None, *, rent: str | None = None) -> None:
        """Choose where runs go when a launch names neither a pool nor an on-demand."""
        if pool is None and rent is None:
            raise LauncherError("a default needs a pool, an on-demand or both")
        self._store.set_default_target(Target(pool=pool, rent=rent))

    def default_target(self) -> Target:
        """Where a queue or launch goes when it names neither a pool nor an on-demand."""
        return self._store.default_target()

    def target(self, pool: str | None, rent: str | None) -> Target:
        """The named pool and on-demand, or the default target with a turned-off pool left out."""
        if pool is not None or rent is not None:
            return Target(pool=pool, rent=rent)
        target = self._store.default_target()
        if target.pool is not None and self._store.pool(target.pool).off:
            if target.rent is None:
                raise LauncherError(
                    f"default pool {target.pool!r} is turned off; name a pool with --pool"
                    " or an on-demand with --rent"
                )
            target = Target(rent=target.rent)
        if target.pool is None and target.rent is None:
            raise LauncherError("no default; name a pool with --pool or an on-demand with --rent")
        return target

    def machines(self, supply: str) -> tuple[Machine, ...]:
        """A pool's machines, or every machine rented from an on-demand so far."""
        return self._store.machines(supply)

    def rent(self, ondemand: str, hours: float, max_usd: Decimal | None = None) -> str:
        """Hold a machine from an on-demand until a deadline, for runs to be launched onto.

        Launching does this for itself when no existing machine has room; doing
        it by hand pays for setup once across several launches. Returns the
        machine's name. It ends at its deadline, or sooner with `terminate`.
        """
        with self._store.lock(ondemand, self._clock) as acquired:
            if not acquired:
                raise LauncherError(f"on-demand {ondemand!r} is busy")
            now = self._clock()
            supply = self._store.ondemand(ondemand)
            offer = self._rentable(supply, manual=True)
            if offer is None:
                raise LauncherError(
                    f"on-demand {ondemand!r} has no machine to rent right now: "
                    + self._trouble[ondemand].message
                )
            price = offer.usd_per_hour
            life = hours * 3600
            if price is not None and price > 0 and max_usd is not None:
                reservation = self._ondemand_service(ondemand).safeguards.reservation_hours
                life = min(life, affordable_seconds(price, max_usd, reservation))
            if life < 1:
                raise LauncherError("a rental needs hours, and dollars for at least a second")
            longest = self._longest_rental(supply)
            if life > longest:
                raise LauncherError(
                    f"on-demand {ondemand!r} keeps records in a storage whose grants last at "
                    f"most {longest / 3600:g} hours"
                )
            session, rented, rental = self._make_rental(
                supply,
                offer,
                life,
                now,
                kept=True,
                cap_usd=max_usd,
                hardware=offer.hardware,
            )
            self._store.plan(session, (), rented, rental)
            self._tick_supply(supply, self._clock())
            return session.machine

    def session(self, id: str) -> Session:
        """Internal journal session named in a run attempt."""
        return self._store.session(id)

    def rentals(self) -> tuple[RentalCost, ...]:
        """Paid windows and their cost from retained bills, including terminated machines."""
        now = self._clock()
        return tuple(
            price_rental(rental, self._store.machine(rental.machine), now)
            for rental in self._store.rentals()
        )

    def machine_statuses(self, *, ended: bool = False) -> tuple[MachineStatus, ...]:
        """Machines in CLI order, with their current allocations. All reads are local."""
        with self._store.reading():
            now = self._clock()
            supplies: tuple[Supply, ...] = (*self.pools(), *self.ondemands())
            machines = self._store.machines(held_only=not ended)
            windows = {r.machine: r for r in self._store.rentals(held_only=not ended)}
            allocated = self._store.allocated_runs()
        by_supply: dict[str, list[Machine]] = {}
        for machine in machines:
            by_supply.setdefault(machine.supply, []).append(machine)
        statuses = []
        for supply in supplies:
            for machine in by_supply.get(supply.name, []):
                cost = None
                if machine.kind == "rented" and machine.refused_at is None:
                    rental = windows.get(machine.name)
                    if rental is None:
                        continue
                    cost = price_rental(rental, machine, now)
                statuses.append(
                    MachineStatus(
                        machine=machine,
                        observed_at=now,
                        pool_off=isinstance(supply, Pool) and supply.off,
                        spot=isinstance(supply, OnDemand) and supply.template.spot,
                        cost=cost,
                        runs=tuple(allocated.get(machine.name, ())),
                    )
                )
        return tuple(statuses)

    def now(self) -> datetime:
        """The time by the clock this scheduler reads every record against."""
        return self._clock()

    def turn_pool(self, name: str, *, off: bool) -> None:
        """Stop or resume sending new runs to a pool. Runs already there are untouched."""
        self._store.turn_pool(name, off=off)

    def pools(self) -> tuple[Pool, ...]:
        return self._store.pools()

    def availability(self, rent: str, *, timeout: float | None = None) -> Availability:
        """Ask an on-demand's provider what it would rent now and at what price.

        This waits on the provider, within `timeout` seconds when given. It rents nothing.
        """
        ondemand = self._store.ondemand(rent)
        with limit_time(timeout):
            offer = self._offer(ondemand)
        in_use = self._in_use(ondemand)
        problem = refusal(ondemand, in_use, offer)
        return Availability(
            ondemand=rent,
            offer=offer,
            spot=ondemand.template.spot,
            max_usd_per_hour=ondemand.max_usd_per_hour,
            in_use=in_use,
            max_machines=ondemand.max_machines,
            observed_at=self._clock(),
            refusal=problem.message if problem is not None else None,
        )

    def preview(
        self,
        records: Sequence[RunRecord],
        *,
        offer: Offer | None,
        terms: RentalTerms | None,
        limit_usd: Decimal | None,
    ) -> Quote:
        """Place and price using only the caller's database snapshot and cached offer.

        A target with an on-demand needs its offer and terms; a pool needs neither.
        """
        return quote_placements(
            self._capacity(records, offer=offer, terms=terms),
            {run.id: run.id for run in records},
            self._store.supply,
            limit_usd,
        )

    def _diagnose(
        self,
        operation: str,
        message: str,
        error: BaseException | None = None,
        *,
        supply: str | None = None,
        session: str | None = None,
        attempt: str | None = None,
        exit_code: int | None = None,
    ) -> None:
        message = bounded(message + ("; " + explain(error) if error else ""))
        context = [session, attempt, operation, message]
        if supply is not None:
            context.append(supply)
        identity = hashlib.sha256(json.dumps(context).encode()).hexdigest()
        self._store.retain_diagnostic(
            Diagnostic(
                id=identity,
                observed_at=self._clock(),
                operation=operation,
                message=message,
                supply=supply,
                session=session,
                attempt=attempt,
                exception=type(error).__name__ if error else None,
                exit_code=error.returncode
                if isinstance(error, subprocess.CalledProcessError)
                else exit_code,
                timeout=error.timeout if isinstance(error, subprocess.TimeoutExpired) else None,
            )
        )

    def _stage(self, ondemand: OnDemand, runs: Sequence[RunRecord]) -> None:
        """Put the runs' source archives in the on-demand's storage before renting for them.

        A rental's window starts when it is made, so no paid machine waits on an upload.
        """
        if self._stage_sources is not None:
            if ondemand.storage is None:
                raise LauncherError(f"on-demand {ondemand.name!r} has no storage")
            self._stage_sources(ondemand.storage, runs)
            return
        service = self._reach(ondemand)
        for repo, commit in sorted(
            {
                (r.launch.spec.repo, r.launch.spec.revision)
                for r in runs
                if r.launch.spec.repo and r.launch.spec.revision
            }
        ):
            service.stage(repo, commit)

    def _capacity(
        self,
        records: Sequence[RunRecord],
        *,
        offer: Offer | None,
        terms: RentalTerms | None,
    ) -> list[Placement]:
        """Preview the first wave without claiming capacity.

        Existing sessions take work before unrefused free machines of the pool,
        then rentals from the on-demand up to its remaining machine capacity,
        then recently refused free machines of the pool only when nothing else
        could place any work. Runs left over wait in the queue. Nothing is
        claimed here. The records all name one pool/on-demand target.
        """
        placements: list[Placement] = []
        target = Target(pool=records[0].launch.pool, rent=records[0].launch.rent)
        pool = None if target.pool is None else self._store.pool(target.pool)
        ondemand = None if target.rent is None else self._store.ondemand(target.rent)
        label = " or ".join(name for name in (target.pool, target.rent) if name is not None)
        now = self._clock()
        pending = {
            r.id: WaitingRun(run=r, budget=self._admission_budget(r, now, committed=True))
            for r in records
        }
        folders = {
            run.id: self._folders(
                run, self._store.holding_session(run.id) if run.launch.resume_after else None
            )
            for run in records
        }
        reason = "no free machine"
        folder_reason: str | None = None
        funding_reason: str | None = None
        if pool is not None and pool.off:
            raise LauncherError(f"pool {pool.name!r} is turned off")

        def place_on_machine(
            supply: Supply,
            machine: Machine,
            capacity: Capacity,
            used: UsageVector,
            session: Session | None = None,
        ) -> None:
            nonlocal reason, folder_reason, funding_reason
            hardware = [w.run for w in pending.values() if machine.accepts(w.run.launch.spec)]
            if not hardware:
                reason = _NO_CUDA
                return
            fit = []
            storage = machine.storage if session is None else session.storage
            for run in hardware:
                if wait := _folder_wait(folders[run.id], machine.name, storage):
                    folder_reason = wait
                else:
                    fit.append(run)
            if not fit:
                return
            rental = self._store.rental_for(session) if session is not None else None
            peers = (
                self._places(session, rental, now, project=True).values()
                if session and rental
                else ()
            )

            def joining(candidate: WaitingRun) -> WaitingRun:
                if session and rental and candidate.run.launch.resume_after:
                    budget = self._remaining(candidate.run, now, committed=True, joining=session.id)
                    return WaitingRun(run=candidate.run, budget=budget)
                return candidate

            rate = rental or HourlyRate(usd_per_hour=Decimal(0))
            planned = funded_group(
                (joining(pending[run.id]) for run in fit),
                capacity,
                used,
                rate.usd_per_hour or Decimal(0),
                now,
                supply_name=supply.name,
                peers=peers,
                window=(rental.deadline - now).total_seconds() if rental else math.inf,
            )
            if isinstance(planned, PlacementWait):
                if planned.blocked:
                    funding_reason = planned.message
                else:
                    reason = planned.message
                return
            placements.append(
                Placement(
                    runs=planned,
                    seconds=None,
                    supply=supply.name,
                    session=session,
                    machine=machine,
                    rate=rate,
                    capacity=capacity,
                )
            )
            for p in planned:
                del pending[p.run.id]

        for supply in (pool, ondemand):
            if supply is None:
                continue
            for opened in self._open_sessions(supply, now):
                if not pending:
                    break
                place_on_machine(
                    supply,
                    opened.machine,
                    opened.capacity,
                    opened.used,
                    opened.session,
                )
        used: set[str] = set()

        def place_owned(pool: Pool, *, allow_refused: bool) -> None:
            nonlocal reason
            while pending:
                owned = self._free_owned(pool, now, excluded=used, allow_refused=allow_refused)
                if owned is None:
                    if not allow_refused and reason != _NO_CUDA:
                        reason = self._trouble[pool.name].message
                    break
                used.add(owned.name)
                place_on_machine(
                    pool,
                    owned,
                    effective_capacity(pool.capacity, observed=owned.observed_hardware),
                    UsageVector(),
                )

        if pool is not None:
            place_owned(pool, allow_refused=False)
        rentable = {}
        if ondemand is not None and pending:
            for name, candidate in pending.items():
                if missing := _folder_wait(folders[name], None, ondemand.storage):
                    folder_reason = missing
                else:
                    rentable[name] = candidate
        if ondemand is not None and rentable:
            assert terms is not None and offer is not None
            wave = rental_wave(
                ondemand,
                rentable,
                now,
                startup_reserve=ondemand.startup_reserve(terms.startup_seconds),
                offer=lambda additional: self._rentable(
                    ondemand, additional=additional, offer=offer
                ),
                in_use=lambda: self._in_use(ondemand),
                longest=self._longest_rental(ondemand),
                reservation_hours=terms.reservation_hours,
            )
            placements.extend(wave.placements)
            if wave.wait is not None and wave.wait.blocked:
                funding_reason = wave.wait.message
            elif wait := wave.wait or self._trouble.get(ondemand.name):
                reason = wait.message
        if pool is not None and not placements:
            place_owned(pool, allow_refused=True)
        if not placements:
            raise LauncherError(
                f"cannot launch on {label}: {funding_reason or folder_reason or reason}"
            )
        return placements

    def status(self, run: str) -> Status:
        """Look once at everything, then say where this run stands."""
        self.tick()
        return self.read(run)

    def standing(
        self,
        experiment: str | None = None,
        *,
        job: str | None = None,
        unfinished: bool = False,
    ) -> tuple[Standing, ...]:
        """Read all runs labelled with this experiment."""
        return self._standing(experiment, job, self._clock(), unfinished=unfinished)

    def _standing(
        self,
        experiment: str | None,
        job: str | None,
        now: datetime,
        *,
        unfinished: bool = False,
    ) -> tuple[Standing, ...]:
        return tuple(
            Standing(record=r, status=status)
            for r in self._store.runs(experiment=experiment, job=job, unfinished=unfinished)
            if not (status := self._read(r, now)).done or not unfinished
        )

    def observe_runs(
        self, experiment: str, positions: Mapping[str, Mapping[str, int]] | None
    ) -> RunObservation:
        """Read standings and watched logs in one snapshot.

        On initial attachment, `None` watches each unfinished run from the start
        of its current submission.
        """
        with self._store.reading():
            now = self._clock()
            runs = self._standing(experiment, None, now)
            if positions is None:
                positions = {item.record.id: {} for item in runs if not item.status.done}
            consoles = {
                item.record.id: self._run_console(
                    item.status, offsets, now, resume_after=item.record.launch.resume_after
                )
                for item in runs
                if (offsets := positions.get(item.record.id)) is not None
            }
            return RunObservation(runs=runs, consoles=consoles)

    def runs(
        self,
        *,
        done: bool = False,
        job: str | None = None,
        experiment: str | None = None,
    ) -> tuple[RunRecord, ...]:
        """Runs oldest first, filtered without advancing execution. `done` includes history."""
        return tuple(
            r
            for r in self._store.runs(experiment=experiment, job=job, unfinished=not done)
            if done or not self.read(r.id).done
        )

    def _unfinished_statuses(self) -> list[Status]:
        return [
            status
            for r in self._store.runs(unfinished=True)
            if not (status := self.read(r.id)).done
        ]

    def wait(
        self, *runs: str, every: float | None = None, timeout: float | None = None
    ) -> list[Status]:
        """Work until the selected runs and their requested machine shutdowns settle.

        With no runs named, work until nothing launched is left unfinished. That
        is the loop to leave running so a queue keeps moving.
        """
        pacer = Pacer(every)
        give_up = None if timeout is None else self._clock() + timedelta(seconds=timeout)
        if runs:
            existing = [self.read(run) for run in runs]
            if all(status.done for status in existing) and not self._store.finishing_sessions(runs):
                return existing
        while True:
            remaining()
            self.tick()
            self.bill()
            statuses = [self.read(run) for run in runs]
            active = statuses if runs else self._unfinished_statuses()
            unfinished = not all(status.done for status in statuses) if runs else bool(active)
            ending = self._store.finishing_sessions(runs)
            if not unfinished and not ending:
                return statuses
            if give_up is not None and self._clock() >= give_up:
                if ending:
                    raise TimeoutError(
                        "machines still finishing: " + ", ".join(s.machine for s in ending)
                    )
                raise TimeoutError("runs still running: " + ", ".join(runs))
            delay = pacer.delay(pace_state(active, [s.id for s in ending]))
            if give_up is not None:
                delay = min(delay, max(0.0, (give_up - self._clock()).total_seconds()))
            self._sleep(remaining(delay) or 0.0)

    def cancel(self, run: str) -> Status:
        record = self._store.run(run)
        if record.launch.cancel_requested_at is None:
            self._store.cancel(record, self._clock())
        return self.status(run)

    def diagnostics(
        self, *, run: str | None = None, machine: str | None = None
    ) -> tuple[Diagnostic, ...]:
        """Retained facts only: no provider, bucket, or scheduling work."""
        if (run is None) == (machine is None):
            raise LauncherError("name exactly one run or machine")
        selection = self._store.log_selection(() if run is None else (run,), machine)
        if run is not None and not selection.launches and not selection.attempts:
            self._store.run(run)
        return self._store.log_diagnostics(selection)

    def _reserving(self, selection: LogSelection, now: datetime) -> set[str]:
        return {
            launch.id for launch in selection.launches if self._store.launch_reserves(launch, now)
        }

    def _run_console(
        self, status: Status, positions: Mapping[str, int], now: datetime, *, resume_after: int
    ) -> RunConsole:
        selection = self._store.log_selection((status.run,), None)
        attempts, sessions = selection.attempts, selection.sessions
        if resume_after:
            attempts = tuple(a for a in attempts if a.number > resume_after)
            session_ids = {a.session for a in attempts}
            sessions = tuple(s for s in sessions if s.id in session_ids)
        streams = self._retained_logs(sessions, attempts)
        jobs = {s.session for s in streams if s.producer == "job" and s.received}
        ended = {
            s.session
            for s in streams
            if s.producer == "job"
            and (status.phase in {"queued", "done"} or s.attempt != status.attempt)
        }
        setup = ended - jobs
        updates: list[LogStream] = []
        for stream in streams:
            if stream.producer == "job":
                chunks = stream.chunks_since(positions.get(stream.id, 0))
            elif stream.session in setup and stream.id not in positions:
                chunks = stream.chunks
            else:
                chunks = ()
            updates.append(stream.model_copy(update={"chunks": chunks}))
        return RunConsole(
            settled=status.done
            and selection.sessions_ended
            and not self._reserving(selection, now),
            streams=tuple(updates),
        )

    def logs(
        self,
        *,
        run: str | None = None,
        machine: str | None = None,
        experiment: str | None = None,
        job: str | None = None,
        refresh: bool = False,
        timeout: float | None = None,
    ) -> LogSnapshot:
        """All stages and attempts with explicit gaps, as retained in the database.

        `refresh` first collects new evidence from machines and buckets, within
        `timeout`; without it, nothing outside the database is touched.
        """
        if timeout is not None and not refresh:
            raise ValueError("a log timeout bounds a refresh")
        filtered = experiment is not None or job is not None
        if sum((run is not None, machine is not None, filtered)) != 1:
            raise ValueError("name a run, a machine, or an experiment or job filter")
        with self._store.reading():
            observed_at = self._clock()
            records = self._store.runs(experiment=experiment, job=job) if filtered else ()
            names = (run,) if run is not None else tuple(record.id for record in records)
            selection = self._store.log_selection(names, machine)
            reserving = self._reserving(selection, observed_at)
            settled = not reserving and selection.sessions_ended
            if (
                settled
                and run is not None
                and (
                    not selection.launches
                    or any(launch.state == "admitted" for launch in selection.launches)
                )
            ):
                settled = self.read(run).done
            if settled and filtered:
                settled = all(self._read(record, observed_at).done for record in records)
        streams = (
            self._collect_logs(selection.sessions, selection.attempts, timeout)
            if refresh
            else self._retained_logs(selection.sessions, selection.attempts)
        )
        return LogSnapshot(
            settled=settled,
            observed_at=observed_at,
            launches=selection.launches,
            diagnostics=self._store.log_diagnostics(selection),
            streams=streams,
            expired_launches=frozenset(
                launch.id
                for launch in selection.launches
                if launch.pending and launch.id not in reserving
            ),
        )

    def _collect_logs(
        self, sessions: Sequence[Session], attempts: Sequence[RunAttempt], timeout: float | None
    ) -> tuple[LogStream, ...]:
        pushed = self._pushed_logs(sessions, attempts)
        with limit_time(timeout):
            return tuple(
                (
                    pushed.get(f"{session.id}/{attempt or producer}")
                    or self._unreceived(session, attempt, producer)
                )
                if session.pushed_console and producer == "job"
                else self._collect_log(session, attempt, producer)
                for session, attempt, producer in self._producers(sessions, attempts)
            )

    def _retained_logs(
        self, sessions: Sequence[Session], attempts: Sequence[RunAttempt]
    ) -> tuple[LogStream, ...]:
        producers = tuple(self._producers(sessions, attempts))
        streams = self._store.journal_logs(
            [
                f"{session.id}/{attempt or producer}"
                for session, attempt, producer in producers
                if not session.pushed_console or producer != "job"
            ]
        )
        streams.update(self._pushed_logs(sessions, attempts))
        return tuple(
            streams.get(f"{session.id}/{attempt or producer}")
            or self._unreceived(session, attempt, producer)
            for session, attempt, producer in producers
        )

    def _pushed_logs(
        self, sessions: Sequence[Session], attempts: Sequence[RunAttempt]
    ) -> dict[str, LogStream]:
        direct = {session.id for session in sessions if session.pushed_console}
        return self._store.pushed_logs(
            [attempt for attempt in attempts if attempt.session in direct]
        )

    @staticmethod
    def _producers(
        sessions: Sequence[Session], attempts: Sequence[RunAttempt]
    ) -> Iterator[tuple[Session, str | None, LogProducer]]:
        """Each started session's bootstrap and worker, then its attempts' jobs."""
        jobs: dict[str, list[str]] = {}
        for attempt in attempts:
            jobs.setdefault(attempt.session, []).append(attempt.id)
        for session in sessions:
            if session.refused_at is not None:
                continue
            if not session.pushed_console or session.provider_id != session.id:
                yield session, None, "bootstrap"
            if not session.pushed_console:
                yield session, None, "worker"
            for identity in jobs.get(session.id, []):
                yield session, identity, "job"

    @staticmethod
    def _unreceived(session: Session, attempt: str | None, producer: LogProducer) -> LogStream:
        return LogStream(
            id=f"{session.id}/{attempt or producer}",
            producer=producer,
            session=session.id,
            attempt=attempt,
            machine=session.machine,
        )

    def _collect_log(
        self, session: Session, attempt: str | None, producer: LogProducer
    ) -> LogStream:
        """Refresh one producer under the caller's deadline, preserving its cached evidence."""
        identity = f"{session.id}/{attempt or producer}"
        cached = self._store.journal_logs([identity]).get(identity)
        if cached is not None and cached.complete:
            return cached
        try:
            remaining()
            stream = self._service(session).logs(session.id, attempt, producer=producer)
            if not stream.received and cached is not None:
                stream = cached.model_copy(
                    update={"retrieval_error": "previously received object is now unavailable"}
                )
            for diagnostic in stream.diagnostics:
                self._store.retain_diagnostic(
                    diagnostic.model_copy(
                        update={
                            "session": session.id,
                            "supply": None,
                            "produced_at": diagnostic.observed_at,
                            "observed_at": self._clock(),
                        }
                    )
                )
            # Diagnostics travel with the stream, but the table owns retained
            # observations and selection. Persist them before caching final closure.
            stream = stream.model_copy(update={"machine": session.machine, "diagnostics": ()})
            self._store.retain_log(stream)
        except Exception as error:
            stream = (cached or self._unreceived(session, attempt, producer)).model_copy(
                update={"retrieval_error": explain(error)}
            )
        return stream

    def attempts(self, run: str) -> tuple[RunAttempt, ...]:
        return self._store.attempts(run=run)

    def read(self, run: str | RunRecord) -> Status:
        """A run's state from the records as they are, without looking at any pool."""
        return self._read(self._store.run(run) if isinstance(run, str) else run, self._clock())

    def _read(self, record: RunRecord, now: datetime) -> Status:
        run = record.id
        attempts = self._store.attempts(run=run)
        paid = _paid(attempts)
        last = attempts[-1] if attempts else None
        refused = last is not None and last.cause == CAPACITY_REFUSED
        session = None if last is None else self._store.session(last.session)
        rental = None if session is None else self._store.rental_for(session)
        not_acquired = session is not None and session.provider_id is None
        delivery_age: float | None = None
        if (
            last is not None
            and last.outcome is None
            and session is not None
            and session.storage is not None
        ):
            delivered = self._store.last_delivery(last.id)
            since = delivered or last.planned_at or session.planned_at
            delivery_age = max(0.0, (now - since).total_seconds())
        superseded = last is not None and last.number <= record.launch.resume_after
        spend = self._run_spend(run, paid, now)
        seen = Status(
            attempt=last.id if last is not None and not superseded else None,
            run=run,
            delivery_age_seconds=delivery_age,
            phase="queued",
            reason=None,
            outcome=None,
            cause=None,
            until=record.launch.spec.until,
            clocks={} if last is None else last.clocks,
            tally=None if last is None else last.tally,
            usd=spend.usd,
            attempts=_tries(attempts),
            machine=None
            if last is None or refused or (last.outcome is not None and not_acquired)
            else last.machine,
            hardware=None if session is None or refused else session.hardware,
            rental_ended=None
            if rental is None
            else self._store.machine(rental.machine).deleted_at is not None,
            estimated=any(self._estimated(self._store.session(a.session), now) for a in paid),
            unit=spend.unit,
            units=spend.units,
            unobserved_unit=None if rental is None else rental.unobserved_unit,
            shared=1
            if last is None or session is None
            else self._shared(last, session, rental, now),
        )
        if last is not None and session is not None and last.outcome is None:
            if session.provider_id is None:
                return seen.model_copy(update={"phase": "renting"})
            if record.launch.cancel_requested_at is not None:
                return seen.model_copy(
                    update={"phase": "stopping"}
                )  # asked to stop; not yet seen to have
            return seen.model_copy(
                update={"phase": "setting_up" if last.started_at is None else "running"}
            )
        retry = (
            last is None
            or superseded
            or (
                (last.outcome == "stopped" or last.outcome == "lost" and last.cause in RETRYABLE)
                and seen.attempts < record.launch.spec.max_attempts
            )
        )
        if last is not None and not retry and last.outcome != "stopped":
            return seen.model_copy(
                update={"phase": "done", "outcome": last.outcome, "cause": last.cause}
            )
        if record.launch.cancel_requested_at is not None:
            return seen.model_copy(update={"phase": "done", "outcome": "cancelled"})
        left = _remaining_budget(record.launch.spec, paid, seen.usd, now)
        # Under a second cannot be placed, so no retry can fit: say
        # what ended the last attempt beside why no other follows.
        if left.seconds < 1 or left.usd <= 0:
            return seen.model_copy(
                update={
                    "phase": "done",
                    "outcome": "out_of_time" if left.seconds < 1 else "over_budget",
                    "cause": None if last is None else last.cause,
                }
            )
        if last is not None and not retry:
            return seen.model_copy(update={"phase": "done", "outcome": last.outcome})
        targets = [name for name in (record.launch.pool, record.launch.rent) if name is not None]
        blocked = bool(targets) and all(
            name in self._trouble and self._trouble[name].blocked for name in targets
        )
        waits = [
            f"{name}: {wait.message}" if (wait := self._trouble.get(name)) else name
            for name in targets
        ]
        waiting = "waiting for " + "; ".join(waits)
        reason = waiting
        if last is not None and session is not None:
            if superseded:
                reason = "explicit resume"
            elif refused:
                reason = _refused(session, owned=rental is None)
            else:
                reason = f"retrying after {last.cause or last.outcome}"
            if any(name in self._trouble for name in targets):
                reason += f"; {waiting}"
        return seen.model_copy(update={"reason": reason, "blocked": blocked})

    # The loop

    def placement_waits(self) -> Mapping[str, PlacementWait]:
        """Snapshot the waits observed by the latest scheduling and offer pass."""
        return self._trouble.copy()

    def tick(self) -> None:
        """Take every step that can be taken now. Safe to call from anywhere, often.

        Every pool goes before any on-demand, so a run that may use both takes a
        free owned machine before anything is rented for it.
        """
        self._store.check_schema()
        self._trouble.clear()
        if not self._retain_clients:
            self._reached.clear()
            self._grants.clear()
        supplies: tuple[Supply, ...] = (*self._store.pools(), *self._store.ondemands())
        for supply in supplies:
            remaining()
            with self._store.lock(supply.name, self._clock) as acquired:
                if acquired:
                    try:
                        self._tick_supply(supply, self._clock())
                    except Stale:
                        self._trouble.pop(supply.name, None)
                        continue
        self._store.expire_launches(self._clock)

    def _tick_supply(self, supply: Supply, now: datetime) -> None:
        for session in self._store.unsettled_sessions(supply=supply.name):
            self._store.check_lock(supply.name)
            if session.terminate_requested_at is not None:
                try:
                    self._end_requested(session, now)
                except (Stale, OSError, EtudeError, LauncherError, StorageUnavailable) as error:
                    self._diagnose("cleanup", "termination pending", error, session=session.id)
                continue
            if (
                session.ended_at is None
                and isinstance(supply, Pool)
                and self._store.machine(session.machine).expired(now)
            ):
                # An owned machine leaves its pool at expiry. Its unfinished
                # attempts end as lost with it, and retry elsewhere.
                self._diagnose(
                    "machine expiry",
                    "owned machine expired; ending its session",
                    session=session.id,
                )
                try:
                    self._end_session(session)
                except (OSError, LauncherError, StorageUnavailable):
                    pass  # cleanup retained its error and remains unconfirmed
                continue
            if session.claimed_at is not None:
                try:
                    self._observe(session, now)
                except (Stale, OSError, EtudeError, LauncherError, StorageUnavailable) as error:
                    self._diagnose(
                        "observation",
                        "observation failed; state remains uncertain",
                        error,
                        session=session.id,
                    )
                    continue  # storage or the provider will answer on a later pass
            elif not self._kept_rental(session) and not self._store.attempts(session=session.id):
                # A plan lost its work before asking for the machine. Release the claim.
                self._store.record_refusal(session, now, None)
        self._store.check_lock(supply.name)
        self._plan(supply, now)
        for idle in self._idle_sessions(supply, now):
            if self._kept_rental(idle):
                continue
            try:
                if self._store.rental_for(idle) is None:
                    self._end_session(idle)
                else:
                    # A rented machine delivers its last files and end receipt before it
                    # is deleted: `_confirm_ends` ends it once its journal says so, or at
                    # its deadline. Recorded before it is sent: a session that may have
                    # read it might end at any moment, so it is placed no more work.
                    self._store.record_finish(idle, now)
            except (OSError, LauncherError, StorageUnavailable):
                continue  # cleanup retained its error and remains unconfirmed
        if isinstance(supply, OnDemand):
            self._confirm_ends(supply)
        attempted: set[str] = set()
        while True:
            refused = False
            for session in self._store.unsettled_sessions(supply=supply.name):
                if (
                    session.claimed_at is None
                    and session.ended_at is None
                    and session.terminate_requested_at is None
                    and session.id not in attempted
                ):
                    attempted.add(session.id)
                    try:
                        refused |= self._create(session, now)
                    except (OSError, EtudeError, LauncherError, StorageUnavailable) as error:
                        self._diagnose(
                            "machine startup", "startup pending", error, session=session.id
                        )
            if not (isinstance(supply, Pool) and refused):
                break
            self._store.check_lock(supply.name)
            self._plan(supply, now)

    def _confirm_ends(self, supply: OnDemand) -> None:
        """Settle only shutdowns already requested; never place work or decide to end a rental."""
        for session in self._store.finishing_sessions(supply=supply.name):
            if session.terminate_requested_at is not None:
                continue
            self._store.check_lock(supply.name)
            try:
                if self._service(session).finish(session.id) is not None:
                    self._end_session(session)
            except (OSError, EtudeError, LauncherError, StorageUnavailable):
                continue  # the existing cleanup path retains uncertainty for a later pass

    def _end_requested(self, session: Session, now: datetime) -> None:
        """An explicit termination retires this rental and fences its allocations."""
        rental = self._store.rental_for(session)
        assert rental is not None
        if session.ended_at is None and session.provider_id is None:
            if session.claimed_at is not None:
                provider_id = self._service(session).find(session.id)
                if provider_id is not None:
                    self._store.record_provider_id(session, provider_id)
                    self._end_session(self._store.session(session.id))
                    return
                if now < rental.deadline:
                    return  # The outstanding create may still become visible.
            for attempt in self._store.attempts(session=session.id):
                if attempt.outcome is None:
                    self._record(session, attempt, None, False, now)
            self._store.record_refusal(session, now, None)
            return
        self._end_session(session)

    def _estimated(self, session: Session, now: datetime) -> bool:
        rental = self._store.rental_for(session)
        if rental is None:
            return False
        machine = self._store.machine(rental.machine)
        return has_unbilled_time(rental, machine, now)

    def bill(self) -> None:
        """Refresh unsettled bills from a scheduling loop, at most once an hour."""
        now = self._clock()
        if self._billed_at is not None and now - self._billed_at < _BILL_INTERVAL:
            return
        self._billed_at = now
        hour = now.replace(minute=0, second=0, microsecond=0)
        for rental in self._store.rentals():
            if rental.billed_through is not None and rental.billed_through >= hour:
                continue
            machine = self._store.machine(rental.machine)
            if machine.provider_id is None or not has_unbilled_time(rental, machine, now):
                continue
            provider = machine.provider
            assert provider is not None  # a confirmed rental belongs to a provider account
            if self._quiet_until(provider) is not None:
                continue
            session = self._store.rented_session(rental.machine)
            try:
                try:
                    machines = self._service(session)
                except (LauncherError, StorageUnavailable):
                    continue  # a host can leave bills estimated without provider access
                with self._provider_poll(provider):
                    bill = machines.bill(session, now)
            except (ProviderUnavailable, StorageUnavailable):
                continue  # the next sweep can replace the estimate
            except Exception as error:
                self._diagnose("billing", "billing failed", error, session=session.id)
                continue
            if bill is not None and (
                rental.billed_through is None or bill.through > rental.billed_through
            ):
                try:
                    self._store.record_bill(session, bill.usd, bill.through)
                except Stale:
                    continue  # the session changed during the provider request

    def _quiet_until(self, provider: str) -> datetime | None:
        quiet = self._provider_quiet.get(provider)
        return quiet[0] if quiet is not None and self._clock() < quiet[0] else None

    @contextmanager
    def _provider_poll(self, provider: str) -> Iterator[None]:
        """Only a successful provider request resets the backoff shared by offers and bills."""
        try:
            yield
        except ProviderRejected as error:
            if error.status == 429 and self._quiet_until(provider) is None:
                prior = self._provider_quiet.get(provider)
                delay = _RATE_LIMIT_INITIAL if prior is None else min(2 * prior[1], _RATE_LIMIT_MAX)
                until = self._clock() + delay
                self._provider_quiet[provider] = (until, delay)
                self._diagnose(
                    "provider rate limit", f"{provider} polling paused until {until}", error
                )
            raise
        self._provider_quiet.pop(provider, None)

    def _plan(self, supply: Supply, now: datetime) -> None:
        """Fill existing sessions before taking another owned machine or rental."""
        if isinstance(supply, Pool) and supply.off:
            self._trouble[supply.name] = PlacementWait(message="pool is off", blocked=True)
            return
        waiting = []
        folders = {}
        for run in self._store.waiting(supply.name):
            status = self.read(run.id)
            if not status.done:
                waiting.append(run)
                folders[run.id] = self._folders(
                    run, self._store.holding_session(run.id) if status.attempts else None
                )

        if not waiting:
            return

        def accepted(machine: Machine, storage: str | None) -> list[RunRecord]:
            return [
                run
                for run in waiting
                if (isinstance(supply, OnDemand) or machine.accepts(run.launch.spec))
                and not _folder_wait(folders[run.id], machine.name, storage)
            ]

        def folder_wait() -> str | None:
            return next(
                (
                    reason
                    for run in waiting
                    if (reason := _folder_wait(folders[run.id], None, supply.storage))
                ),
                None,
            )

        capacity_wait: PlacementWait | None = None
        for opened in self._open_sessions(supply, now):
            if not waiting:
                break
            held = opened.session
            fit = accepted(opened.machine, held.storage)
            if not fit:
                continue
            rental = self._store.rental_for(held)
            left = (rental.deadline - now).total_seconds() if rental else math.inf
            price = Decimal(0) if rental is None else rental.usd_per_hour
            places = (
                self._places(held, rental, now, project=True)
                if rental is not None and any(r.launch.spec.max_hours is None for r in fit)
                else None
            )
            batch = funded_group(
                (WaitingRun(run=run, budget=self._remaining(run, now)) for run in fit),
                opened.capacity,
                opened.used,
                price,
                now,
                supply_name=supply.name,
                peers=places.values() if places is not None else (),
                window=left,
                full_rate_for_timed=True,
            )
            if isinstance(batch, PlacementWait):
                capacity_wait = capacity_wait or batch
                continue
            if isinstance(supply, OnDemand) and self._stage_sources is not None:
                if not self._stage_placement(supply, batch):
                    return
            placed = (
                len(places) if places is not None else len(self._store.attempts(session=held.id))
            )
            attempts = tuple(
                self._make_attempt(planned, held, position, now, added=True)
                for position, planned in enumerate(batch, start=placed)
            )
            try:
                # Reserve every place used to price the group before sending work.
                self._store.place(held, attempts)
            except Stale:
                return  # another process placed a run in this batch
            held = self._store.session(held.id)
            for planned, attempt in zip(batch, attempts, strict=True):
                self._store.check_lock(supply.name)
                waiting.remove(planned.run)
                try:
                    self._hand(held, attempt)
                except (OSError, EtudeError, LauncherError, StorageUnavailable) as error:
                    self._diagnose(
                        "work delivery",
                        "delivery pending",
                        error,
                        session=held.id,
                        attempt=attempt.id,
                    )
        if not waiting:
            self._trouble.pop(supply.name, None)
            return
        if isinstance(supply, OnDemand):
            rentable = [
                run for run in waiting if not _folder_wait(folders[run.id], None, supply.storage)
            ]
            if rentable:
                self._plan_rentals(supply, rentable, now)
                wait = self._trouble.get(supply.name)
                if (
                    capacity_wait is not None
                    and wait is not None
                    and wait.message.startswith("at its machine limit")
                ):
                    self._trouble[supply.name] = wait.model_copy(
                        update={"message": f"{wait.message}; {capacity_wait.message}"}
                    )
            elif reason := folder_wait():
                self._trouble[supply.name] = PlacementWait(message=reason)
            return
        tried: set[str] = set()
        while waiting:
            owned = self._free_owned(supply, now, excluded=tried)
            if owned is None:
                if reason := folder_wait():
                    self._trouble[supply.name] = PlacementWait(message=reason)
                elif capacity_wait is not None:
                    self._trouble[supply.name] = capacity_wait
                elif tried:
                    self._trouble[supply.name] = PlacementWait(message=_NO_CUDA)
                return
            fit = accepted(owned, owned.storage)
            if not fit:
                tried.add(owned.name)
                continue
            batch = funded_group(
                (WaitingRun(run=run, budget=self._remaining(run, now)) for run in fit),
                effective_capacity(supply.capacity, observed=owned.observed_hardware),
                UsageVector(),
                Decimal(0),
                now,
                supply_name=supply.name,
                full_rate_for_timed=True,
            )
            if isinstance(batch, PlacementWait):
                capacity_wait = batch
                tried.add(owned.name)
                continue
            session = _new_session(_id(), supply, owned, now)
            attempts = tuple(
                self._make_attempt(planned, session, position, now)
                for position, planned in enumerate(batch)
            )
            try:
                self._store.plan(session, attempts, None, None)
            except Stale:
                return  # another process planned this run
            for planned in batch:
                waiting.remove(planned.run)
        self._trouble.pop(supply.name, None)

    def _plan_rentals(self, supply: OnDemand, waiting: Sequence[RunRecord], now: datetime) -> None:
        recent = self._store.recent_refusals(supply.name, now - timedelta(minutes=15), limit=1)
        if recent and (refused := recent[0]).refused_at is not None:
            # Post-assign ceiling refusals allocate and tear down a real VM; back off longer.
            pause = (
                timedelta(minutes=15)
                if refused.refusal is not None and "exceeds ceiling" in refused.refusal
                else timedelta(seconds=60)
            )
            if now - refused.refused_at < pause:
                self._trouble[supply.name] = PlacementWait(message=_refused(refused))
                return
        offer = self._rentable(supply, background=True)
        if offer is None:
            return
        provider = self._ondemand_service(supply.name)
        candidates = {
            run.id: WaitingRun(run=run, budget=self._remaining(run, now)) for run in waiting
        }
        wave = rental_wave(
            supply,
            candidates,
            now,
            startup_reserve=supply.startup_reserve(provider.startup_seconds),
            offer=lambda additional: (
                self._rentable(supply, additional=additional, offer=offer) if additional else offer
            ),
            in_use=lambda: self._in_use(supply),
            longest=self._longest_rental(supply),
            reservation_hours=provider.safeguards.reservation_hours,
            full_rate_for_timed=True,
        )
        if wave.wait is not None:
            self._trouble[supply.name] = wave.wait
        for placement in wave.placements:
            if not self._stage_placement(supply, placement.runs):
                return
            now = self._clock()  # the rental's window starts after the upload
            self._store.check_lock(supply.name)
            # An unquoted rental takes its work through the outbox after repricing.
            added = placement.rate.usd_per_hour is None
            cap = (
                sum((candidates[p.run.id].budget.usd for p in placement.runs), Decimal(0))
                if added
                else None
            )
            assert placement.seconds is not None
            session, rented, rental = self._make_rental(
                supply,
                placement.rate,
                placement.seconds,
                now,
                kept=False,
                cap_usd=cap,
                hardware=placement.hardware,
            )
            attempts = tuple(
                self._make_attempt(planned, session, position, now, added=added)
                for position, planned in enumerate(placement.runs)
            )
            try:
                self._store.plan(session, attempts, rented, rental)
            except Stale:
                return  # another process planned this run

    def _stage_placement(self, supply: OnDemand, batch: Sequence[PlannedRun]) -> bool:
        try:
            self._stage(supply, [planned.run for planned in batch])
        except (OSError, EtudeError, LauncherError, StorageUnavailable) as error:
            self._diagnose(
                "source upload", f"{supply.name}: upload pending", error, supply=supply.name
            )
            self._trouble[supply.name] = PlacementWait(message="source upload failed")
            return False
        return True

    def _free_owned(
        self,
        pool: Pool,
        now: datetime,
        *,
        excluded: set[str] | None = None,
        allow_refused: bool = False,
    ) -> Machine | None:
        """A machine of the pool with no session or unfinished run, not expired or recently refused.

        With `allow_refused=True` (explicit `launch`/`quote`), prefers unrefused
        machines and falls back to a recently refused one instead of pausing it.
        Its cost is already committed, so it never limits placement.
        """
        busy = {session.machine for session in self._store.unsettled_sessions(supply=pool.name)}
        busy |= excluded or set()
        refused: dict[str, Session] = {}
        for session in self._store.recent_refusals(pool.name, now - timedelta(seconds=60)):
            refused.setdefault(session.machine, session)
        blocked: Session | None = None
        fallback: Machine | None = None
        for machine in self._store.machines(pool.name):
            if (
                machine.name in busy
                or machine.off
                or not machine.online
                or machine.expired(now)
                or self._store.machine_busy(machine.name)
            ):
                continue
            if machine.name in refused:
                candidate = refused[machine.name]
                if blocked is None or (candidate.refused_at or now) > (blocked.refused_at or now):
                    blocked = candidate
                if fallback is None:
                    fallback = machine
                continue
            self._trouble.pop(pool.name, None)
            return machine
        if allow_refused and fallback is not None:
            self._trouble.pop(pool.name, None)
            return fallback
        self._trouble[pool.name] = PlacementWait(
            message=_refused(blocked, owned=True) if blocked is not None else "no free machine"
        )
        return None

    def refresh_offers(
        self,
        due: Callable[[datetime], Sequence[OnDemand]],
        retain: Callable[[OnDemand, Offer, datetime], bool],
    ) -> None:
        """Retain a provider observation for callers that can only read the database."""
        for ondemand in due(self._clock() - _OFFER_TTL):
            self._refresh_offer(ondemand, retain)

    def _refresh_offer(
        self, ondemand: OnDemand, retain: Callable[[OnDemand, Offer, datetime], bool]
    ) -> None:
        with self._store.lock(ondemand.name, self._clock) as acquired:
            if not acquired:
                return
            # Check again after taking placement authority. An edit could have
            # changed the template while the due offers were being read.
            if ondemand != self._store.ondemand(ondemand.name):
                return
            try:
                at, offer = self._observed_offer(ondemand)
            except (OSError, EtudeError, LauncherError, StorageUnavailable, ValueError) as error:
                self._trouble.setdefault(ondemand.name, self._offer_wait(error))
                self._diagnose(
                    "offer", f"{ondemand.name}: offer pending", error, supply=ondemand.name
                )
                return
            retain(ondemand, offer, at)

    @staticmethod
    def _offer_wait(error: Exception) -> PlacementWait:
        name = type(error).__name__
        detail = explain(error).partition("\n")[0].removeprefix(f"{name}: ")
        return PlacementWait(message=detail or name)

    def _observed_offer(self, ondemand: OnDemand) -> tuple[datetime, Offer]:
        provider = ondemand.template.provider
        until = self._quiet_until(provider)
        if until is not None:
            raise ProviderUnavailable(f"{provider} polling paused until {until}")
        template = ondemand.template.model_copy(update={"image": None})
        cached = self._offers.get(template)
        if cached is not None and self._clock() - cached[0] < _OFFER_TTL:
            return cached
        with self._provider_poll(provider):
            offer = self._reach(ondemand).offer()
        observed = self._clock(), offer
        self._offers[template] = observed
        return observed

    def _offer(self, ondemand: OnDemand, *, background: bool = False) -> Offer:
        """Value even a cached provider offer at the account's current conversion."""
        if background:
            _, offer = self._observed_offer(ondemand)
        else:
            offer = self._reach(ondemand).offer()
        return offer.priced(
            self._store.find_provider(ondemand.template.provider) if offer.unit != "usd" else None
        )

    def _rentable(
        self,
        ondemand: OnDemand,
        *,
        manual: bool = False,
        additional: int = 0,
        offer: Offer | None = None,
        background: bool = False,
    ) -> Offer | None:
        """What the on-demand would rent now, if `refusal` allows one more machine.

        None when it may not; the reason is kept for status. Its own limits are
        checked before its provider is asked.
        """
        in_use = self._in_use(ondemand) + additional
        problem = refusal(ondemand, in_use, None, manual=manual)
        if problem is None:
            try:
                if offer is None:
                    offer = self._offer(ondemand, background=background)
            except Exception as trouble:  # noqa: BLE001
                # No price, no rental: the runs stay queued, and status says why.
                self._trouble[ondemand.name] = self._offer_wait(trouble)
                if background:
                    self._diagnose(
                        "offer", f"{ondemand.name}: offer pending", trouble, supply=ondemand.name
                    )
                return None
            problem = refusal(ondemand, in_use, offer, manual=manual)
        if problem is not None and problem.message == "at its machine limit":
            ending = [s.machine for s in self._store.finishing_sessions(supply=ondemand.name)]
            if ending:
                problem = problem.model_copy(
                    update={"message": f"{problem.message} (finishing: {', '.join(ending)})"}
                )
        if problem is not None:
            self._trouble[ondemand.name] = problem
            return None
        self._trouble.pop(ondemand.name, None)
        return offer

    def _in_use(self, ondemand: OnDemand) -> int:
        """The on-demand's machines renting or rented now."""
        return len(self._store.unsettled_sessions(supply=ondemand.name))

    def _make_rental(
        self,
        ondemand: OnDemand,
        rate: HourlyRate,
        life: float,
        now: datetime,
        *,
        kept: bool,
        cap_usd: Decimal | None = None,
        hardware: Hardware | None,
    ) -> tuple[Session, Machine, Rental]:
        """A new rented machine's one session, the machine and its paid window of `life` seconds."""
        id = _id()
        template = ondemand.template
        life = min(life, self._longest_rental(ondemand))
        provider = self._ondemand_service(ondemand.name)
        image = template.image
        if image is None and provider.stock_image:
            image = STOCK_IMAGE
        machine = Machine(
            name=f"{ondemand.name}-{id}",
            ondemand=ondemand.name,
            kind="rented",
            provider=template.provider,
            storage=ondemand.storage,
            image=image,
        )
        stored_price = rate.usd_per_hour or Decimal(0)
        stored_cap = (
            cap_usd
            if rate.usd_per_hour is None and cap_usd is not None and cap_usd.is_finite()
            else rental_cost(stored_price, life, provider.safeguards.reservation_hours)
        )
        rental = Rental(
            machine=machine.name,
            usd_per_hour=stored_price,
            cap_usd=stored_cap,
            deadline=now + timedelta(seconds=life),
            kept=kept,
            unit=rate.unit,
            units_per_hour=rate.units_per_hour,
            usd_per_unit=Decimal(0) if rate.usd_per_unit is None else rate.usd_per_unit,
        )
        session = _new_session(id, ondemand, machine, now).model_copy(update={"hardware": hardware})
        return session, machine, rental

    def _make_attempt(
        self,
        planned: PlannedRun,
        session: Session,
        position: int,
        now: datetime,
        *,
        added: bool = False,
    ) -> RunAttempt:
        return RunAttempt(
            id=_id(),
            run=planned.run.id,
            session=session.id,
            machine=session.machine,
            number=len(self._store.attempts(run=planned.run.id)) + 1,
            position=position,
            limit_seconds=planned.seconds,
            limit_kind=planned.limit,
            started_at=None,
            finished_at=None,
            outcome=None,
            cause=None,
            clocks={},
            outputs=(),
            exit_code=None,
            version=1,
            planned_at=now,
            added=added,
            resources=planned.resources,
            cost_weight=planned.cost_weight,
        )

    def _idle_sessions(self, supply: Supply, now: datetime) -> list[Session]:
        return [
            session
            for session in self._live_sessions(supply, now)
            if not self._store.machine_busy(session.machine)
        ]

    def _live_sessions(self, supply: Supply, now: datetime) -> Iterator[Session]:
        for session in self._store.unsettled_sessions(supply=supply.name):
            if (
                session.provider_id is not None
                and session.finish_requested_at is None
                and session.terminate_requested_at is None
                and self._live(session, now)
            ):
                yield session

    def _open_sessions(self, supply: Supply, now: datetime) -> list[_OpenSession]:
        """Pack the fullest existing sessions first so emptier sessions can drain."""
        opened = []
        for session in self._live_sessions(supply, now):
            machine = self._store.machine(session.machine)
            if machine.off or not machine.online:
                continue
            capacity = effective_capacity(
                supply.capacity, observed=machine.observed_hardware, offer=session.hardware
            )
            used = self._store.machine_usage(session.machine)
            if (
                isinstance(supply, Pool)
                and not used.open_count
                and not any(
                    a.resources is not None and not a.resources.exclusive and not a.added
                    for a in self._store.attempts(session=session.id)
                )
            ):
                continue  # the exclusive owned packet exits on its own
            opened.append(_OpenSession(session, machine, capacity, used))
        return sorted(
            opened,
            key=lambda item: (
                -item.used.dominant_utilization(item.capacity),
                item.session.planned_at,
            ),
        )

    def _price_attempt(
        self, attempt: RunAttempt, cap: Decimal, price: Decimal, now: datetime
    ) -> RunAttempt:
        """Apply an initially unquoted price before handing work to the worker."""
        limit = Budget(seconds=attempt.limit_seconds, usd=cap).timed_limit(price)
        if limit is None:
            return attempt.model_copy(update={"finished_at": now, "outcome": "over_budget"})
        return attempt.model_copy(update={"limit_seconds": limit[0], "limit_kind": limit[1]})

    def _create(
        self,
        session: Session,
        now: datetime,
    ) -> bool:
        """Create a planned session; return whether the host or provider refused it."""
        self._store.check_lock(session.supply)
        packet, grants = self._packet(session)
        if not packet.work and not packet.kept:
            self._store.confirm_ended(session, now)  # every attempt ended undelivered
            return False
        self._stage_owned(
            session, [a.run for a in self._store.attempts(session=session.id) if a.outcome is None]
        )
        service = self._service(session)
        try:
            self._store.claim(session, self._clock())
        except Stale:
            return False  # someone else holds the right to create it
        session = self._store.session(session.id)
        packet = packet.model_copy(update={"startup_deadline": session.startup_deadline})

        def check() -> None:
            self._store.check_lock(session.supply)
            if self._store.session(session.id).terminate_requested_at is not None:
                raise Refused("termination requested during preparation; no machine created")
            if any(
                self._store.run(a.run).launch.cancel_requested_at is not None
                for a in self._store.attempts(session=session.id)
                if a.outcome is None
            ):
                raise Refused("startup cancelled during preparation; no machine created")

        try:
            limits = [d for d in (packet.startup_deadline, packet.deadline) if d is not None]
            seconds = (min(limits) - self._clock()).total_seconds() if limits else None
            if seconds is not None and seconds <= 0:
                raise Refused("startup or rental deadline reached before creation")
            with creation_guard(check), limit_time(seconds):
                provider_id = service.create(packet, grants)
        except Refused as error:
            owned = self._store.rental_for(session) is None
            self._diagnose(
                "machine create",
                "machine refused; no session started"
                if owned
                else "provider refused; no machine acquired",
                error,
                session=session.id,
            )
            self._store.record_refusal(session, now, sanitize(str(error)) or "no reason given")
            for attempt in self._store.attempts(session=session.id):
                if attempt.outcome is None:
                    self._fail_before_start(attempt, CAPACITY_REFUSED, now)
            return True
        except Exception as error:  # noqa: BLE001
            self._diagnose(
                "machine create",
                "create reply unknown; reconciling existing request",
                error,
                session=session.id,
            )
            # No answer is not a refusal: a rental may exist. It is looked up by its
            # identity on later ticks and is never asked for a second time.
            return False
        try:
            self._store.record_provider_id(session, provider_id)
            rental = self._store.rental_for(session)
            said = "machine confirmed" if rental is not None else "session started"
            self._diagnose("machine create", said, session=session.id)
            self._creation_facts(self._store.session(session.id), now, rental)
        except Stale:
            pass  # another process already found the rental by its identity
        return False

    def _record_price(
        self,
        session: Session,
        rental: Rental,
        allocation: Allocation,
        now: datetime,
    ) -> tuple[Session, Rental]:
        """Commit an observed rental window and its pending attempts' limits together."""
        units = (
            allocation.units_per_hour
            if allocation.units_per_hour is not None
            else rental.units_per_hour
        )
        price = allocation.usd_per_hour
        if allocation.unit != "usd" and units is not None:
            price = units * rental.usd_per_unit
        if price is None:
            price = rental.usd_per_hour
        deadline = min(rental.deadline, allocation.deadline or rental.deadline)
        cap = rental.cap_usd
        revised = []
        if rental.usd_per_hour == 0 and price > 0:
            # An unquoted rental first acquires a priced window at assignment.
            origin = session.claimed_at or now
            window = max(0.0, (deadline - origin).total_seconds())
            reservation = self._ondemand_service(session.supply).safeguards.reservation_hours
            budget_cap = rental.cap_usd or None
            placed = self._store.attempts(session=session.id)
            if budget_cap is None and placed:
                budget_cap = sum(
                    (Budget.from_job(self._store.run(a.run).launch.spec).usd for a in placed),
                    Decimal(0),
                )
            cap = rental_cost(price, window, reservation)
            if budget_cap is not None and budget_cap < cap:
                cap = budget_cap
                funded = max(1.0, affordable_seconds(price, cap, reservation))
                deadline = min(deadline, origin + timedelta(seconds=funded))
            # Queue has already reserved these places. Launch applies the same
            # shared rate in _make_attempt before committing its first wave.
            pending = [a for a in placed if a.started_at is None and a.outcome is None]
            total_weight = sum((a.cost_weight for a in pending), Decimal(0))
            for attempt in pending:
                run = self._store.run(attempt.run)
                remaining_usd = self._remaining(run, now).usd
                revised.append(
                    self._price_attempt(
                        attempt, remaining_usd, price * attempt.cost_weight / total_weight, now
                    )
                )
        priced = rental.model_copy(
            update={
                "usd_per_hour": price,
                "units_per_hour": units,
                "cap_usd": cap,
                "deadline": deadline,
            }
        )
        if priced != rental:
            self._store.record_price(session, priced, revised)
            session = self._store.session(session.id)
        return session, priced

    def _creation_facts(
        self,
        session: Session,
        now: datetime,
        rental: Rental | None,
    ) -> tuple[Session, Rental | None]:
        service = self._service(session)
        try:
            allocation = service.allocation(session.id)
        except ProviderUnavailable as error:
            self._diagnose(
                "machine readiness", "machine is not ready yet", error, session=session.id
            )
            allocation = None
        if allocation is not None and rental is not None:
            session, rental = self._record_price(session, rental, allocation, now)
        hardware = None if allocation is None else allocation.hardware
        if hardware is not None and hardware != session.hardware:
            self._store.record_hardware(session, hardware)
            session = self._store.session(session.id)
        if session.started_at is None and service.started(session.id):
            self._store.record_started(session, now)
            session = self._store.session(session.id)
        if session.started_at is None and allocation is not None and allocation.readiness:
            self._diagnose("machine readiness", allocation.readiness, session=session.id)
        return session, rental

    def _folders(self, run: RunRecord, holder: Session | None) -> dict[str, Session]:
        """Where a retry or its inputs can find the tracked files they need."""
        folders = {run.id: holder} if holder is not None else {}
        producers = dict.fromkeys(
            given.run
            for given in run.launch.spec.inputs
            if given.run is not None and (holder is None or given.out is None)
        )
        for producer in producers:
            if (
                producer not in folders
                and (source := self._store.holding_session(producer)) is not None
            ):
                folders[producer] = source
        return folders

    def _work(
        self, run: RunRecord, attempt: RunAttempt, session: Session
    ) -> tuple[Work, ServerGrantTarget | None]:
        """The work and scoped evidence grant sent to the attempt's machine."""
        if self._sign_run is None:
            try:
                signer = ServerSigner.configured()
            except LauncherError as error:
                self._diagnose(
                    "Etude Server",
                    "attempt will run without publication",
                    error,
                    attempt=attempt.id,
                )
                signer = None
        else:
            signer = self._sign_run(run)
        uid = run.uid
        if signer is not None and uid is None:
            uid = self._store.identify_run(run.id)
        spec = run.launch.spec
        holder = (
            self._store.holding_session(run.id, before=attempt.number)
            if attempt.number > 1
            else None
        )
        folders = self._folders(run, holder)
        storage = session.storage
        if wait := _folder_wait(folders, session.machine, storage):
            raise LauncherError(wait)
        # Placement and delivery use the same selection: a claimed child resumes
        # its own state; an unclaimed child still needs the parent's initial out.
        work = Work(
            attempt=attempt.id,
            command=spec.command,
            runtime=spec.runtime,
            prepare=spec.prepare,
            setup=spec.setup,
            cleanup=spec.cleanup,
            cleanup_seconds=spec.cleanup_seconds,
            stop_seconds=spec.stop_seconds,
            limit_seconds=attempt.limit_seconds,
            limit_kind=attempt.limit_kind,
            seed=run.seed,
            until=spec.until,
            config=spec.config,
            repo=spec.repo,
            commit=None if spec.repo is None else spec.revision,
            archive=run.launch.archive,
            run=run.id,
            run_uid=uid,
            resumes=holder is not None,
            here=holder is not None
            and holder.machine == attempt.machine
            and (holder.storage is None or holder.storage == storage),
            read_from={
                producer: source.storage
                for producer, source in folders.items()
                if storage is not None and source.storage is not None and source.storage != storage
            },
            job=run.job,
            job_name=spec.name or None,
            experiment=spec.experiment,
            inputs=tuple(i for i in spec.inputs if holder is None or i.out is None),
            environment=spec.environment,
            resources=attempt.resources,
        )
        if signer is None:
            return work, None
        assert uid is not None
        return work, self._server_grant(signer, attempt, session, run, uid)

    def _server_grant(
        self, signer: ServerSigner, attempt: RunAttempt, session: Session, run: RunRecord, uid: str
    ) -> ServerGrantTarget:
        delivery = self._store.supply(session.supply).delivery_seconds
        rental = self._store.rental_for(session)
        expires = (
            rental.deadline + timedelta(seconds=delivery or 0)
            if rental
            else self._clock()
            + timedelta(seconds=max(13 * 3600, attempt.limit_seconds + (delivery or 3600)))
        )
        return signer.issue(
            run=attempt.run,
            run_uid=uid,
            attempt=attempt.id,
            attempt_number=attempt.number,
            expires=int(expires.timestamp()),
            context=describe_attempt(session, run.launch.spec),
        )

    def _hand(self, session: Session, attempt: RunAttempt) -> bool:
        """Add placed work to a kept session until its journal acknowledges it."""
        execution = self._service(session)
        try:
            work, grant = self._work(self._store.run(attempt.run), attempt, session)
            self._stage_owned(session, [attempt.run])
            execution.add(session.id, work, grant)
        except DispatchRefused as error:
            # An earlier dispatch may have reached the worker.
            execution.stop(session.id, attempt.id)
            self._reject_dispatch(session, attempt, error)
            return False
        return True

    def _stage_owned(self, session: Session, runs: Sequence[str]) -> None:
        """Put source where an owned machine with storage fetches it, as a rental's is put."""
        if self._stage_sources is None or self._store.rental_for(session) is not None:
            return  # a rental's source was staged before it was rented
        if session.storage is not None:
            self._stage_sources(session.storage, [self._store.run(run) for run in runs])

    def _packet(self, session: Session) -> tuple[Packet, dict[str, ServerGrantTarget]]:
        """What one session is sent: its deadline, its work and where its records go."""
        rental = self._store.rental_for(session)
        attempts = self._store.attempts(session=session.id)
        pending = False
        handoffs = []
        for attempt in attempts:
            if attempt.outcome is not None:
                continue
            run = self._store.run(attempt.run)
            if run.launch.cancel_requested_at is not None:
                self._store.finish(
                    attempt,
                    Finished(
                        finished_at=self._clock(),
                        outcome="cancelled",
                        cause=None,
                        clocks={},
                        outputs=(),
                        exit_code=None,
                    ),
                )
                continue  # Nothing can have been delivered before this session is claimed.
            try:
                if not attempt.added:
                    handoffs.append(self._work(run, attempt, session))
                elif self._sign_run is not None:
                    # An unquoted rental receives work after pricing, but must
                    # confirm the owner can sign before acquiring the machine.
                    self._sign_run(run)
            except DispatchRefused as error:
                self._reject_dispatch(session, attempt, error)
                continue
            pending = True
        supply = self._store.supply(session.supply)
        cap_units: Decimal | None = None
        max_units_per_hour: Decimal | None = None
        if rental is not None and rental.unit != "usd" and rental.usd_per_unit > 0:
            if rental.cap_usd > 0:
                cap_units = rental.cap_usd / rental.usd_per_unit
            if isinstance(supply, OnDemand) and supply.max_usd_per_hour is not None:
                max_units_per_hour = supply.max_usd_per_hour / rental.usd_per_unit
        packet = Packet(
            delivery_seconds=supply.delivery_seconds,
            log_seconds=supply.log_seconds,
            session=session.id,
            deadline=None if rental is None else rental.deadline,
            work=tuple(work for work, _ in handoffs),
            kept=(rental is not None and (rental.kept or pending))
            or any(
                work.resources is not None and not work.resources.exclusive for work, _ in handoffs
            ),
            cap_usd=Decimal(0) if rental is None else rental.cap_usd,
            cap_units=cap_units,
            max_units_per_hour=max_units_per_hour,
            autorun=session.autorun,
        )

        return packet, {work.attempt: grant for work, grant in handoffs if grant is not None}

    def _reject_dispatch(
        self, session: Session, attempt: RunAttempt, error: DispatchRefused
    ) -> None:
        self._diagnose(
            "dispatch", "attempt dispatch refused", error, session=session.id, attempt=attempt.id
        )
        self._store.finish(
            attempt,
            Finished(
                finished_at=self._clock(),
                outcome="failed",
                cause=None,
                clocks={},
                outputs=(),
                exit_code=None,
            ),
        )

    def _read_journal(self, session: Session, service: Execution) -> Observation:
        """Retain both collection traffic and worker events, including final collection."""
        with (
            observe(self._store.retain_transfer_json),
            attribute(session=session.id, machine=session.machine, purpose="control"),
        ):
            seen = service.observe(session.id)
        for event in seen.transfers:
            self._store.retain_transfer(event.model_copy(update={"machine": session.machine}))
        return seen

    def _all_cancelled(self, attempts: Sequence[RunAttempt]) -> bool:
        open_attempts = [a for a in attempts if a.outcome is None]
        return bool(open_attempts) and all(
            self._store.run(a.run).launch.cancel_requested_at is not None for a in open_attempts
        )

    def _observe(self, session: Session, now: datetime) -> None:
        if session.ended_at is not None:
            self._end_session(session)  # ended, but its attempts were never settled
            return
        service = self._service(session)
        attempts = self._store.attempts(session=session.id)
        rental = self._store.rental_for(session)
        if rental is None and session.finish_requested_at is not None:
            self._end_session(session)
            return
        if session.provider_id is None:
            provider_id = service.find(session.id)
            if provider_id is None:
                if rental is None:
                    # Ending fences any start still in flight on the owned host.
                    self._end_session(session)
                elif now >= rental.deadline:
                    # No machine appeared during the paid window. Release the claim.
                    for attempt in attempts:
                        if attempt.outcome is None:
                            self._fail_before_start(attempt, "create_unconfirmed", now)
                    self._store.record_refusal(session, now, None)
                return
            self._store.record_provider_id(session, provider_id)
            self._diagnose(
                "reconciliation",
                "existing machine confirmed; no duplicate create",
                session=session.id,
            )
            if rental is None or rental.unobserved_unit is None:
                return
            # Read the recovered price before this tick can fill any free capacity.
            session = self._store.session(session.id)
        if not attempts and (rental is None or not rental.kept):
            self._end_session(session)
            return
        session, priced = self._creation_facts(session, now, rental)
        if priced != rental:
            # A recovered assignment may have repriced pending attempts in the same transaction.
            attempts = self._store.attempts(session=session.id)
        deadline = None if priced is None else priced.deadline
        if session.started_at is None:
            if rental is None and all(
                self._store.run(a.run).launch.cancel_requested_at is not None
                for a in attempts
                if a.outcome is None
            ):
                # Nothing on an owned host still wants this start: abort its install.
                self._end_session(session)
                return
            limits = [d for d in (deadline, session.startup_deadline) if d is not None]
            if limits and now >= min(limits):
                self._diagnose(
                    "worker startup",
                    f"{'startup_seconds' if min(limits) == session.startup_deadline else 'rental'} "
                    f"deadline {min(limits).isoformat()} reached before first receipt; "
                    "cleanup requested",
                    session=session.id,
                )
                self._end_session(session)
                return
        if rental is not None and session.pushed_console:
            self._retain_bootstrap_log(session, now)
        seen = self._read_journal(session, service)
        if not seen.alive:
            # Progress and machine state are separate reads. Completion may land
            # between them; settle only from the final journal after shutdown.
            self._end_session(session)
            return
        progress = {entry.attempt: entry for entry in seen.progress}
        for attempt in attempts:
            if attempt.outcome is None:
                if attempt.added and attempt.id not in progress:
                    self._store.check_lock(session.supply)
                    try:
                        if not self._hand(session, attempt):
                            continue
                    except Refused as error:
                        if rental is None and not any(
                            a.outcome is None and (a.started_at is not None or a.id in progress)
                            for a in attempts
                        ):
                            self._diagnose(
                                "work delivery",
                                "host refused work delivery; ending session",
                                error,
                                session=session.id,
                                attempt=attempt.id,
                            )
                            self._end_session(
                                session,
                                refused=sanitize(str(error)) or "no reason given",
                            )
                            return
                        self._diagnose(
                            "work delivery",
                            "host refused work delivery; leaving started attempts running"
                            if rental is None
                            else "host refused work delivery",
                            error,
                            session=session.id,
                            attempt=attempt.id,
                        )
                try:
                    self._record(
                        session,
                        attempt,
                        progress.get(attempt.id),
                        seen.alive,
                        now,
                        unknown_start=seen.start_unknown,
                    )
                except Refused as error:
                    if rental is None and self._all_cancelled(attempts):
                        self._diagnose(
                            "cancellation",
                            "host refused stop request; ending session",
                            error,
                            session=session.id,
                            attempt=attempt.id,
                        )
                        self._end_session(session)
                        return
                    self._diagnose(
                        "cancellation",
                        "host refused stop request; leaving other attempts running",
                        error,
                        session=session.id,
                        attempt=attempt.id,
                    )
        for entry in seen.progress:
            self._retain_job_log(session, entry, now)
        open_attempts = any(a.outcome is None for a in self._store.attempts(session=session.id))
        finished = not open_attempts and rental is None
        if finished or (deadline is not None and now >= deadline):
            self._end_session(session)

    def _retain_job_log(self, session: Session, seen: Progress, now: datetime) -> None:
        """Keep what a running job has printed, so `etude logs`, a read, can show it.

        Fetches only when more of the log is stored, at most every
        `_JOB_LOG_SECONDS`. Each stored piece is read once per server.
        """
        if session.pushed_console:
            return  # The worker publishes directly; never collect or retain a second copy.
        size, at = self._job_logs.get(seen.attempt, (0, None))
        if seen.log_bytes == size:
            return
        if at is not None and (now - at).total_seconds() < _JOB_LOG_SECONDS:
            return
        self._job_logs[seen.attempt] = (seen.log_bytes, now)
        with limit_time(self._log_seconds(session)):
            self._collect_log(session, seen.attempt, "job")

    def _retain_bootstrap_log(self, session: Session, now: datetime) -> None:
        _, at = self._job_logs.get(session.id, (0, None))
        if at is None or (now - at).total_seconds() >= _JOB_LOG_SECONDS:
            self._job_logs[session.id] = (0, now)
            with limit_time(self._log_seconds(session)):
                self._collect_log(session, None, "bootstrap")

    def _final_logs(self, session: Session) -> None:
        """Retain each producer's last output, within the supply's `log_seconds`."""
        if session.pushed_console:
            if self._store.rental_for(session) is not None:
                with limit_time(self._log_seconds(session)):
                    self._collect_log(session, None, "bootstrap")
            return
        attempts = self._store.attempts(session=session.id)
        self._collect_logs((session,), attempts, self._log_seconds(session))

    def _log_seconds(self, session: Session) -> float:
        return self._store.supply(session.supply).log_seconds or _LOG_SECONDS

    def _end_session(self, session: Session, *, refused: str | None = None) -> None:
        """Confirm shutdown, retain final evidence, then settle any unfinished attempts."""
        self._store.check_lock(session.supply)
        service = self._service(session)
        gone = session.ended_at
        if gone is None:
            if session.finish_requested_at is None and (
                session.started_at is not None or self._store.rental_for(session) is None
            ):
                # An end can take another tick. Never place work on a retiring session.
                self._store.record_finish(session, self._clock())
                session = self._store.session(session.id)
            # An owned machine stays; only its session ends. Its provider id is the session's.
            what = "session end" if session.provider_id == session.id else "machine deletion"
            try:
                gone = service.end(session.id)
            except Exception as error:
                self._diagnose("cleanup", f"{what} unconfirmed", error, session=session.id)
                self._final_logs(session)
                raise
            if gone is None:
                self._diagnose("cleanup", f"{what} unconfirmed", session=session.id)
                return
            self._store.confirm_ended(session, gone)
            self._diagnose("cleanup", f"{what} confirmed", session=session.id)
        # Nothing more will be written. Take what the journal holds now and
        # settle any attempt still open.
        self._final_logs(session)
        final = self._read_journal(session, service)
        progress = {entry.attempt: entry for entry in final.progress}
        for attempt in self._store.attempts(session=session.id):
            if attempt.outcome is None:
                self._record(
                    session,
                    attempt,
                    progress.get(attempt.id),
                    False,
                    gone,
                    unknown_start=final.start_unknown,
                    refused=refused is not None,
                )
        if refused is not None:
            self._store.record_refusal(self._store.session(session.id), self._clock(), refused)

    def _rental_limit(
        self, run: RunRecord, session: Session, rental: Rental, at: datetime
    ) -> tuple[Outcome, Cause | None]:
        """A dollar-only attempt can retry if its share leaves another funded window."""
        supply = self._store.rental_supply(session.supply)
        # Work can stop before the paid deadline to leave time for delivery.
        # That allowance is part of the same window and shares its bill.
        delivery = timedelta(seconds=supply.ondemand.delivery_seconds or 0)
        if at + delivery >= rental.deadline:
            at = rental.deadline
        dollars = self._remaining(run, at).usd
        reservation = self._rental_service(supply).safeguards.reservation_hours
        if dollars <= 0 or affordable_seconds(rental.usd_per_hour, dollars, reservation) < 1:
            return "over_budget", None
        return "lost", "machine_lost"

    def _record(
        self,
        session: Session,
        attempt: RunAttempt,
        seen: Progress | None,
        alive: bool,
        now: datetime,
        *,
        unknown_start: bool = False,
        refused: bool = False,
    ) -> None:
        started = None if seen is None else seen.started_at
        if started is not None and attempt.started_at is None:
            self._store.start(attempt, started)
            attempt = attempt.model_copy(
                update={"started_at": started, "version": attempt.version + 1}
            )
        run = self._store.run(attempt.run)
        if (
            seen is not None
            and seen.finished_at is not None
            and seen.outcome is not None
            and (seen.delivered or not alive)
        ):
            outcome, cause = seen.outcome, seen.cause
            stop_detail = ""
            if (
                outcome not in ("succeeded", "failed")
                and session.terminate_requested_at is not None
                and run.launch.cancel_requested_at is not None
            ):
                # A worker stopped by termination can report a loss or limit.
                outcome, cause = "cancelled", None
            elif outcome == "cancelled" and run.launch.cancel_requested_at is None:
                outcome = "over_budget"
            elif outcome in ("out_of_time", "over_budget") or (
                outcome == "lost" and cause == "machine_lost"
            ):
                # Older workers also used "machine_lost" for a received deadline stop.
                # An actual machine loss has no finished record.
                rental = (
                    self._store.rental_for(session) if run.launch.spec.max_hours is None else None
                )
                if rental is None:
                    outcome, cause = attempt.limit_kind, None
                else:
                    outcome, cause = self._rental_limit(run, session, rental, seen.finished_at)
                    if outcome == "lost":
                        stop_detail = (
                            "; rental deadline reached"
                            if seen.finished_at >= rental.deadline
                            else "; attempt reached its limit with dollars left to continue"
                        )
            self._store.finish(
                attempt,
                Finished(
                    finished_at=seen.finished_at,
                    outcome=outcome,
                    cause=cause,
                    clocks=seen.clocks,
                    outputs=seen.outputs,
                    exit_code=seen.exit_code,
                    prepared=seen.prepared,
                    tally=seen.tally,
                    writers=seen.writers,
                ),
            )
            self._diagnose(
                "execution",
                f"attempt finished: {outcome}; exit status {seen.exit_code if seen.exit_code is not None else 'not received'}"
                + stop_detail
                + ("" if seen.delivered else "; its files were not confirmed stored"),
                session=session.id,
                attempt=attempt.id,
                exit_code=seen.exit_code,
            )
        elif not alive:
            # Confirmed shutdown fences the old attempt before a replacement is allowed.
            if run.launch.cancel_requested_at is not None:
                outcome, cause = "cancelled", None
                message = "attempt cancelled; session ended without final receipt"
            elif refused and attempt.started_at is None:
                outcome, cause = "lost", CAPACITY_REFUSED
                message = "attempt lost (capacity_refused); host refused work delivery"
            elif (
                run.launch.spec.max_hours is None
                and (rental := self._store.rental_for(session)) is not None
                and now >= rental.deadline
            ):
                outcome, cause = self._rental_limit(run, session, rental, rental.deadline)
                ending = f"{outcome} ({cause})" if cause else outcome
                message = f"attempt ended: {ending}; final exit status not received"
                if outcome == "lost":
                    message += "; rental deadline reached"
            else:
                outcome = "lost"
                cause = (
                    "machine_lost_before_start"
                    if attempt.started_at is None and not unknown_start
                    else "create_unconfirmed"
                    if attempt.started_at is None
                    else "machine_lost"
                )
                if cause == "machine_lost":
                    supply = self._store.supply(session.supply)
                    if isinstance(supply, OnDemand) and supply.template.spot:
                        cause = "spot_machine_lost"
                message = f"attempt lost ({cause}); final exit status not received"
            self._store.finish(
                attempt,
                Finished(
                    finished_at=now,
                    outcome=outcome,
                    cause=cause,
                    clocks=seen.clocks if seen else attempt.clocks,
                    outputs=seen.outputs if seen else attempt.outputs,
                    exit_code=None,
                    prepared=seen.prepared if seen else None,
                    tally=seen.tally if seen else attempt.tally,
                    writers=seen.writers if seen else attempt.writers,
                ),
            )
            self._diagnose("execution", message, session=session.id, attempt=attempt.id)
        else:
            if seen is not None:
                self._store.record_progress(attempt, seen.clocks, seen.tally, seen.writers)
            if run.launch.cancel_requested_at is not None or self._remaining(run, now).usd <= 0:
                self._service(session).stop(session.id, attempt.id)

    def _fail_before_start(self, attempt: RunAttempt, cause: Cause, at: datetime) -> None:
        if attempt.started_at is not None:
            raise LauncherError(f"attempt {attempt.id} already started")
        self._store.finish(
            attempt,
            Finished(
                finished_at=at, outcome="lost", cause=cause, clocks={}, outputs=(), exit_code=None
            ),
        )

    # Reading the records

    def _service(self, session: Session) -> Execution:
        """Reach this session through its owned machine or its on-demand's provider."""
        machine = self._store.machine(session.machine)
        if machine.kind != "rented":
            return self._reach(machine.model_copy(update={"storage": session.storage}))
        ondemand = self._store.ondemand(session.supply)
        template = ondemand.template.model_copy(
            update={
                "image": machine.image or ondemand.template.image,
                "provider": machine.provider or ondemand.template.provider,
            }
        )
        ondemand = ondemand.model_copy(update={"template": template, "storage": session.storage})
        return self._reach(ondemand)

    def _rental_service(self, supply: RentalSupply) -> ProviderService:
        """The service that rents an on-demand's machines, chosen by its provider's kind."""
        service = self._services.get(supply.provider_kind)
        if service is None:
            raise LauncherError(f"no provider named {supply.ondemand.template.provider!r}")
        return service

    def _ondemand_service(self, ondemand: str) -> ProviderService:
        return self._rental_service(self._store.rental_supply(ondemand))

    def _reach(self, held: Machine | OnDemand) -> Execution:
        key: tuple[str, str, str | None, MachineTemplate | None]
        if isinstance(held, Machine):
            key = ("machine", held.name, held.storage, None)
        else:
            key = ("ondemand", held.name, held.storage, held.template)
        if key not in self._reached:
            service = (
                self._services[held.kind]
                if isinstance(held, Machine)
                else self._ondemand_service(held.name)
            )
            self._reached[key] = service(held)
        return self._reached[key]

    def _longest_rental(self, ondemand: OnDemand) -> float:
        """Seconds a rental from this on-demand may last: as long as its storage's grants."""
        name = ondemand.storage
        if name is None:
            return float("inf")  # nothing is rented without a storage
        if name not in self._grants:
            self._grants[name] = float(longest_grant(self._store.storage(name)))
        return self._grants[name]

    def resumed(self, request: RunRequest) -> RunRecord:
        """Check identity and cumulative allowances before source publication or renting."""
        if request.id is None:
            raise LauncherError("resume needs the existing run id")
        prior = self._store.run(request.id)
        attempts = self._store.attempts(run=prior.id)
        if any(a.outcome is None for a in attempts):
            raise LauncherError(f"run {prior.id!r} still has an allocated attempt")
        job = request.job
        differences = resume_conflicts(
            config=job.config,
            seed=request.seed,
            prior_config=prior.launch.spec.config,
            prior_seed=prior.seed,
        )
        if job.experiment != prior.launch.spec.experiment:
            differences.append("experiment differs")
        if differences:
            raise LauncherError("run identity conflict: " + "; ".join(differences))
        target = job.until or prior.launch.spec.until
        if attempts and attempts[-1].outcome == "succeeded":
            reached = (
                max((a.clocks.get(target.clock, 0) for a in attempts), default=0)
                if target is not None
                else 0
            )
            if target is None or target.value <= reached:
                raise LauncherError("run already finished; give --until with a later target")
        now = self._clock()
        paid = _paid(attempts)
        left = _remaining_budget(job, paid, self._run_spend(prior.id, paid, now).usd, now)
        if _tries(attempts) >= job.max_attempts or left.seconds < 1 or left.usd <= 0:
            raise LauncherError(
                "run has no remaining hours, dollars or attempts; raise its job limits"
            )
        return prior.model_copy(
            update={"submission": prior.launch.model_copy(update={"resume_after": len(attempts)})}
        )

    def _admission_budget(
        self, run: RunRecord, now: datetime, *, committed: bool = False
    ) -> Budget:
        # Admission sees newly frozen requests. Only an explicit resume has
        # previous allocations; fresh work needs no history queries.
        if run.launch.resume_after:
            return self._remaining(run, now, committed=committed)
        return Budget.from_job(run.launch.spec)

    def _remaining(
        self,
        run: RunRecord,
        now: datetime,
        *,
        committed: bool = False,
        joining: str | None = None,
    ) -> Budget:
        paid = _paid(self._store.attempts(run=run.id))
        dollars = self._run_spend(run.id, paid, now, committed=committed, joining=joining).usd
        return _remaining_budget(run.launch.spec, paid, dollars, now)

    def _places(
        self, session: Session, rental: Rental | None, now: datetime, *, project: bool = False
    ) -> dict[str, Place]:
        assert session.claimed_at is not None
        horizon = rental.deadline if project and rental else now
        end = min(horizon, session.ended_at or horizon)
        if rental is not None:
            end = min(end, rental.deadline)
        return {
            attempt.id: Place.from_attempt(
                attempt, session, end, projected_from=now if project else None
            )
            for attempt in self._store.attempts(session=session.id)
        }

    def _run_spend(
        self,
        run: str,
        attempts: Sequence[RunAttempt],
        now: datetime,
        *,
        committed: bool = False,
        joining: str | None = None,
    ) -> Spend:
        dollars = Decimal(0)
        units: dict[str, Decimal | None] = {}
        for session_id in {a.session for a in attempts}:
            session = self._store.session(session_id)
            rental = self._store.rental_for(session)
            if rental is None:
                continue
            units.setdefault(rental.unit, None)
            if session.claimed_at is None or session.refused_at is not None:
                continue
            places = self._places(session, rental, now, project=committed and session.id != joining)
            share = run_share(run, places.values(), rental, self._store.machine(session.machine))
            dollars += share.usd
            if share.units is not None:
                units[rental.unit] = (units[rental.unit] or Decimal(0)) + share.units
        # Dollars can be summed across all providers. Native units must match.
        if len(units) == 1:
            unit, consumed = next(iter(units.items()))
            return Spend(usd=dollars, unit=unit, units=consumed)
        return Spend(usd=dollars)

    def _shared(
        self, attempt: RunAttempt, session: Session, rental: Rental | None, now: datetime
    ) -> int:
        """Peak concurrent runs while the attempt occupied its machine."""
        if session.claimed_at is None:
            return 1
        places = self._places(session, rental, now)
        own = places[attempt.id]
        moments = [own.start] + [
            p.start for p in places.values() if own.start < p.start < own.active_until
        ]
        return max(
            1,
            max(
                len({p.run for p in places.values() if p.start <= t < p.active_until})
                for t in moments
            ),
        )
