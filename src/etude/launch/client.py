"""The launcher's calls as plain functions: queue, launch, status, wait and the rest.

    from decimal import Decimal

    from etude.launch.client import launch, wait
    from etude.spec import Job

    job = Job(command="python train.py", max_hours=6, max_usd=Decimal(5))
    runs = launch(job.runs(1, 2, 3))
    print(wait(*runs))

Each function uses the selected SSH controller, or a launcher under ETUDE_HOME
(default ~/.etude). It can name a pool (`pool=`), an on-demand (`rent=`), or
both. The scheduler and automatic discovery use the same provider table.
`etude launch FILE --smoke` first smokes the file on this computer.
"""

from __future__ import annotations

import os
import threading
import time
from base64 import b64encode
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from decimal import Decimal
from functools import cache, partial
from pathlib import Path
from typing import TYPE_CHECKING
from urllib.parse import quote as quote_path
from urllib.parse import urlencode

from etude.aws import Credentials
from etude.errors import LauncherError
from etude.home import home
from etude.launch.commands import ProviderKind
from etude.launch.database import launcher_file, open_home, upgrade
from etude.launch.executor import Execution, Executor, ProviderService, local
from etude.launch.provisioner.machines import Machines, OwnedMachine, Safeguards
from etude.launch.provisioner.providers.colab.api import ColabAPI
from etude.launch.provisioner.providers.colab.http import load_credentials
from etude.launch.provisioner.providers.colab.machines import ColabKernels, ColabMachines
from etude.launch.provisioner.providers.ec2.api import EC2API, location
from etude.launch.provisioner.providers.ec2.machines import EC2Machines
from etude.launch.provisioner.providers.lambda_cloud.api import LambdaAPI
from etude.launch.provisioner.providers.lambda_cloud.machines import LambdaMachines
from etude.launch.provisioner.providers.lium.api import LiumAPI
from etude.launch.provisioner.providers.lium.machines import LiumMachines
from etude.launch.provisioner.providers.runpod.api import RunPodAPI
from etude.launch.provisioner.providers.runpod.machines import RunPodMachines
from etude.launch.provisioner.providers.vast.api import VastAPI
from etude.launch.provisioner.providers.vast.machines import VastMachines
from etude.launch.records import (
    Availability,
    ExperimentLimit,
    Image,
    LogSnapshot,
    Machine,
    MachineTemplate,
    OnDemand,
    Pool,
    Provider,
    Quote,
    RunFiles,
    RunObservation,
    RunStandings,
    Standing,
    Status,
    Storage,
    Target,
    refusal,
)
from etude.launch.remote_controller import (
    LimitsRequest,
    PythonClient,
    read_limit,
    retained_scheduler,
    selected,
)
from etude.launch.scheduler.loop import Pacer, Scheduler, pace_state
from etude.launch.schemas import (
    ControlQuote,
    ControlStatus,
    LaunchAdmission,
    LaunchOrder,
    Limits,
    MachineStatuses,
    ObservationRequest,
    QuoteRequest,
    RentalOrder,
    RentalRequest,
    TerminationRequest,
)
from etude.launch.source import freeze, source_archive
from etude.launch.ssh import SSH, SSHJournal, SSHStart
from etude.launch.storage.bucket import BucketJournal
from etude.launch.usage import Usage
from etude.push import ExperimentCapture, ServerSigner, operator_request
from etude.s3 import Bucket, open_bucket
from etude.spec import Job, Record, RunRequest, expand_runs
from etude.transport import HTTPReply, Send, observe, send_http

if TYPE_CHECKING:
    from etude.launch.store import LauncherStore

__all__ = (
    "queue",
    "launch",
    "quote",
    "status",
    "wait",
    "cancel",
    "logs",
    "fetch",
    "default",
    "usage",
    "standing",
    "limit",
    "limits",
)


_RUNPOD_KEY = "RUNPOD_API_KEY"
_VAST_KEY = "VAST_API_KEY"
_LIUM_KEY = "LIUM_API_KEY"
_LAMBDA_KEY = "LAMBDA_API_KEY"
_LAMBDA_TERMINATE = "LAMBDA_TERMINATE_KEY"


def _key(read: Callable[[str], str | None], name: str) -> str:
    if key := read(name):
        return key
    raise LauncherError(f"{name} is not set")


@dataclass(frozen=True)
class RentalProvider:
    machines: Callable[
        [Provider, MachineTemplate, Bucket, Storage, Send, Callable[[str], str | None]], Machines
    ]
    safeguards: Safeguards
    startup_seconds: int
    required: tuple[str, ...] = ()
    spot: bool = False
    stock_image: bool = True

    def missing(self) -> str | None:
        """The first missing variable needed to choose and rent from this provider."""
        return next((name for name in self.required if not os.environ.get(name)), None)


def _ec2(
    account: Provider,
    template: MachineTemplate,
    bucket: Bucket,
    storage: Storage,
    send: Send,
    read: Callable[[str], str | None],
) -> Machines:
    region, zone = location(template, storage.region)
    return EC2Machines(
        template,
        EC2API(Credentials(read), region, send),
        zone,
        bucket,
        storage.prefix,
    )


def _colab(
    account: Provider,
    template: MachineTemplate,
    bucket: Bucket,
    storage: Storage,
    send: Send,
    read: Callable[[str], str | None],
    *,
    kernels: ColabKernels | None = None,
) -> Machines:
    return ColabMachines(
        template, ColabAPI(load_credentials(read)), bucket, storage.prefix, kernels=kernels
    )


RENTAL_PROVIDERS: dict[ProviderKind, RentalProvider] = {
    "runpod": RentalProvider(
        lambda account, template, bucket, storage, send, read: RunPodMachines(
            account, template, RunPodAPI(_key(read, _RUNPOD_KEY)), bucket, storage.prefix
        ),
        RunPodMachines.safeguards,
        RunPodMachines.startup_seconds,
        (_RUNPOD_KEY,),
    ),
    "vast": RentalProvider(
        lambda _, template, bucket, storage, send, read: VastMachines(
            template, VastAPI(_key(read, _VAST_KEY)), bucket, storage.prefix
        ),
        VastMachines.safeguards,
        VastMachines.startup_seconds,
        (_VAST_KEY,),
        spot=True,
    ),
    "lium": RentalProvider(
        lambda _, template, bucket, storage, send, read: LiumMachines(
            template,
            LiumAPI(_key(read, _LIUM_KEY)),
            bucket,
            storage.prefix,
            public_key=read("LIUM_SSH_PUBLIC_KEY") or "",
        ),
        LiumMachines.safeguards,
        LiumMachines.startup_seconds,
        (_LIUM_KEY, "LIUM_SSH_PUBLIC_KEY"),
        spot=True,
    ),
    "lambda": RentalProvider(
        lambda _, template, bucket, storage, send, read: LambdaMachines(
            template,
            LambdaAPI(_key(read, _LAMBDA_KEY)),
            read(_LAMBDA_TERMINATE),
            bucket,
            storage.prefix,
            ssh_key_name=read("LAMBDA_SSH_KEY_NAME") or "",
        ),
        LambdaMachines.safeguards,
        LambdaMachines.startup_seconds,
        (_LAMBDA_KEY, _LAMBDA_TERMINATE),
    ),
    "ec2": RentalProvider(_ec2, EC2Machines.safeguards, EC2Machines.startup_seconds, spot=True),
    "colab": RentalProvider(
        _colab,
        ColabMachines.safeguards,
        ColabMachines.startup_seconds,
        stock_image=False,
    ),
}


def rental_services(
    store: LauncherStore,
    *,
    read: Callable[[str], str | None] = os.environ.get,
    send: Send = send_http,
    colab_kernels: ColabKernels | None = None,
) -> dict[str, ProviderService]:
    """Compose the same cloud services for either launcher store."""

    def for_provider(kind: ProviderKind, service: RentalProvider) -> ProviderService:
        machines = (
            partial(_colab, kernels=colab_kernels)
            if kind == "colab" and colab_kernels is not None
            else service.machines
        )

        def rented(held: Machine | OnDemand) -> Execution:
            if not isinstance(held, OnDemand) or held.storage is None:
                raise LauncherError("rentals need an on-demand with storage")
            name = held.template.provider
            account = store.find_provider(name)
            if account is None:
                raise LauncherError(f"no provider named {name!r}")
            storage = store.storage(held.storage)
            bucket = open_bucket(
                storage.bucket, storage.provider, region=storage.region, send=send, read=read
            )
            return Executor(
                machines(account, held.template, bucket, storage, send, read),
                None,
                BucketJournal(storage, bucket),
            )

        return ProviderService(
            rented,
            service.safeguards,
            stock_image=service.stock_image,
            startup_seconds=service.startup_seconds,
        )

    return {kind: for_provider(kind, service) for kind, service in RENTAL_PROVIDERS.items()}


@cache
def _open(home: Path) -> Scheduler:
    store = open_home(home)
    here = local(home / "sessions")
    owner = threading.get_ident()

    def send(method: str, url: str, body: bytes | None, headers: dict[str, str]) -> HTTPReply:
        # The store's SQLite connection belongs to the opening thread. A request on
        # another thread, such as a download part, keeps the sink its caller set there.
        if threading.get_ident() != owner:
            return send_http(method, url, body, headers)
        with observe(store.retain_transfer_json):
            return send_http(method, url, body, headers)

    def ssh(machine: Machine | OnDemand) -> Execution:
        if not isinstance(machine, Machine) or machine.address is None:
            raise LauncherError("an SSH machine needs an address")
        connection = SSH(machine.address)
        journal = SSHJournal(connection)
        if machine.storage:
            storage = store.storage(machine.storage)
            bucket = open_bucket(storage.bucket, storage.provider, region=storage.region, send=send)
            return Executor(
                OwnedMachine(machine.address),
                SSHStart(connection),
                BucketJournal(storage, bucket),
                control=journal,
            )
        return Executor(OwnedMachine(machine.address), SSHStart(connection), journal)

    scheduler = Scheduler(
        store,
        {
            "local": lambda machine: here,
            "ssh": ssh,
            **rental_services(store, send=send),
        },
    )
    if os.environ.get("ETUDE_CONTROLLER_LOCAL"):
        store.name_server_pool()
    return scheduler


def default() -> Scheduler:
    return _open(home())


def writable() -> Scheduler:
    root = home()
    if not launcher_file(root).exists():
        initialized = upgrade(root, initialize_only=True)
        if initialized.applied:
            print(f"initialized {initialized.path}", flush=True)
    return default()


@dataclass(frozen=True)
class ServerClient:
    """Signed calls to Etude Server. Each read is one request answered from one snapshot."""

    signer: ServerSigner

    @classmethod
    def configured(cls) -> ServerClient | None:
        signer = ServerSigner.configured()
        return None if signer is None else cls(signer)

    def _read(self, route: str, **query: str | Sequence[str] | None) -> dict[str, object]:
        fields = [
            (name, value)
            for name, values in query.items()
            if values is not None
            for value in ((values,) if isinstance(values, str) else values)
        ]
        path = f"/api/{route}" + (f"?{urlencode(fields)}" if fields else "")
        return operator_request(self.signer, "GET", path)

    def runs(
        self,
        experiment: str | None = None,
        *,
        job: str | None = None,
        runs: Sequence[str] = (),
        done: bool = True,
    ) -> RunStandings:
        """Named runs, or the selected ones; finished ones only when named or with `done`."""
        # Named runs answer finished or not; the server takes names or a selection.
        if runs:
            return RunStandings.model_validate(self._read("runs", run=runs))
        reply = self._read("runs", experiment=experiment, job=job, done="1" if done else None)
        return RunStandings.model_validate(reply)

    def standing(
        self,
        experiment: str | None = None,
        *,
        job: str | None = None,
        runs: Sequence[str] = (),
        done: bool = True,
    ) -> tuple[Standing, ...]:
        return self.runs(experiment, job=job, runs=runs, done=done).runs

    def status(self, run: str) -> Status:
        (standing,) = RunStandings.model_validate(self._read("runs", run=run)).runs
        return standing.status

    def overview(self) -> ControlStatus:
        """Configuration, held machines, unfinished runs and spending in one snapshot."""
        return ControlStatus.model_validate(self._read("status"))

    def machines(self, *, ended: bool = False) -> MachineStatuses:
        return MachineStatuses.model_validate(self._read("machines", all="1" if ended else None))

    def observe_runs(
        self, experiment: str, positions: dict[str, dict[str, int]] | None = None
    ) -> RunObservation:
        request = ObservationRequest(experiment=experiment, positions=positions)
        reply = operator_request(self.signer, "POST", "/api/observation", body=request)
        return RunObservation.model_validate(reply)

    def logs(self, *, run: str | None = None, machine: str | None = None) -> LogSnapshot:
        return LogSnapshot.model_validate(self._read("logs", run=run, machine=machine))

    def usage(self, *, run: str | None = None, machine: str | None = None) -> Usage:
        return Usage.model_validate(self._read("usage", run=run, machine=machine))

    def fetch(self, run: str, name: str, destination: Path) -> Path:
        """Ask where the run's files are, then copy one with this computer's bucket keys.

        Etude Server holds no bucket key, so the bytes never pass through it.
        """
        files = RunFiles.model_validate(self._read("outputs", run=run))
        if files.storage is None:
            raise LauncherError(
                f"run {run} ran on {files.machine}, whose pool keeps no storage; "
                "its files stay on that machine",
                fix="give the pool a storage with etude pool add NAME --storage STORAGE",
            )
        storage = files.storage
        bucket = open_bucket(storage.bucket, storage.provider, region=storage.region)
        journal = BucketJournal(storage, bucket)
        return journal.fetch(files.session, files.attempt, name, destination)

    def quote(
        self, runs: Sequence[RunRequest], pool: str | None = None, *, rent: str | None = None
    ) -> ControlQuote:
        """Price the runs from the provisioner's cached offer; nothing is frozen or rented."""
        order = QuoteRequest(experiment=_experiment(runs), pool=pool, rent=rent, runs=tuple(runs))
        return ControlQuote.model_validate(
            operator_request(self.signer, "POST", "/api/quote", body=order)
        )

    def launch(
        self,
        runs: RunRequest | Job | Sequence[RunRequest | Job],
        pool: str | None = None,
        *,
        rent: str | None = None,
        declaration: ExperimentCapture | None = None,
    ) -> tuple[str, ...]:
        """Freeze the runs' source here and queue them for the provisioner's next pass."""
        frozen = tuple(freeze(run) for run in expand_runs(runs))
        sources = {(run.job.repo, run.job.revision) for run in frozen if run.job.repo is not None}
        if len(sources) > 1:
            raise LauncherError("one launch runs one repository revision")
        archive = None
        for repo, revision in sources:
            assert revision is not None  # freeze resolves it
            archive = b64encode(source_archive(repo, revision)).decode()
        order = LaunchOrder(
            experiment=_experiment(frozen),
            pool=pool,
            rent=rent,
            runs=frozen,
            source_archive=archive,
            declaration=declaration,
        )
        reply = operator_request(self.signer, "POST", "/api/launch", body=order)
        return tuple(run.address for run in LaunchAdmission.model_validate(reply).runs)

    def cancel(self, run: str) -> Status:
        path = f"/api/runs/{quote_path(run, safe='')}/cancel"
        (standing,) = RunStandings.model_validate(operator_request(self.signer, "POST", path)).runs
        return standing.status

    def wait(
        self, *runs: str, every: float | None = None, timeout: float | None = None
    ) -> list[Status]:
        """Poll until the named runs, or every unfinished run, are done."""
        pacer = Pacer(every)
        give_up = None if timeout is None else time.monotonic() + timeout
        while True:
            found = RunStandings.model_validate(self._read("runs", run=runs or None)).runs
            statuses = [standing.status for standing in found]
            active = [status for status in statuses if not status.done]
            if not active:
                return statuses
            if give_up is not None and time.monotonic() >= give_up:
                raise TimeoutError("runs still running: " + ", ".join(s.run for s in active))
            delay = pacer.delay(pace_state(active, ()))
            time.sleep(delay if give_up is None else min(delay, give_up - time.monotonic()))

    def limits(self, experiment: str | None = None) -> tuple[ExperimentLimit, ...]:
        return Limits.model_validate(self._read("limits", experiment=experiment)).limits

    def set_default(self, target: Target) -> None:
        operator_request(self.signer, "PUT", "/api/default", body=target)

    def unset_limit(self, experiment: str) -> None:
        operator_request(self.signer, "DELETE", f"/api/limits/{quote_path(experiment, safe='')}")

    def turn_machine(self, name: str, *, off: bool) -> None:
        path = f"/api/machines/{quote_path(name, safe='')}/{'off' if off else 'on'}"
        operator_request(self.signer, "POST", path)

    def rent(self, ondemand: str, hours: float, max_usd: Decimal | None = None) -> RentalRequest:
        """Ask the provisioner to hold a machine from the on-demand; returns before it does."""
        path = f"/api/ondemands/{quote_path(ondemand, safe='')}/rent"
        order = RentalOrder(hours=hours, max_usd=max_usd)
        return RentalRequest.model_validate(operator_request(self.signer, "POST", path, body=order))

    def terminate(self, machine: str) -> TerminationRequest:
        path = f"/api/machines/{quote_path(machine, safe='')}/terminate"
        return TerminationRequest.model_validate(operator_request(self.signer, "POST", path))

    def _put(self, kind: str, name: str, body: Record) -> None:
        # The route names the record; its body carries the rest.
        fields = body.model_dump(mode="json", exclude={"name", "experiment"})
        operator_request(
            self.signer, "PUT", f"/api/{kind}/{quote_path(name, safe='')}", body=fields
        )

    def set_provider(self, provider: Provider) -> None:
        self._put("providers", provider.name, provider)

    def add_storage(self, storage: Storage) -> None:
        """Record a storage; Etude Server refuses to change one that open sessions use."""
        self._put("storages", storage.name, storage)

    def add_pool(self, pool: Pool) -> None:
        self._put("pools", pool.name, pool)

    def add_ondemand(self, ondemand: OnDemand) -> None:
        self._put("ondemands", ondemand.name, ondemand)

    def set_limit(self, experiment: str, max_usd: Decimal) -> ExperimentLimit:
        operator_request(
            self.signer,
            "PUT",
            f"/api/limits/{quote_path(experiment, safe='')}",
            body={"max_usd": str(max_usd)},
        )
        (limit,) = self.limits(experiment)
        return limit

    def _pool(self, name: str) -> Pool:
        for pool in self.overview().pools:
            if pool.name == name:
                return pool
        raise LauncherError(f"no pool named {name!r}")

    def _ondemand(self, name: str) -> OnDemand:
        for demand in self.overview().ondemands:
            if demand.name == name:
                return OnDemand.model_validate(
                    demand.model_dump(include=set(OnDemand.model_fields))
                )
        raise LauncherError(f"no on-demand named {name!r}")

    # Partial changes read the record and put it back whole: Etude Server's routes upsert.
    def turn_pool(self, name: str, *, off: bool) -> None:
        self.add_pool(self._pool(name).model_copy(update={"off": off}))

    def set_startup(self, name: str, seconds: float | None) -> None:
        overview = self.overview()
        for pool in overview.pools:
            if pool.name == name:
                changed = {**pool.model_dump(), "startup_seconds": seconds}
                return self.add_pool(Pool.model_validate(changed))
        for demand in overview.ondemands:
            if demand.name == name:
                changed = {
                    **demand.model_dump(include=set(OnDemand.model_fields)),
                    "startup_seconds": seconds,
                }
                return self.add_ondemand(OnDemand.model_validate(changed))
        raise LauncherError(f"no pool or on-demand named {name!r}")

    def availability(self, name: str) -> Availability:
        """The provisioner's cached offer for an on-demand; nothing asks the provider."""
        overview = self.overview()
        for demand in overview.ondemands:
            if demand.name != name:
                continue
            if demand.offer is None or demand.offer_observed_at is None:
                raise LauncherError(
                    f"Etude Server has no offer for on-demand {name!r} yet",
                    fix="run etude server provisioner; it asks the provider on each pass",
                )
            in_use = sum(rental.ondemand == name for rental in overview.rentals)
            problem = refusal(demand, in_use, demand.offer)
            return Availability(
                ondemand=name,
                offer=demand.offer,
                spot=demand.template.spot,
                max_usd_per_hour=demand.max_usd_per_hour,
                in_use=in_use,
                max_machines=demand.max_machines,
                observed_at=demand.offer_observed_at,
                refusal=None if problem is None else problem.message,
            )
        raise LauncherError(f"no on-demand named {name!r}")

    def set_ondemand_max(self, name: str, maximum: int) -> None:
        if maximum < 0:
            raise LauncherError("an on-demand's machine limit must be zero or greater")
        self.add_ondemand(self._ondemand(name).model_copy(update={"max_machines": maximum}))

    def set_ondemand_image(self, name: str, image: Image) -> None:
        demand = self._ondemand(name)
        template = demand.template.model_copy(update={"image": image})
        self.add_ondemand(demand.model_copy(update={"template": template}))


def _experiment(runs: Sequence[RunRequest]) -> str:
    experiments = {run.job.experiment for run in runs}
    if len(experiments) != 1 or None in experiments:
        raise LauncherError("an Etude Server launch names one experiment")
    (experiment,) = experiments
    assert experiment is not None
    return experiment


def _client() -> Scheduler | PythonClient:
    address = selected()
    return PythonClient(address) if address else default()


def queue(
    runs: RunRequest | Job | Sequence[RunRequest | Job],
    pool: str | None = None,
    *,
    rent: str | None = None,
    declaration: ExperimentCapture | None = None,
) -> tuple[str, ...]:
    """Record runs to start when their target has room; Etude Server always queues."""
    if server := ServerClient.configured():
        return server.launch(runs, pool, rent=rent, declaration=declaration)
    return _client().queue(runs, pool, rent=rent, declaration=declaration)


def launch(
    runs: RunRequest | Job | Sequence[RunRequest | Job],
    pool: str | None = None,
    *,
    rent: str | None = None,
    declaration: ExperimentCapture | None = None,
) -> tuple[str, ...]:
    if server := ServerClient.configured():
        return server.launch(runs, pool, rent=rent, declaration=declaration)
    return _client().launch(runs, pool, rent=rent, declaration=declaration)


def quote(
    runs: list[RunRequest],
    pool: str | None = None,
    *,
    rent: str | None = None,
    refresh: bool = True,
) -> Quote:
    """Quote first-wave placements and rental costs without renting.

    Etude Server quotes from its provisioner's cached offer whatever `refresh` says.
    """
    if server := ServerClient.configured():
        return server.quote(runs, pool, rent=rent)
    return _client().quote(runs, pool, rent=rent, refresh=refresh)


def status(run: str) -> Status:
    if server := ServerClient.configured():
        return server.status(run)
    return _client().status(run)


def wait(*runs: str, every: float | None = None, timeout: float | None = None) -> list[Status]:
    if server := ServerClient.configured():
        return server.wait(*runs, every=every, timeout=timeout)
    return _client().wait(*runs, every=every, timeout=timeout)


def cancel(run: str) -> Status:
    if server := ServerClient.configured():
        return server.cancel(run)
    return _client().cancel(run)


def logs(
    *,
    run: str | None = None,
    machine: str | None = None,
    refresh: bool = False,
    timeout: float | None = None,
) -> LogSnapshot:
    """Retained evidence; `refresh` first collects from machines within `timeout`."""
    if server := ServerClient.configured():
        if refresh or timeout is not None:
            raise LauncherError(
                "Etude Server's provisioner collects logs; read them without --refresh"
            )
        return server.logs(run=run, machine=machine)
    return _client().logs(run=run, machine=machine, refresh=refresh, timeout=timeout)


def fetch(run: str, name: str, destination: Path) -> Path:
    """Copy one of a run's output files, verified against its recorded digest."""
    if server := ServerClient.configured():
        return server.fetch(run, name, destination)
    return _client().fetch(run, name, destination)


def usage(*, run: str | None = None, machine: str | None = None) -> Usage:
    """Read retained transfer usage without polling machines or storage."""
    if server := ServerClient.configured():
        return server.usage(run=run, machine=machine)
    return _client().usage(run=run, machine=machine)


def standing(
    experiment: str | None = None,
    *,
    local: bool = False,
    job: str | None = None,
    runs: Sequence[str] = (),
    done: bool = True,
) -> tuple[Standing, ...]:
    """Named runs, or the selected ones; finished ones only when named or with `done`.

    A page can explicitly read only this computer.
    """
    if not local and (server := ServerClient.configured()):
        return server.standing(experiment, job=job, runs=runs, done=done)
    if runs:
        reader = _client()
        return tuple(Standing(record=reader.record(run), status=reader.read(run)) for run in runs)
    address = None if local else selected()
    if address:
        found = PythonClient(address).standing(experiment, job=job)
    else:
        with retained_scheduler() as retained:
            found = retained.standing(experiment, job=job) if retained is not None else ()
    return tuple(item for item in found if done or not item.status.done)


def observe_runs(
    experiment: str, positions: dict[str, dict[str, int]] | None = None, *, refresh: bool = False
) -> RunObservation:
    """Read the experiment's standing and watched consoles, optionally after a tick.

    Etude Server's provisioner advances runs on its own, so `refresh` only reads.
    """
    if server := ServerClient.configured():
        return server.observe_runs(experiment, positions)
    if address := selected():
        return PythonClient(address).observe_runs(experiment, positions, refresh=refresh)
    if refresh:
        return default().observe_runs(experiment, positions, refresh=True)
    with retained_scheduler() as reader:
        return (
            reader.observe_runs(experiment, positions, refresh=False)
            if reader is not None
            else RunObservation()
        )


def limit(experiment: str) -> ExperimentLimit | None:
    """Read an experiment's spending ceiling and commitments."""
    if server := ServerClient.configured():
        found = server.limits(experiment)
        return found[0] if found else None
    return read_limit(experiment)


def limits() -> tuple[ExperimentLimit, ...]:
    """Read all configured spending ceilings and commitments."""
    if server := ServerClient.configured():
        return server.limits()
    return LimitsRequest().read()


def server() -> ServerClient:
    """The configured Etude Server, or guidance to configure one."""
    if client := ServerClient.configured():
        return client
    raise LauncherError(
        "this command asks Etude Server; ETUDE_SERVER_URL is not set",
        fix="set ETUDE_SERVER_URL and ETUDE_SERVER_KEY, or start one with etude server run",
    )
