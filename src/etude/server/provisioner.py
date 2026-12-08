"""Run the shared launcher scheduler on Postgres with the cloud credentials.

`RENTAL_PROVIDERS` composes each provider kind's machines; this is the only
module that imports the cloud drivers, so neither Web nor the CLI holds them.
"""

import socket
from collections.abc import Callable, Sequence
from contextlib import closing
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from functools import cache, partial
from ipaddress import IPv6Address, ip_address
from math import isfinite
from time import sleep
from urllib.parse import urlsplit

import psycopg
from psycopg import Connection
from psycopg.rows import TupleRow

from etude.aws import Credentials
from etude.cache import Content
from etude.errors import LauncherError, sanitize
from etude.launch.commands import ProviderKind
from etude.launch.errors import Refused
from etude.launch.executor import Execution, Executor, ProviderService
from etude.launch.pacing import Pacer
from etude.launch.provisioner.machines import (
    JoinBootstrap,
    JoinIssuer,
    Machines,
    OwnedMachine,
    Safeguards,
)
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
from etude.launch.records import Machine, MachineTemplate, OnDemand, Provider, Stale, Storage
from etude.launch.scheduler.loop import Scheduler
from etude.launch.storage.bucket import BucketStorage
from etude.push import ServerSigner, configured_origin
from etude.records import RunRecord
from etude.s3 import AlreadyThere, Bucket, open_bucket
from etude.server.control import PostgresLauncherStore
from etude.server.journal import PostgresJournal
from etude.server.keys import (
    EncryptionKeyring,
    configured_encryption_keyring,
    create_rental_join_token,
    run_issuer,
)
from etude.server.postgres import connection_string, server_database
from etude.server.secrets import read_secret
from etude.server.sources import read_source, verify_source
from etude.transport import Send, attribute, observe, send_http

_RUNPOD_KEY = "RUNPOD_API_KEY"
_VAST_KEY = "VAST_API_KEY"
_LIUM_KEY = "LIUM_API_KEY"
_LAMBDA_KEY = "LAMBDA_API_KEY"
_LAMBDA_TERMINATE = "LAMBDA_TERMINATE_KEY"
_SOURCE_PRUNE_BATCH = 64
_TRANSFER_PRUNE_BATCH = 1000
_PRUNE_INTERVAL = timedelta(minutes=5)
_RENTAL_ORIGIN_NEEDED = (
    "set the provisioner's ETUDE_SERVER_URL to a non-loopback HTTPS origin reachable by rentals"
)


def _key(read: Callable[[str], str | None], name: str) -> str:
    if key := read(name):
        return key
    raise LauncherError(f"{name} is not set")


@dataclass(frozen=True)
class RentalProvider:
    machines: Callable[
        [
            Provider,
            MachineTemplate,
            Bucket,
            Storage,
            Send,
            Callable[[str], str | None],
            JoinIssuer,
        ],
        Machines,
    ]
    safeguards: Safeguards
    startup_seconds: int
    stock_image: bool = True


def _ec2(
    account: Provider,
    template: MachineTemplate,
    bucket: Bucket,
    storage: Storage,
    send: Send,
    read: Callable[[str], str | None],
    issue_join: JoinIssuer,
) -> Machines:
    region, zone = location(template, storage.region)
    return EC2Machines(
        template,
        EC2API(Credentials(read), region, send),
        zone,
        bucket,
        storage.prefix,
        issue_join=issue_join,
    )


def _colab(
    account: Provider,
    template: MachineTemplate,
    bucket: Bucket,
    storage: Storage,
    send: Send,
    read: Callable[[str], str | None],
    issue_join: JoinIssuer,
    *,
    kernels: ColabKernels | None = None,
) -> Machines:
    return ColabMachines(
        template,
        ColabAPI(load_credentials(read)),
        bucket,
        storage.prefix,
        issue_join=issue_join,
        kernels=kernels,
    )


RENTAL_PROVIDERS: dict[ProviderKind, RentalProvider] = {
    "runpod": RentalProvider(
        lambda account, template, bucket, storage, send, read, issue_join: RunPodMachines(
            account,
            template,
            RunPodAPI(_key(read, _RUNPOD_KEY)),
            bucket,
            storage.prefix,
            issue_join=issue_join,
        ),
        RunPodMachines.safeguards,
        RunPodMachines.startup_seconds,
    ),
    "vast": RentalProvider(
        lambda _, template, bucket, storage, send, read, issue_join: VastMachines(
            template, VastAPI(_key(read, _VAST_KEY)), bucket, storage.prefix, issue_join=issue_join
        ),
        VastMachines.safeguards,
        VastMachines.startup_seconds,
    ),
    "lium": RentalProvider(
        lambda _, template, bucket, storage, send, read, issue_join: LiumMachines(
            template,
            LiumAPI(_key(read, _LIUM_KEY)),
            bucket,
            storage.prefix,
            issue_join=issue_join,
            public_key=read("LIUM_SSH_PUBLIC_KEY") or "",
        ),
        LiumMachines.safeguards,
        LiumMachines.startup_seconds,
    ),
    "lambda": RentalProvider(
        lambda _, template, bucket, storage, send, read, issue_join: LambdaMachines(
            template,
            LambdaAPI(_key(read, _LAMBDA_KEY)),
            read(_LAMBDA_TERMINATE),
            bucket,
            storage.prefix,
            issue_join=issue_join,
            ssh_key_name=read("LAMBDA_SSH_KEY_NAME") or "",
        ),
        LambdaMachines.safeguards,
        LambdaMachines.startup_seconds,
    ),
    "ec2": RentalProvider(_ec2, EC2Machines.safeguards, EC2Machines.startup_seconds),
    "colab": RentalProvider(
        _colab,
        ColabMachines.safeguards,
        ColabMachines.startup_seconds,
        stock_image=False,
    ),
}


def _bucket_storage(
    store: PostgresLauncherStore,
    name: str,
    *,
    read: Callable[[str], str | None],
    send: Send = send_http,
) -> BucketStorage:
    storage = store.storage(name)
    bucket = open_bucket(
        storage.bucket, storage.provider, region=storage.region, send=send, read=read
    )
    return BucketStorage(
        storage,
        bucket,
        source_storage=partial(_bucket_storage, store, read=read, send=send),
        input_storage=store.input_storage,
    )


def _rental_origin(origin: str | None) -> str | None:
    if origin is None:
        return None
    url = urlsplit(origin)
    if url.scheme != "https" or url.hostname is None:
        return None
    host = url.hostname.rstrip(".")
    if host == "localhost" or host.endswith(".localhost"):
        return None
    try:
        address = ip_address(host)
    except ValueError:
        # Some resolvers recognize abbreviated or integer IPv4 literals.
        try:
            address = ip_address(socket.inet_aton(host))
        except OSError:
            return origin
    if isinstance(address, IPv6Address) and address.ipv4_mapped is not None:
        address = address.ipv4_mapped
    return None if address.is_loopback else origin


def rental_services(
    store: PostgresLauncherStore,
    db: Connection[TupleRow],
    keyring: Callable[[], EncryptionKeyring],
    *,
    origin: str | None,
    read: Callable[[str], str | None],
    send: Send = send_http,
    colab_kernels: ColabKernels | None = None,
) -> dict[str, ProviderService]:
    """Compose each provider kind's rental service over the stored providers and storages."""

    rental_origin = _rental_origin(origin)

    def issue_join(session: str, expires_at: datetime) -> JoinBootstrap | None:
        if rental_origin is None:
            # Reconciliation can resume a boot acquired before the origin changed.
            raise Refused(_RENTAL_ORIGIN_NEEDED)
        token = create_rental_join_token(db, session, expires_at)
        return None if token is None else JoinBootstrap(origin=rental_origin, token=token)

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
            data = BucketStorage(
                storage,
                bucket,
                source_storage=partial(_bucket_storage, store, read=read, send=send),
                input_storage=store.input_storage,
            )
            return Executor(
                machines(account, held.template, bucket, storage, send, read, issue_join),
                PostgresJournal(db, keyring, data, owned=False),
                # A broken enrollment origin must not stop finding or deleting
                # machines that were already rented.
                acquisition_refusal=_RENTAL_ORIGIN_NEEDED if rental_origin is None else None,
            )

        return ProviderService(
            rented,
            service.safeguards,
            stock_image=service.stock_image,
            startup_seconds=service.startup_seconds,
        )

    return {kind: for_provider(kind, service) for kind, service in RENTAL_PROVIDERS.items()}


def _stage(
    store: PostgresLauncherStore,
    storage_name: str,
    runs: Sequence[RunRecord],
) -> None:
    # Several runs can share the same immutable archive in this placement.
    sources: dict[Content, str] = {}
    for run in runs:
        if run.launch.spec.repo is not None:
            if run.launch.archive is None:
                raise LauncherError(f"no staged archive for run named {run.id!r}")
            sources.setdefault(run.launch.archive, run.id)
    if not sources:
        return
    storage = store.storage(storage_name)
    bucket: Bucket | None = None
    for content, run_id in sources.items():
        if store.has_source_upload(content.sha256, storage):
            continue
        if bucket is None:
            bucket = open_bucket(
                storage.bucket, storage.provider, region=storage.region, read=read_secret
            )
        with attribute(run=run_id, purpose="source"):
            _upload_source(store, storage, bucket, content)
        if not store.record_source_upload(content, storage):
            raise Stale(f"storage {storage.name!r} changed during source upload")


def _upload_source(
    store: PostgresLauncherStore, storage: Storage, bucket: Bucket, content: Content
) -> None:
    key = storage.source_key(content.sha256)
    body = store.staged_source_archive(content.sha256)
    if body is None:
        if verify_source(bucket, key, content):
            return
        # A queued run can outlive a destination change. Reuse its verified bytes.
        for origin in store.source_upload_locations(content.sha256):
            if origin == storage:
                continue
            source = open_bucket(
                origin.bucket, origin.provider, region=origin.region, read=read_secret
            )
            if (body := read_source(source, origin, content.sha256)) is not None:
                break
    if body is None:
        raise LauncherError(f"source archive {content.sha256} is missing from staging and storage")
    try:
        bucket.put(key, body, once=True)
    except AlreadyThere:
        if not verify_source(bucket, key, content):
            raise LauncherError(
                f"source archive {content.sha256} disappeared during upload"
            ) from None


def rent_requested(
    store: PostgresLauncherStore, scheduler: Scheduler, clock: Callable[[], datetime]
) -> None:
    """Rent what `etude rent` asked of Web, settling each request with its machine or why not."""
    while (request := store.take_rental_request(clock())) is not None:
        try:
            machine = scheduler.rent(request.ondemand, request.hours, request.max_usd)
        except LauncherError as refused:
            store.settle_rental_request(request.id, clock(), refusal=sanitize(str(refused)))
        else:
            store.settle_rental_request(request.id, clock(), machine=machine)


def _now() -> datetime:
    return datetime.now(UTC)


def run_provisioner(
    database_url: str | None = None,
    *,
    poll_seconds: float = 5,
    transfer_retention_hours: float = 720,
    once: bool = False,
    clock: Callable[[], datetime] = _now,
) -> None:
    """Advance rentals and prune expired Postgres data without binding a socket."""
    pacer = Pacer(poll_seconds)
    if not isfinite(transfer_retention_hours) or transfer_retention_hours < 0:
        raise ValueError("--transfer-retention-hours must be finite and non-negative")
    retention = timedelta(hours=transfer_retention_hours)
    origin = configured_origin()
    keyring = cache(lambda: configured_encryption_keyring(database_url))
    with (
        server_database(database_url) as database,
        psycopg.connect(connection_string(database.url), autocommit=True) as db,
        closing(ColabKernels()) as kernels,
    ):
        store = PostgresLauncherStore(db, clock=clock)

        def sign_run(run: RunRecord) -> ServerSigner | None:
            if origin is None:
                return None
            assert run.uid is not None
            return ServerSigner(origin, run_issuer(db, keyring(), run.uid))

        # Every joined machine shares one journal: its sessions are rows here.
        joined = PostgresJournal(db, keyring)

        def reach_joined(machine: Machine | OnDemand) -> Execution:
            if machine.storage is None:
                return Executor(OwnedMachine(), joined)
            # Its runs' folders live in the session's storage: the host runs a courier.
            data = _bucket_storage(store, machine.storage, read=read_secret)
            return Executor(OwnedMachine(), PostgresJournal(db, keyring, data))

        scheduler = Scheduler(
            store,
            {
                **rental_services(
                    store, db, keyring, origin=origin, read=read_secret, colab_kernels=kernels
                ),
                "joined": ProviderService(reach_joined, startup_seconds=0),
            },
            clock=clock,
            sign_run=sign_run,
            stage_sources=lambda storage, runs: _stage(store, storage, runs),
            retain_clients=False,
        )
        billed_at = None
        sources_due: datetime | None = None
        transfers_due: datetime | None = None
        store.abandon_rental_requests(clock())
        while True:
            with observe(store.retain_transfer_json):
                rent_requested(store, scheduler, clock)
                scheduler.tick()
                scheduler.refresh_offers(store.offers_due, store.record_ondemand_offer)
                scheduler.bill()
                at = clock()
                hour = at.astimezone(UTC).replace(minute=0, second=0, microsecond=0)
                if billed_at != hour:
                    store.record_active_billing(at)
                    billed_at = hour
            if sources_due is None or at >= sources_due:
                deleted = store.prune_source_archives(limit=_SOURCE_PRUNE_BATCH)
                sources_due = None if deleted == _SOURCE_PRUNE_BATCH else clock() + _PRUNE_INTERVAL
            if transfers_due is None or at >= transfers_due:
                deleted = store.prune_transfers(at - retention, limit=_TRANSFER_PRUNE_BATCH)
                transfers_due = (
                    None if deleted == _TRANSFER_PRUNE_BATCH else clock() + _PRUNE_INTERVAL
                )
            store.record_provisioner_pass(clock(), scheduler.placement_waits())
            if once:
                return
            sleep(pacer.delay(None))
