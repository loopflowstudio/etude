"""Run the shared launcher scheduler on Postgres with the cloud credentials."""

from collections.abc import Callable, Sequence
from contextlib import closing
from datetime import UTC, datetime
from time import sleep

import psycopg

from etude.launch.client import rental_services
from etude.launch.provisioner.providers.colab.machines import ColabKernels
from etude.launch.records import OnDemand, Stale
from etude.launch.scheduler.loop import Pacer, Scheduler
from etude.push import ServerSigner, configured_origin
from etude.records import RunRecord
from etude.s3 import AlreadyThere, Bucket, open_bucket
from etude.server.control import PostgresLauncherStore
from etude.server.keys import configured_encryption_keyring, run_issuer
from etude.server.postgres import connection_string, server_database
from etude.server.secrets import read_secret
from etude.transport import attribute, observe


def _stage(
    store: PostgresLauncherStore,
    supply: OnDemand,
    runs: Sequence[RunRecord],
    clock: Callable[[], datetime],
) -> None:
    if not any(run.launch.spec.repo is not None for run in runs):
        return
    assert supply.storage is not None
    storage = store.storage(supply.storage)
    bucket: Bucket | None = None
    for run in runs:
        if run.launch.spec.repo is None:
            continue
        archive = store.source_archive(run.id)
        key = storage.source_key(archive.sha256)
        body = store.pending_source_archive(archive.sha256, storage.name, key)
        if body is None:
            continue
        if bucket is None:
            bucket = open_bucket(
                storage.bucket, storage.provider, region=storage.region, read=read_secret
            )
        with attribute(run=run.id, purpose="source"):
            try:
                bucket.put(key, body, once=True)
            except AlreadyThere:
                pass  # The immutable object may have arrived before a lost reply.
        if not store.record_source_upload(archive.sha256, storage, key, clock()):
            raise Stale(f"storage {storage.name!r} changed during source upload")


def _now() -> datetime:
    return datetime.now(UTC)


def run_provisioner(
    database_url: str | None = None,
    *,
    poll_seconds: float = 5,
    once: bool = False,
    clock: Callable[[], datetime] = _now,
) -> None:
    """Advance rentals and retain each completed pass, without binding a socket."""
    pacer = Pacer(poll_seconds)
    origin = configured_origin()
    keyring = configured_encryption_keyring(database_url) if origin is not None else None
    with (
        server_database(database_url) as database,
        psycopg.connect(connection_string(database.url), autocommit=True) as db,
        closing(ColabKernels()) as kernels,
    ):
        store = PostgresLauncherStore(db, clock=clock)

        def sign_run(run: RunRecord) -> ServerSigner | None:
            if origin is None:
                return None
            assert keyring is not None and run.uid is not None
            return ServerSigner(origin, run_issuer(db, keyring, run.uid))

        scheduler = Scheduler(
            store,
            rental_services(store, read=read_secret, colab_kernels=kernels),
            clock=clock,
            sign_run=sign_run,
            stage_sources=lambda supply, runs: _stage(store, supply, runs, clock),
            source_archive=store.source_archive,
            retain_clients=False,
        )
        billed_at = None
        while True:
            with observe(store.retain_transfer_json):
                scheduler.tick()
                scheduler.refresh_offers(store.offers_due, store.record_ondemand_offer)
                scheduler.bill()
                at = clock()
                hour = at.astimezone(UTC).replace(minute=0, second=0, microsecond=0)
                if billed_at != hour:
                    store.record_active_billing(at)
                    billed_at = hour
            store.record_provisioner_pass(clock(), scheduler.placement_waits())
            if once:
                return
            sleep(pacer.delay(None))
