"""A loopback Etude Server on its own Postgres database, and a host joined to one of its pools.

`live_server(url)` serves a migrated database on a free port. `served(...)` is
what CLI tests use: the server, `ETUDE_SERVER_URL`/`ETUDE_SERVER_KEY` set for
the CLI, and a pool whose one machine is a host joined from this computer,
driven by a background loop that runs one scheduler pass and one heartbeat at a
time, as `etude server provisioner` and `etude machine join` would.
"""

from __future__ import annotations

import os
import threading
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from subprocess import TimeoutExpired

import psycopg
import pytest

from etude import join
from etude.launch.executor import Executor, ProviderService
from etude.launch.provisioner.machines import OwnedMachine
from etude.launch.records import Pool
from etude.launch.scheduler.loop import Scheduler
from etude.launch.schemas import MachineHeartbeat, MachineReply
from etude.push import (
    IssuerKey,
    MachineGPU,
    MachineHardware,
    MachineJoinRequest,
    ServerSigner,
    post_machine_join,
    put_heartbeat,
)
from etude.server.control import PostgresLauncherStore
from etude.server.http import EtudeServer
from etude.server.journal import PostgresJournal
from etude.server.keys import (
    configured_encryption_keyring,
    create_join_token,
    create_key,
    generate_encryption_key,
    run_issuer,
)
from etude.server.store import ServerStore
from tests.postgres import fresh_database

KEY = IssuerKey.generate()
HARDWARE = MachineHardware(
    cpus=16, memory_gb=128, accelerator="metal", gpus=(MachineGPU(name="Apple M4 Max"),)
)


@contextmanager
def live_server(
    postgres: str,
    *,
    audience: str | None = None,
    port: int = 0,
    request_timeout: float = 10,
    request_limit: int = 8,
) -> Iterator[str]:
    """A loopback server accepting grants from issuer keys, such as `KEY`."""
    with (
        ServerStore.open(postgres) as store,
        EtudeServer(
            ("127.0.0.1", port),
            store,
            audience,
            request_timeout=request_timeout,
            request_limit=request_limit,
        ) as server,
    ):
        worker = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01})
        worker.start()
        try:
            yield f"http://127.0.0.1:{server.server_port}"
        finally:
            server.shutdown()
            worker.join()


@contextmanager
def operating(postgres: str, monkeypatch: pytest.MonkeyPatch) -> Iterator[str]:
    """Serve an existing migrated database, such as a bench's, to the CLI as `KEY`'s owner."""
    if not os.environ.get("ETUDE_SERVER_ENCRYPTION_KEY"):
        monkeypatch.setenv("ETUDE_SERVER_ENCRYPTION_KEY", generate_encryption_key())
    create_key(postgres, KEY, owner="fixture")
    with live_server(postgres) as url:
        monkeypatch.setenv("ETUDE_SERVER_URL", url)
        monkeypatch.setenv("ETUDE_SERVER_KEY", KEY.text())
        yield url


def pool_scheduler(
    db: psycopg.Connection, url: str, *, sleep: Callable[[float], None] = time.sleep
) -> Scheduler:
    """The provisioner's scheduler for joined machines, without any rental provider."""
    keyring = configured_encryption_keyring(None)
    journal = PostgresJournal(db, lambda: keyring)
    return Scheduler(
        PostgresLauncherStore(db, owner="fixture"),
        {
            "joined": ProviderService(
                lambda machine: Executor(OwnedMachine(), journal, journal), startup_seconds=0
            )
        },
        sleep=sleep,
        sign_run=lambda run: ServerSigner(url, run_issuer(db, keyring, str(run.uid))),
    )


@dataclass
class JoinedHost:
    """A host joined with a one-time token, reporting through `heartbeat()`."""

    host: join._Host
    name: str
    signer: ServerSigner  # the host's own machine credential

    def heartbeat(self) -> None:
        sent = MachineHeartbeat(hardware=HARDWARE, sessions=self.host.reports())
        reply = put_heartbeat(self.signer, self.name, sent.model_dump_json().encode(), seconds=5)
        self.host.apply(MachineReply.model_validate_json(reply))

    def close(self) -> None:
        """Test workers must stop even when an assertion fails or a session stays open."""
        children = list(self.host._children.values())
        for child in children:
            child.terminate()
        for child in children:
            try:
                child.wait(timeout=5)
            except TimeoutExpired:
                child.kill()
                child.wait()


def join_host(postgres: str, url: str, pool: str, root: Path) -> JoinedHost:
    token = create_join_token(
        postgres, owner="fixture", machine_name=f"{pool}-host", pool=pool, hours=1
    )
    member = post_machine_join(url, token, MachineJoinRequest(name="ignored"), seconds=5)
    signer = ServerSigner(url, IssuerKey.parse(member.key))
    joined = JoinedHost(join._Host(signer, member.name, root), member.name, signer)
    joined.heartbeat()
    return joined


@contextmanager
def joined_scheduler(postgres: str, url: str, root: Path) -> Iterator[tuple[Scheduler, JoinedHost]]:
    """Drive a host on the caller's server, one heartbeat per scheduler wait pass."""
    with psycopg.connect(postgres, autocommit=True) as db:

        def pulse(seconds: float) -> None:
            time.sleep(seconds)
            host.heartbeat()

        scheduler = pool_scheduler(db, url, sleep=pulse)
        scheduler.add_pool(Pool(name="local"))
        scheduler.set_default("local")
        host = join_host(postgres, url, "local", root)
        try:
            yield scheduler, host
        finally:
            host.close()


@dataclass
class Served:
    """A running server, its database and the scheduler tests read and steer runs through."""

    url: str
    postgres: str
    scheduler: Scheduler


@contextmanager
def served(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    *,
    postgres: str | None = None,
    pool: str = "local",
    slots: int = 1,
) -> Iterator[Served]:
    """An Etude Server with pool `pool` served by one host on this computer, kept moving.

    `postgres` names a migrated database that already accepts `KEY`; by default
    the server gets a fresh one.
    """
    if postgres is None:
        postgres = fresh_database()
        server = operating(postgres, monkeypatch)
    else:
        server = live_server(postgres)
    with (
        server as url,
        psycopg.connect(postgres, autocommit=True) as db,
        psycopg.connect(postgres, autocommit=True) as loop_db,
    ):
        scheduler = pool_scheduler(db, url)
        scheduler.add_pool(Pool(name=pool, slots=slots))
        scheduler.set_default(pool)
        host = join_host(postgres, url, pool, tmp_path / "machine")
        # The joined host strips these before running work.
        monkeypatch.setenv("ETUDE_SERVER_URL", url)
        monkeypatch.setenv("ETUDE_SERVER_KEY", KEY.text())
        with _moving(pool_scheduler(loop_db, url), host):
            yield Served(url, postgres, scheduler)


@contextmanager
def _moving(scheduler: Scheduler, host: JoinedHost) -> Iterator[None]:
    stop = threading.Event()
    failures: list[BaseException] = []

    def step(action: Callable[[], None]) -> None:
        try:
            action()
        except BaseException as error:  # reported when the test leaves the server
            failures.append(error)
            stop.set()

    def loop() -> None:
        while not stop.is_set():
            step(scheduler.tick)
            step(host.heartbeat)
            stop.wait(0.05)

    thread = threading.Thread(target=loop, name="served-pool")
    thread.start()
    try:
        yield
    finally:
        stop.set()
        thread.join()
        host.close()
    if failures:
        raise failures[0]
