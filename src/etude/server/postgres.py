"""Resolve the server database, own local Postgres handles and enforce remote TLS."""

import atexit
import os
import signal
from collections.abc import Iterator
from contextlib import AbstractContextManager, ExitStack, contextmanager, nullcontext
from dataclasses import dataclass, field
from ipaddress import ip_address
from pathlib import Path
from shlex import quote
from subprocess import SubprocessError
from tempfile import TemporaryDirectory
from types import FrameType
from urllib.parse import urlencode

from psycopg import OperationalError, pq
from psycopg.conninfo import conninfo_to_dict, make_conninfo

from etude.cache import lock_file
from etude.errors import LauncherError
from etude.home import home

_DATABASE_HELP = (
    "set ETUDE_SERVER_DATABASE_URL, or run etude server upgrade to create a local database"
)


@dataclass(frozen=True)
class ServerDatabase:
    url: str = field(repr=False)
    path: Path | None = None
    created: bool = False

    @property
    def description(self) -> str:
        return f"local Postgres: {self.path}" if self.path is not None else "external Postgres"


def server_database(
    url: str | None, *, create: bool = False
) -> AbstractContextManager[ServerDatabase]:
    """Resolve the database. A local postmaster runs while the context is held."""
    url = url or os.environ.get("ETUDE_SERVER_DATABASE_URL")
    if url:
        return nullcontext(ServerDatabase(url))
    pgdata = (home() / "postgres").resolve()
    if not create and not pgdata.exists():
        raise LauncherError(_DATABASE_HELP)
    return _open_local_postgres(pgdata, create=create)


@contextmanager
def _open_local_postgres(pgdata: Path, *, create: bool) -> Iterator[ServerDatabase]:
    if os.name != "posix":
        raise LauncherError("set ETUDE_SERVER_DATABASE_URL to use Postgres on this platform")
    if os.geteuid() == 0:
        raise LauncherError(
            "run local Postgres as an unprivileged user, or set ETUDE_SERVER_DATABASE_URL"
        )

    # pgserver is optional on platforms without a bundled Unix Postgres.
    try:
        from pgserver.postgres_server import PostgresServer, get_server  # noqa: PLC0415
    except ModuleNotFoundError as error:
        if error.name != "pgserver":
            raise
        raise LauncherError(
            "local Postgres needs etude-sdk[server] with Python 3.12 on macOS or Linux x86_64, "
            "or set ETUDE_SERVER_DATABASE_URL"
        ) from None

    for path in (pgdata, PostgresServer.runtime_path):
        # pg_ctl passes the socket directory to the shell unquoted. Postgres
        # itself treats commas as separators between socket directories.
        if quote(str(path)) != str(path) or "," in str(path):
            raise LauncherError(
                f"local Postgres cannot use {path}: use a path without spaces or shell "
                "special characters, or set ETUDE_SERVER_DATABASE_URL"
            )

    active = False
    stopped: int | None = None

    def stop(signum: int, frame: FrameType | None) -> None:
        nonlocal stopped
        stopped = signum
        # Let pgserver finish registering or releasing its handle before unwinding.
        if active:
            raise SystemExit(128 + signum)

    stopping = [signal.SIGTERM, signal.SIGINT]
    if signal.getsignal(signal.SIGHUP) != signal.SIG_IGN:
        stopping.append(signal.SIGHUP)
    previous = {signum: signal.signal(signum, stop) for signum in stopping}
    try:
        with ExitStack() as cluster:
            created = False
            if create:
                pgdata.parent.mkdir(parents=True, exist_ok=True)
                # Only initialization needs a filesystem lock. Once Postgres is
                # running, the migration transaction owns schema serialization.
                with lock_file(pgdata.with_suffix(".lock")):
                    created = _initialize_postgres(pgdata)
            if not (pgdata / "PG_VERSION").is_file():
                raise LauncherError(f"{pgdata} is not an initialized Postgres database")

            postgres = get_server(pgdata, cleanup_mode="stop")

            def forget_closed_handle() -> None:
                # pgserver 0.1.4 caches a closed handle while another process
                # holds the database. Reusing it skips PID registration.
                if not postgres._count:
                    PostgresServer._instances.pop(pgdata, None)
                    atexit.unregister(postgres._cleanup)

            def drop_dead_handles() -> None:
                # pgserver 0.1.4 keeps the PID of a holder that died without
                # releasing, so no later release would ever stop Postgres.
                with PostgresServer._lock:
                    holders = postgres.global_process_id_list
                    for pid in holders.get():
                        if not _is_alive(pid):
                            holders.get_and_remove(pid)

            cluster.callback(forget_closed_handle)
            cluster.enter_context(postgres)
            cluster.callback(drop_dead_handles)
            info = postgres.get_postmaster_info()
            if info.socket_dir is None:
                raise LauncherError(f"local Postgres at {pgdata} requires a Unix socket")
            options = urlencode({"host": str(info.socket_dir), "port": info.port})
            try:
                active = True
                if stopped is not None:
                    raise SystemExit(128 + stopped)
                yield ServerDatabase(f"postgresql://postgres@/postgres?{options}", pgdata, created)
            finally:
                active = False
        if stopped is not None:
            raise SystemExit(128 + stopped)
    except SubprocessError:
        raise LauncherError(f"local Postgres failed at {pgdata}; check the Postgres log") from None
    finally:
        for signum, handler in previous.items():
            signal.signal(signum, handler)


def _is_alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        pass  # It exists under another user.
    return True


def _initialize_postgres(pgdata: Path) -> bool:
    """Publish a complete cluster once under the upgrade lock."""
    if pgdata.exists():
        return False
    # The optional pgserver package exports commands from its bundled binaries.
    from pgserver import initdb  # type: ignore[attr-defined]  # noqa: PLC0415

    # Long data paths put the Unix socket in the runtime directory.
    # Restrict the socket itself so either location is private.
    with TemporaryDirectory(dir=pgdata.parent, prefix=".postgres-") as staging:
        initdb(
            [
                "--auth=trust",
                "--encoding=UTF8",
                "-U",
                "postgres",
                "--set=unix_socket_permissions=0700",
            ],
            pgdata=Path(staging),
        )
        Path(staging).rename(pgdata)
    return True


def _local(host: str) -> bool:
    if not host or host.lower() == "localhost" or host.startswith(("/", "@")):
        return True
    try:
        return ip_address(host).is_loopback
    except ValueError:
        return False


def connection_string(url: str) -> str:
    if not url.startswith(("postgresql://", "postgres://")):
        raise ValueError("the Etude Server requires a PostgreSQL URL")
    try:
        options = conninfo_to_dict(url)
    except OperationalError:
        raise ValueError("invalid Etude Server PostgreSQL URL") from None

    # libpq can read multiple hosts, IP overrides and service files. Apply the
    # remote policy whenever a connection could use anything beyond local sockets.
    names = ("host", "hostaddr")
    hosts = [str(options.get(name) or os.getenv("PG" + name.upper(), "")) for name in names]
    service = options.get("service") or os.getenv("PGSERVICE")
    if not service and all(_local(host) for hostspec in hosts for host in hostspec.split(",")):
        return url
    if options.get("sslmode") != "verify-full":
        raise ValueError(
            "non-loopback Etude Server Postgres requires sslmode=verify-full in the database URL"
        )
    if pq.version() >= 120000:
        # GSS encryption otherwise takes priority over TLS even with verify-full.
        return make_conninfo(url, ssl_min_protocol_version="TLSv1.3", gssencmode="disable")
    return url
