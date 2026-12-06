"""Bootstrap one local server and keep its database alive while its children run.

`up` owns files under server/, never the machine membership. The web server,
provisioner and optional joined host run their ordinary CLI commands.
"""

import os
import re
import signal
import stat
import sys
from contextlib import ExitStack, suppress
from dataclasses import dataclass
from errno import ELOOP
from getpass import getuser
from math import isfinite
from pathlib import Path
from selectors import EVENT_READ, DefaultSelector
from shlex import quote
from subprocess import DEVNULL, PIPE, Popen
from tempfile import NamedTemporaryFile
from time import monotonic
from types import FrameType
from typing import cast
from urllib.parse import urlsplit

from psycopg import Connection, OperationalError, connect
from psycopg.rows import TupleRow
from pydantic import TypeAdapter

from etude.cache import lock_file
from etude.errors import LauncherError, display_path
from etude.home import home
from etude.identity import machine_name
from etude.join import Membership
from etude.launch.logging import Console
from etude.launch.records import Pool, Target
from etude.launch.storage.files import write
from etude.push import IssuerKey, ServerOrigin, configured_origin
from etude.server.control import PostgresLauncherStore
from etude.server.http import listen_origin
from etude.server.keys import (
    EncryptionKeyring,
    Issuer,
    IssuerKeys,
    create_join_token,
    generate_encryption_key,
    has_encrypted_state,
    insert_issuer,
    read_issuers,
)
from etude.server.postgres import connection_string, server_database
from etude.server.schema import upgrade

_POOL = "local"
_WEB_READY = re.compile(rb"(http://\S+)/  \(")
_MACHINE_READY = re.compile(rb"server: ")


def _check_private(path: Path, info: os.stat_result) -> None:
    shown = display_path(path)
    if info.st_uid != os.geteuid():
        raise LauncherError(f"{shown} must be owned by the current user")
    if info.st_mode & 0o077:
        mode = "700" if stat.S_ISDIR(info.st_mode) else "600"
        raise LauncherError(f"{shown} must be private", fix=f"chmod {mode} {quote(str(shown))}")


def _lock_directory(directory: Path, scope: ExitStack) -> None:
    with suppress(FileExistsError):
        directory.mkdir(mode=0o700, parents=True)
    info = directory.lstat()
    if not stat.S_ISDIR(info.st_mode):
        raise LauncherError(
            f"{display_path(directory.parent)}/server must be a directory, not a link"
        )
    _check_private(directory, info)
    try:
        scope.enter_context(lock_file(directory / "up.lock", wait=False))
    except BlockingIOError:
        raise LauncherError(
            f"etude server up is already running for {display_path(directory.parent)}"
        ) from None


def _read_key(path: Path) -> str | None:
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    except FileNotFoundError:
        return None
    except OSError as error:
        if error.errno == ELOOP:
            raise LauncherError(f"{path.name} must be a regular key file, not a link") from None
        raise
    with os.fdopen(fd, encoding="ascii") as stream:
        info = os.fstat(stream.fileno())
        if not stat.S_ISREG(info.st_mode):
            raise LauncherError(f"{display_path(path)} must be a regular key file")
        _check_private(path, info)
        try:
            return stream.read().strip()
        except UnicodeError:
            raise LauncherError(f"invalid key file at {display_path(path)}") from None


def _admin_key(
    db: Connection[TupleRow], path: Path, owner: str, keyring: EncryptionKeyring, keys: IssuerKeys
) -> None:
    """Ensure `path` holds an active admin key of this database."""
    text = _read_key(path)
    if text is not None:
        shown = display_path(path)
        refusal = LauncherError(
            f"{shown} is not an active admin key in this database",
            fix=f"remove {shown} to create a new admin key",
        )
        try:
            key = IssuerKey.parse(text)
        except ValueError:
            raise refusal from None
        issuer = keys.authenticate(key)
        if issuer and issuer.role == "admin":
            return
        if keys.active or keys.revoked:
            raise refusal
        insert_issuer(db, Issuer(key=key, owner=owner, role="admin", machine_name=None), keyring)
        return

    key = IssuerKey.generate()
    # Confirm the private file can be written before inserting its issuer. Never
    # publish an admin key whose transaction did not commit.
    with NamedTemporaryFile(dir=path.parent, prefix=".admin-", delete_on_close=False) as staged:
        staged.write((key.text() + "\n").encode())
        staged.close()
        insert_issuer(db, Issuer(key=key, owner=owner, role="admin", machine_name=None), keyring)
        db.commit()
        Path(staged.name).replace(path)


def _read_membership(listen: str) -> Membership | None:
    membership = Membership.read(home() / "machine.json")
    if membership is not None and membership.origin != listen:
        # Shared error sanitizing redacts URLs, and the fix needs this address.
        joined = urlsplit(membership.origin).netloc
        raise LauncherError(
            f"this host is joined to {joined} as {membership.name}; "
            "--join would replace that membership",
            fix="reuse the original --host and --port, run without --join, or use another ETUDE_HOME",
        )
    return membership


def _join_environment(
    url: str,
    origin: str,
    name: str,
    owner: str,
    membership: Membership | None,
    keys: IssuerKeys,
) -> dict[str, str]:
    joined = False
    if membership is not None:
        key = IssuerKey.parse(membership.key)
        issuer = keys.authenticate(key)
        joined = bool(issuer and issuer.role == "machine" and issuer.machine_name == name)
        if not joined and (key.kid in keys.active or key.kid in keys.revoked):
            raise LauncherError(
                "machine.json does not hold an active key for this machine",
                fix="run without --join, or rejoin explicitly with a fresh token",
            )
    with connect(connection_string(url)) as db:
        store = PostgresLauncherStore(db)
        store.add_pool(Pool(name=_POOL, slots=1), if_absent=True)
        store.set_default_target(Target(pool=_POOL), if_unset=True)
    env = {"ETUDE_SERVER_URL": origin, "ETUDE_MACHINE": name}
    if not joined:
        env["ETUDE_JOIN_TOKEN"] = create_join_token(
            url, owner=owner, machine_name=name, pool=_POOL, hours=1
        )
    return env


@dataclass
class _Child:
    name: str
    process: Popen[bytes]
    ready: re.Match[bytes] | None = None

    def signal(self, signum: signal.Signals) -> None:
        with suppress(ProcessLookupError):
            os.killpg(self.process.pid, signum)


class _Output:
    def __init__(self, child: _Child, ready: re.Pattern[bytes] | None) -> None:
        self._child = child
        self._ready = ready
        self._pending = b""
        self._console = Console(child.name, retain=self._print)

    def _print(self, line: str) -> None:
        with suppress(OSError):
            print(f"[{self._child.name}] {line}", file=sys.stderr, flush=True)

    def write(self, data: bytes) -> None:
        final = not data
        # Only stdout announces readiness. The banner restates that line, so
        # read it before Console redacts its URL and do not forward it.
        if self._ready is not None:
            *lines, self._pending = (self._pending + data).split(b"\n")
            kept = []
            for line in lines:
                if self._ready is not None and (match := self._ready.match(line)):
                    self._child.ready = match
                    self._ready = None
                else:
                    kept.append(line + b"\n")
            if self._ready is None or final:
                kept.append(self._pending)
                self._pending = b""
            elif len(self._pending) > 4096:
                kept.append(self._pending)
                self._pending = b" "  # The tail of an oversized line is not a marker.
            data = b"".join(kept)
        if data or final:
            self._console.write(data, final=final)


class _Supervisor:
    def __init__(self, scope: ExitStack, shutdown_seconds: float) -> None:
        self._pipes = scope.enter_context(ExitStack())
        self._io = scope.enter_context(DefaultSelector())
        self.children: dict[str, _Child] = {}
        self.stops = 0
        self._environment = os.environ.copy()
        for credential in (
            "ETUDE_SERVER_KEY",
            "ETUDE_JOIN_TOKEN",
            "ETUDE_SERVER_DATABASE_URL",
            "ETUDE_SERVER_ENCRYPTION_KEY",
        ):
            self._environment.pop(credential, None)
        stopping = [signal.SIGINT, signal.SIGTERM]
        # Children run in their own sessions, so a closed terminal reaches only
        # this process. Under nohup the hangup stays ignored.
        if signal.getsignal(signal.SIGHUP) != signal.SIG_IGN:
            stopping.append(signal.SIGHUP)
        for signum in stopping:
            previous = signal.signal(signum, self._stop)
            scope.callback(signal.signal, signum, previous)
        # Reap while the signal handlers, selector and all later-opened pipes are live.
        scope.callback(self._shutdown, shutdown_seconds)

    def _stop(self, signum: int, frame: FrameType | None) -> None:
        # `uv run` forwards a SIGTERM or SIGHUP its process group already got, so
        # one request can arrive twice. Only another interrupt forces the stop.
        self.stops = self.stops + 1 if signum == signal.SIGINT else max(self.stops, 1)

    def start(
        self,
        name: str,
        args: list[str],
        env: dict[str, str],
        *,
        ready: re.Pattern[bytes] | None = None,
    ) -> _Child:
        child = _Child(
            name,
            Popen(
                # -P keeps modules in the caller's directory away from server credentials.
                [sys.executable, "-P", "-m", "etude", *args],
                env=self._environment | env,
                stdin=DEVNULL,
                stdout=PIPE,
                stderr=PIPE,
                start_new_session=True,
            ),
        )
        self.children[name] = child
        for stream, marker in ((child.process.stdout, ready), (child.process.stderr, None)):
            assert stream is not None
            self._pipes.enter_context(stream)
            self._io.register(stream, EVENT_READ, _Output(child, marker))
        return child

    def _collect(self, seconds: float) -> None:
        for key, _ in self._io.select(seconds):
            data = os.read(key.fd, 65536)
            if not data:
                self._io.unregister(key.fileobj)
            # Every registration owns one pipe and its output decoder.
            cast(_Output, key.data).write(data)

    def _check(self) -> None:
        for child in self.children.values():
            if (status := child.process.poll()) is not None:
                self._collect(0)
                raise LauncherError(f"{child.name} exited unexpectedly (status {status})")

    def ready(self, child: _Child, deadline: float) -> re.Match[bytes] | None:
        while not self.stops:
            self._check()
            if child.ready is not None:
                return child.ready
            left = deadline - monotonic()
            if left <= 0:
                raise LauncherError(f"timed out waiting for {child.name} to start")
            self._collect(min(left, 0.1))
        return None

    def watch(self) -> None:
        while not self.stops:
            self._check()
            self._collect(0.1)

    def _wait(self, children: list[_Child], deadline: float) -> None:
        while self.stops < 2 and any(child.process.poll() is None for child in children):
            left = deadline - monotonic()
            if left <= 0:
                break
            self._collect(min(left, 0.1))
        for child in children:
            if child.process.poll() is None:
                child.signal(signal.SIGKILL)
                with suppress(OSError):
                    print(
                        f"[{child.name}] graceful shutdown interrupted; sent SIGKILL",
                        file=sys.stderr,
                    )
            child.process.wait()

    def _shutdown(self, seconds: float) -> None:
        start = monotonic()
        if (machine := self.children.pop("machine", None)) is not None:
            machine.signal(signal.SIGTERM)
            self._wait([machine], start + min(6, seconds))
        servers = list(self.children.values())
        for child in servers:
            child.signal(signal.SIGINT if child.name == "provisioner" else signal.SIGTERM)
        self._wait(servers, start + seconds)
        # Only our children own these pipes. Drain their final diagnostics.
        while self._io.get_map() and self._io.select(0):
            self._collect(0)


def up(
    database_url: str | None,
    *,
    host: str,
    port: int,
    owner: str | None,
    poll_seconds: float,
    join: bool,
    startup_seconds: float,
    shutdown_seconds: float,
) -> None:
    """Migrate a server, supervise its children and print the admin's client exports."""
    for flag, seconds in (
        ("poll", poll_seconds),
        ("startup", startup_seconds),
        ("shutdown", shutdown_seconds),
    ):
        if not isfinite(seconds) or seconds <= 0:
            raise LauncherError(f"--{flag}-seconds must be positive and finite")
    who = getuser() if owner is None else owner
    if not who:
        raise LauncherError("name the key's owner")
    public_origin = configured_origin()
    listen = listen_origin(host, port)
    if join and public_origin is not None and public_origin != listen:
        raise LauncherError(
            "--join sends its token only to this web listener",
            fix="unset ETUDE_SERVER_URL for --join, or enroll machines separately",
        )
    directory = home() / "server"
    try:
        with ExitStack() as scope:
            _lock_directory(directory, scope)
            membership = _read_membership(listen) if join else None
            encryption_path = directory / "encryption.key"
            setting = os.environ.get("ETUDE_SERVER_ENCRYPTION_KEY")
            if setting is None:
                setting = _read_key(encryption_path)
            generated = setting is None
            if setting is None:
                setting = generate_encryption_key()
            try:
                keyring = EncryptionKeyring(setting)
            except ValueError:
                raise LauncherError(
                    "invalid encryption keyring; check ETUDE_SERVER_ENCRYPTION_KEY and encryption.key"
                ) from None

            database = scope.enter_context(server_database(database_url, create=True))
            processes = _Supervisor(scope, shutdown_seconds)
            upgrade(database.url)
            with connect(connection_string(database.url)) as db:
                # Homes sharing a database take turns choosing its first keys.
                db.execute("SELECT pg_advisory_xact_lock(hashtext('etude:bootstrap'))")
                if generated:
                    if has_encrypted_state(db):
                        raise LauncherError(
                            "set ETUDE_SERVER_ENCRYPTION_KEY to this server's existing keyring"
                        )
                    write(encryption_path, setting + "\n")
                keys = read_issuers(db, keyring)
                admin_path = (directory / "admin.key").absolute()
                _admin_key(db, admin_path, who, keyring, keys)
            if processes.stops:
                return
            server_env = {
                "ETUDE_SERVER_DATABASE_URL": database.url,
                "ETUDE_SERVER_ENCRYPTION_KEY": setting,
            }
            deadline = monotonic() + startup_seconds
            web = processes.start(
                "web",
                ["server", "run", "--host", host, "--port", str(port)],
                server_env,
                ready=_WEB_READY,
            )
            if (ready := processes.ready(web, deadline)) is None:
                return
            listen = ready[1].decode()
            origin = public_origin or TypeAdapter(ServerOrigin).validate_python(listen)
            processes.start(
                "provisioner",
                ["server", "provisioner", "--poll-seconds", str(poll_seconds)],
                server_env | {"ETUDE_SERVER_URL": origin},
            )
            children = "web, provisioner"
            if join:
                name = membership.name if membership is not None else machine_name()
                env = _join_environment(database.url, origin, name, who, membership, keys)
                if processes.stops:
                    return
                machine = processes.start("machine", ["machine", "join"], env, ready=_MACHINE_READY)
                if processes.ready(machine, deadline) is None:
                    return
                children += f", machine ({name}, pool {_POOL})"
            print(
                f"server: {listen}/  ({database.description})",
                f"keys: {display_path(directory)}",
                f"processes: {children}  (Ctrl-C to stop)",
                f"export ETUDE_SERVER_URL={quote(origin)}",
                # Read in the client's shell, so the key stays out of terminals and logs.
                f'export ETUDE_SERVER_KEY="$(cat {quote(str(admin_path))})"',
                sep="\n",
                flush=True,
            )
            processes.watch()
    except OperationalError:
        raise LauncherError(
            "could not connect to Etude Server Postgres; check the database URL and server log"
        ) from None
