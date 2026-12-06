"""One Postgres cluster per test process, cloned per test from a migrated template.

`fresh_database()` returns the URL of an empty, fully migrated database. The
cluster starts on first use and stops when the process exits; cloning the
template costs tens of milliseconds where a new cluster costs seconds.
"""

import atexit
import subprocess
import tempfile
from importlib.metadata import distribution
from pathlib import Path
from urllib.parse import urlencode
from uuid import uuid4

import psycopg

from etude.server.schema import upgrade

_TEMPLATE = "etude_template"
_cluster: str | None = None


def _binaries() -> Path:
    # The test wheel supplies PostgreSQL locally even when the host has only libpq.
    return Path(str(distribution("pgserver").locate_file("pgserver/pginstall/bin")))


def _start() -> str:
    root = Path(tempfile.mkdtemp(prefix="etude-pg-", dir="/tmp"))
    data, binaries = str(root / "data"), _binaries()
    initdb = [str(binaries / "initdb"), "-D", data, "-U", "etude", "-A", "trust"]
    subprocess.run([*initdb, "--no-locale", "--encoding=UTF8"], check=True, capture_output=True)
    # A short, private socket path also fits Darwin's sockaddr_un; fsync is
    # pointless for a cluster that dies with the process.
    options = f"-k {root} -c listen_addresses='' -c fsync=off -c synchronous_commit=off"
    subprocess.run(
        [
            str(binaries / "pg_ctl"),
            "-D",
            data,
            "-l",
            str(root / "log"),
            "-o",
            options,
            "-w",
            "start",
        ],
        check=True,
        capture_output=True,
    )
    stop = [str(binaries / "pg_ctl"), "-D", data, "-m", "immediate", "-w", "stop"]
    atexit.register(lambda: subprocess.run(stop, capture_output=True))
    base = "postgresql://etude@/{}?" + urlencode({"host": str(root)})
    with psycopg.connect(base.format("postgres"), autocommit=True) as db:
        db.execute(f"CREATE DATABASE {_TEMPLATE}")
    upgrade(base.format(_TEMPLATE))
    return base


def fresh_database() -> str:
    """A new migrated database of its own in this process's shared cluster."""
    global _cluster
    if _cluster is None:
        _cluster = _start()
    name = "t" + uuid4().hex
    with psycopg.connect(_cluster.format("postgres"), autocommit=True) as db:
        db.execute(f"CREATE DATABASE {name} TEMPLATE {_TEMPLATE}")
    return _cluster.format(name)
