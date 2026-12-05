"""Standard-library rental bootstrap and independent deadline guardian.

RunPod/Vast supply self-scoped deletion, budget facts and SSH startup; Lium uses
a local watchdog and leaves deletion to provider timers and the server.
run() dispatches commands; boot() owns installation, console publication and cleanup.
"""

from __future__ import annotations

import hashlib
import io
import os
import shutil
import subprocess
import sys
import tarfile
import time
from collections.abc import Callable
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from typing import Protocol

from etude.deadline import call, limit_time
from etude.errors import explain
from etude.launch.environment import install, startup_timeout
from etude.launch.errors import ProviderUnavailable
from etude.launch.logging import CLOSED, Console, log_to, publish, start_publication, write_log
from etude.transport import attribute, send_http


class Guardian(Protocol):
    def budget_deadline(self, machine: str, max_usd: Decimal) -> datetime | None: ...
    def delete_self(self, machine: str) -> None: ...


def _now() -> datetime:
    return datetime.now(UTC)


def guard(
    api: Guardian,
    machine: str,
    deadline: datetime,
    max_usd: Decimal,
    sleep: Callable[[float], None] = time.sleep,
    now: Callable[[], datetime] = _now,
    monotonic: Callable[[], float] = time.monotonic,
) -> None:
    """Wait for the deadline, then retry the provider's deletion or local stop action."""
    latest = monotonic() + max(0.0, (deadline - now()).total_seconds())
    try:
        left = (deadline - now()).total_seconds()
        if left > 0:
            with limit_time(left):
                paid_until = call(lambda: api.budget_deadline(machine, max_usd))
            if paid_until is not None:
                deadline = min(deadline, paid_until)
    except (ProviderUnavailable, ValueError, TimeoutError):
        pass  # the deadline it was given still stands
    # A clock set backwards must not buy time: stop on whichever measure runs out first.
    latest = min(latest, monotonic() + max(0.0, (deadline - now()).total_seconds()))
    while now() < deadline and monotonic() < latest:
        sleep(min(1.0, max(0.0, latest - monotonic())))
    while True:
        try:
            api.delete_self(machine)
            return
        except (ProviderUnavailable, ValueError, TimeoutError):
            sleep(2.0)


# Same pinned Linux x86_64 uv artifact used by the former private image.
GUARDIAN_MARKER = Path("/run/etude/guardian-started")
UV_URL = (
    "https://github.com/astral-sh/uv/releases/download/0.8.22/uv-x86_64-unknown-linux-gnu.tar.gz"
)
UV_SHA256 = "741ff1f5742c5a4a25d2f829e8395355e43f7a5ae2ebc6368e9ae2df0efb69cf"


def _download(url: str, *, redirect: bool = False) -> bytes:
    with limit_time(startup_timeout()), attribute(purpose="runtime"):
        reply = send_http("GET", url, None, {}, redirect=redirect)
        if reply.status != 200:
            raise OSError(f"runtime download status {reply.status}")
        return reply.body


def ensure_uv() -> None:
    """Supply uv when a stock image has only Python; verify before extraction."""
    if shutil.which("uv") is not None:
        return
    # GitHub serves this public release asset from a redirected download URL.
    code = _download(UV_URL, redirect=True)
    if hashlib.sha256(code).hexdigest() != UV_SHA256:
        raise ValueError("uv download checksum does not match")
    with tarfile.open(fileobj=io.BytesIO(code), mode="r:gz") as archive:
        member = archive.extractfile("uv-x86_64-unknown-linux-gnu/uv")
        if member is None:
            raise ValueError("uv archive contains no executable")
        path = Path("/usr/local/bin/uv")
        path.write_bytes(member.read())
        path.chmod(0o755)


def run(
    command: str,
    *,
    api: Guardian,
    machine: str,
    module: str,
    start_ssh: Callable[[], None],
) -> int:
    """Run the instance's boot, guard or delete command with self-scoped credentials."""

    def delete_self() -> None:
        while True:
            try:
                api.delete_self(machine)
                return
            except (ProviderUnavailable, TimeoutError):
                time.sleep(2.0)

    if command == "boot":
        return boot(module, delete_self, start_ssh)
    if command == "delete":
        delete_self()
    elif command == "guard":
        deadline = datetime.fromisoformat(os.environ["ETUDE_DEADLINE"])
        cap = Decimal(os.environ["ETUDE_MAX_USD"])
        GUARDIAN_MARKER.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        GUARDIAN_MARKER.write_text(datetime.now(UTC).isoformat())
        guard(api, machine, deadline, cap)
    else:
        raise ValueError("expected guard, boot or delete")
    return 0


def boot(
    module: str,
    delete_self: Callable[[], None] | None,
    start_ssh: Callable[[], None] | None,
) -> int:
    # Start with no boot capabilities in the environment inherited by SSH and uv.
    guardian_keys = {
        name: os.environ.pop(name)
        for name in ("RUNPOD_API_KEY", "CONTAINER_API_KEY")
        if name in os.environ
    }
    package_url = os.environ.pop("ETUDE_PACKAGE_URL", None)
    log_url = os.environ.pop("ETUDE_BOOTSTRAP_LOG_URL", "")
    join_token = os.environ.pop("ETUDE_JOIN_TOKEN", "")
    join_origin = os.environ.pop("ETUDE_SERVER_URL", "")
    os.environ.pop("ETUDE_SERVER_KEY", None)
    guardian_env = {
        **os.environ,
        **guardian_keys,
        "PYTHONPATH": str(Path(__file__).resolve().parents[4]),
    }
    marker = GUARDIAN_MARKER
    marker.unlink(missing_ok=True)
    log = (
        GUARDIAN_MARKER.parent
        / "sessions"
        / os.environ.get("ETUDE_SESSION", "bootstrap")
        / "bootstrap.log"
    )
    publishing = start_publication(log, log_url)
    with log_to(log):
        collected = True
        try:
            # The guardian's readiness handshake precedes every download/install.
            timer = subprocess.Popen([sys.executable, "-m", module, "guard"], env=guardian_env)
            seconds = startup_timeout()
            latest = None if seconds is None else time.monotonic() + seconds
            while not marker.exists():
                if timer.poll() is not None or (latest is not None and time.monotonic() >= latest):
                    raise RuntimeError("guardian did not start; refusing client installation")
                time.sleep(0.05)
            write_log("guardian", "ready; independent deadline active")
            write_log("image", os.environ.get("ETUDE_IMAGE", "image metadata unavailable"))
            startup_timeout()
            if start_ssh is not None:
                start_ssh()
            write_log("package download", "ensuring uv")
            ensure_uv()
            write_log("package download", "fetching client")
            if package_url is None:
                raise KeyError("ETUDE_PACKAGE_URL")
            code = _download(package_url)
            if hashlib.sha256(code).hexdigest() != os.environ["ETUDE_PACKAGE_SHA256"]:
                raise ValueError("client package digest does not match")
            root = install(code)
            python = str(root / ".venv/bin/python")
            write_log("worker entry", "starting installed client")
            # Keep this producer open across spawn, imports and courier exit.
            # The child leaves deletion to us so its final stderr is collected first.
            with subprocess.Popen(
                [python, "-m", "etude", "machine", "join", "--ephemeral"],
                env={
                    **{
                        key: value
                        for key, value in os.environ.items()
                        if key not in {"PYTHONPATH", "ETUDE_LOG_PATH"}
                    },
                    "ETUDE_SERVER_URL": join_origin,
                    "ETUDE_JOIN_TOKEN": join_token,
                },
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                bufsize=0,
            ) as worker:
                collected = False
                assert worker.stdout is not None
                console = Console("worker console")
                while body := worker.stdout.read(65536):
                    console.write(body)
                console.write(b"", final=True)
                status = worker.wait()
                collected = True
            write_log("worker exit", f"exit status {status}")
            return status
        except Exception as error:
            write_log("bootstrap", explain(error))
            write_log("bootstrap exit", "exit status 1")
            return 1
        finally:
            write_log(
                "cleanup",
                "requesting machine deletion"
                if delete_self is not None
                else "provider timer and server own machine deletion",
            )
            if collected:
                write_log("bootstrap", CLOSED)
            publishing.set()
            # Publication inherits the explicit log/rental allowance.
            try:
                publish(log, log_url)
            finally:
                if delete_self is not None:
                    delete_self()
