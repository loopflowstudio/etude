"""Announce a machine outbound until its operator stops the join process."""

import math
import platform
import signal
import socket
import sys
import time
from collections import Counter
from contextlib import ExitStack, suppress
from http.client import HTTPException
from select import select
from subprocess import SubprocessError
from types import FrameType
from urllib.parse import quote

from etude.deadline import call, limit_time, remaining
from etude.errors import LauncherError, sanitize
from etude.hardware import (
    GPU,
    Accelerator,
    Device,
    available_cpus,
    detect_accelerator,
    memory_bytes,
)
from etude.push import (
    MAX_MACHINE_REQUEST_BYTES,
    MachineAnnouncement,
    MachineGPU,
    MachineGrant,
    MachineHardware,
    ServerSigner,
    send_push,
)

_EXCHANGE_SECONDS = 5
_SHUTDOWN_SECONDS = 5
_PROBE_SECONDS = 5
_MAX_BACKOFF_SECONDS = 30


def _probe_hardware() -> MachineHardware:
    cpus = None
    memory = None
    accelerator = None
    with limit_time(_PROBE_SECONDS):
        with suppress(OSError, ValueError):
            cpus = available_cpus()
        with suppress(OSError, ValueError, SubprocessError):
            memory = memory_bytes(timeout=remaining())
        with suppress(OSError, ValueError, SubprocessError):
            accelerator = detect_accelerator(timeout=remaining())
    devices: Counter[GPU] = Counter()
    kind: Device | None = None
    if isinstance(accelerator, Accelerator):
        devices.update(accelerator.gpus)
        kind = accelerator.kind
    elif accelerator in ("no accelerator detected", "CUDA_VISIBLE_DEVICES hides GPUs"):
        kind = "cpu"
    return MachineHardware(
        cpus=cpus,
        memory_gb=memory / 1024**3 if memory and memory > 0 else None,
        accelerator=kind,
        gpus=tuple(
            MachineGPU(
                name=gpu.name,
                count=count,
                memory_gb=gpu.memory_mib / 1024 if gpu.memory_mib else None,
            )
            for gpu, count in devices.items()
        ),
        platform=platform.system() or None,
        arch=platform.machine() or None,
    )


def _announce(signer: ServerSigner, grant: MachineGrant, route: str, body: bytes) -> None:
    now = int(time.time())
    signed = grant.model_copy(update={"iat": now, "exp": now + 60}).sign(signer.key)
    with send_push(
        "PUT",
        origin=grant.origin,
        route=route,
        token=signed,
        body=body,
        headers={"Content-Type": "application/json"},
    ) as response:
        if response.status == 401:
            raise LauncherError(
                "HTTP 401. Check that the public key of ETUDE_SERVER_KEY is enrolled and not revoked"
            )
        if response.status != 200:
            raise LauncherError(f"HTTP {response.status} while announcing this machine")


def join_machine(*, name: str | None, labels: tuple[str, ...], heartbeat_seconds: float) -> None:
    """Heartbeat on the main thread and give a clean stop one bounded final announcement."""
    if not math.isfinite(heartbeat_seconds) or heartbeat_seconds <= 0:
        raise LauncherError("--heartbeat-seconds must be positive and finite")
    signer = ServerSigner.configured()
    if signer is None:
        raise LauncherError("set ETUDE_SERVER_URL and ETUDE_SERVER_KEY to join a machine")
    name = socket.gethostname() if name is None else name
    try:
        grant = MachineGrant(kid=signer.key.kid, origin=signer.origin, name=name, exp=0)
    except ValueError:
        raise LauncherError("--name must be 1-255 characters without '/' or controls") from None
    route = "/api/machines/" + quote(name, safe="")
    announcement = MachineAnnouncement(labels=labels, hardware=_probe_hardware())
    online = announcement.model_dump_json().encode()
    ended = announcement.model_copy(update={"ended": True}).model_dump_json().encode()
    if len(ended) > MAX_MACHINE_REQUEST_BYTES:
        raise LauncherError("machine announcement exceeds 64 KiB")

    failed = False

    def send(body: bytes) -> bool:
        nonlocal failed
        try:
            with limit_time(_EXCHANGE_SECONDS):
                call(lambda: _announce(signer, grant, route, body))
        except (OSError, HTTPException, LauncherError) as error:
            if not failed:
                # Protocol errors can quote a peer's raw response, so only report their type.
                detail = type(error).__name__ if isinstance(error, HTTPException) else str(error)
                print(
                    "Etude Server: " + sanitize(" ".join(detail.splitlines())),
                    file=sys.stderr,
                    flush=True,
                )
            failed = True
            return False
        failed = False
        return True

    with ExitStack() as scope:
        wake, notify = socket.socketpair()
        scope.enter_context(wake)
        scope.enter_context(notify)
        stopped_at: float | None = None

        def stop(signum: int, frame: FrameType | None) -> None:
            nonlocal stopped_at
            if stopped_at is None:
                stopped_at = time.monotonic()
                notify.send(b"\0")

        for sig in (signal.SIGINT, signal.SIGTERM):
            previous = signal.signal(sig, stop)
            scope.callback(signal.signal, sig, previous)

        backoff = 1
        announced = False
        while stopped_at is None:
            if send(online):
                if not announced:
                    print(f"server: {grant.origin}/machines", flush=True)
                    announced = True
                delay = heartbeat_seconds
                backoff = 1
            else:
                delay = backoff
                backoff = min(backoff * 2, _MAX_BACKOFF_SECONDS)
            select([wake], [], [], delay)

        # An in-flight heartbeat consumes the same allowance as the final writes.
        allowance = stopped_at + _SHUTDOWN_SECONDS - time.monotonic()
        if allowance > 0:
            with limit_time(allowance):
                send(ended)
