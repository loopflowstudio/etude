"""Enroll an owned host, retain its membership and send machine heartbeats."""

from __future__ import annotations

import platform
import signal
import socket
import sys
import time
from collections import Counter
from contextlib import ExitStack, suppress
from pathlib import Path
from select import select
from subprocess import SubprocessError
from tempfile import NamedTemporaryFile
from types import FrameType
from typing import Self

from pydantic import ValidationError

from etude.deadline import limit_time, remaining
from etude.errors import EtudeError, LauncherError, sanitize
from etude.hardware import (
    Accelerator,
    Device,
    available_cpus,
    detect_accelerator,
    memory_bytes,
    sample_telemetry,
)
from etude.home import home
from etude.identity import machine_name
from etude.push import (
    IssuerKey,
    KeyRefused,
    MachineCredential,
    MachineGPU,
    MachineHardware,
    MachineHeartbeat,
    MachineJoinRequest,
    ServerOrigin,
    ServerSigner,
    Telemetry,
    configured_origin,
    post_machine_join,
    put_heartbeat,
)

_EXCHANGE_SECONDS = 5
_SHUTDOWN_SECONDS = 5
_PROBE_SECONDS = 5
_HEARTBEAT_SECONDS = 30


class Membership(MachineCredential):
    """The identity and heartbeat credential assigned to this host."""

    origin: ServerOrigin

    @classmethod
    def read(cls, path: Path) -> Self | None:
        try:
            return cls.model_validate_json(path.read_bytes())
        except FileNotFoundError:
            return None
        except ValidationError:
            raise LauncherError(
                f"invalid machine membership at {path}", fix="join again with a fresh --token"
            ) from None

    def signer(self) -> ServerSigner:
        return ServerSigner(self.origin, IssuerKey.parse(self.key))


def _enroll(path: Path, token: str, name: str | None) -> Membership:
    origin = configured_origin()
    if origin is None:
        raise LauncherError("set ETUDE_SERVER_URL to exchange a join token")
    try:
        request = MachineJoinRequest(name=machine_name(name))
    except ValidationError:
        raise LauncherError(
            "machine name must be 1-255 characters without '/' or controls"
        ) from None
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    # Open a private file before spending the token. Replace the prior record only on success.
    with NamedTemporaryFile(dir=path.parent, prefix=".machine-", delete_on_close=False) as staged:
        try:
            response = post_machine_join(origin, token, request, seconds=_EXCHANGE_SECONDS)
        except EtudeError as error:
            if error.code != "join_token_used":
                raise
            prior = None
            with suppress(OSError, LauncherError):
                prior = Membership.read(path)
            if prior is None or prior.origin != origin:
                raise
            raise EtudeError(
                error.code,
                error.status,
                detail=f"this host is already joined as {prior.name}",
                fix="run etude machine join without --token",
            ) from None
        membership = Membership(origin=origin, name=response.name, key=response.key)
        staged.write(membership.model_dump_json().encode())
        staged.close()
        Path(staged.name).replace(path)
    return membership


def _join_credentials(name: str | None, token: str | None) -> tuple[ServerSigner, str, bool]:
    """Return the signer, the machine name and whether both come from this host's membership."""
    path = home() / "machine.json"
    if token is not None:
        joined = _enroll(path, token, name)
        print(f"joined as {joined.name}", flush=True)
        return joined.signer(), joined.name, True
    membership = Membership.read(path)
    if membership is not None:
        if name is not None and name != membership.name:
            raise LauncherError(
                f"this host is already joined as {membership.name}",
                fix="omit NAME to heartbeat as that machine, or rejoin with a fresh --token",
            )
        return membership.signer(), membership.name, True
    signer = ServerSigner.configured()
    if signer is None:
        raise LauncherError(
            "use --token, a saved machine membership, or set ETUDE_SERVER_URL and ETUDE_SERVER_KEY"
        )
    return signer, machine_name(name), False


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
    kind: Device | None = None
    gpus: tuple[MachineGPU, ...] = ()
    if isinstance(accelerator, Accelerator):
        kind = accelerator.kind
        gpus = tuple(
            MachineGPU(
                name=gpu.name,
                count=count,
                memory_gb=gpu.memory_mib / 1024 if gpu.memory_mib else None,
            )
            for gpu, count in Counter(accelerator.gpus).items()
        )
    elif accelerator in ("no accelerator detected", "CUDA_VISIBLE_DEVICES hides GPUs"):
        kind = "cpu"
    return MachineHardware(
        cpus=cpus,
        memory_gb=memory / 1024**3 if memory is not None and memory > 0 else None,
        accelerator=kind,
        gpus=gpus,
        platform=platform.system() or None,
        arch=platform.machine() or None,
    )


def _sample_telemetry() -> Telemetry | None:
    sample = None
    with limit_time(_PROBE_SECONDS), suppress(OSError, ValueError, SubprocessError):
        sample = sample_telemetry(timeout=remaining())
    if sample is None or sample.is_empty():
        return None
    return Telemetry(
        cpu_load_1m=sample.cpu_load_1m,
        memory_used_mb=sample.memory_used_mb,
        memory_total_mb=sample.memory_total_mb,
        gpu_util_percent=sample.gpu_util_percent,
        gpu_memory_used_mb=sample.gpu_memory_used_mb,
        gpu_memory_total_mb=sample.gpu_memory_total_mb,
    )


def join_machine(
    *, name: str | None = None, labels: tuple[str, ...] = (), token: str | None = None
) -> None:
    """Send heartbeats on the main thread and bound the final write on a clean stop."""
    signer, local_name, joined = _join_credentials(name, token)
    heartbeat = MachineHeartbeat(labels=labels, hardware=_probe_hardware())

    def send(update: MachineHeartbeat, *, report_failure: bool) -> bool:
        try:
            put_heartbeat(signer, local_name, update, seconds=_EXCHANGE_SECONDS)
        except OSError as error:
            if report_failure:
                if joined and isinstance(error, KeyRefused):
                    # The generic hint names ETUDE_SERVER_KEY, which a joined host does not read.
                    detail = (
                        f"refused the machine key for {local_name} (HTTP 401). "
                        "Rejoin with a fresh --token from etude server token create"
                    )
                else:
                    detail = sanitize(" ".join(str(error).splitlines()))
                print("Etude Server: " + detail, file=sys.stderr, flush=True)
            return False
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
        printed_link = False
        while stopped_at is None:
            current = heartbeat.model_copy(update={"telemetry": _sample_telemetry()})
            if send(current, report_failure=backoff == 1):
                if not printed_link:
                    print(f"server: {signer.origin}/machines", flush=True)
                    printed_link = True
                delay = _HEARTBEAT_SECONDS
                backoff = 1
            else:
                delay = backoff
                backoff = min(backoff * 2, _HEARTBEAT_SECONDS)
            select([wake], [], [], delay)

        # An in-flight heartbeat counts toward the clean-stop allowance.
        allowance = stopped_at + _SHUTDOWN_SECONDS - time.monotonic()
        if allowance > 0:
            with limit_time(allowance):
                send(heartbeat.model_copy(update={"ended": True}), report_failure=backoff == 1)
