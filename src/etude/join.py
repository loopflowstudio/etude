"""Send machine heartbeats until the operator stops the join process."""

import platform
import signal
import socket
import sys
import time
from collections import Counter
from contextlib import ExitStack, suppress
from select import select
from subprocess import SubprocessError
from types import FrameType

from etude.deadline import limit_time, remaining
from etude.errors import LauncherError, sanitize
from etude.hardware import Accelerator, Device, available_cpus, detect_accelerator, memory_bytes
from etude.identity import machine_name
from etude.push import (
    MachineGPU,
    MachineHardware,
    MachineHeartbeat,
    ServerSigner,
    put_heartbeat,
)

_EXCHANGE_SECONDS = 5
_SHUTDOWN_SECONDS = 5
_PROBE_SECONDS = 5
_HEARTBEAT_SECONDS = 30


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


def join_machine(*, name: str | None = None, labels: tuple[str, ...] = ()) -> None:
    """Send heartbeats on the main thread and bound the final write on a clean stop."""
    signer = ServerSigner.configured()
    if signer is None:
        raise LauncherError("set ETUDE_SERVER_URL and ETUDE_SERVER_KEY to join a machine")
    local_name = machine_name(name)
    heartbeat = MachineHeartbeat(labels=labels, hardware=_probe_hardware())

    def send(update: MachineHeartbeat, *, report_failure: bool) -> bool:
        try:
            put_heartbeat(signer, local_name, update, seconds=_EXCHANGE_SECONDS)
        except OSError as error:
            if report_failure:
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
            if send(heartbeat, report_failure=backoff == 1):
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
