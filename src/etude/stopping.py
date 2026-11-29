"""Cooperative stops shared by local calls, tracking and the lightweight function caller."""

import os
import signal
import threading
from collections.abc import Iterator
from contextlib import ExitStack, contextmanager
from pathlib import Path
from tempfile import TemporaryDirectory
from types import FrameType

__all__ = ("Stopped",)


class Stopped(Exception):
    """State is saved; call the recipe again to continue toward its target."""


@contextmanager
def _stop_on_signal() -> Iterator[Path | None]:
    """Request a saved stop on the main thread; a second Ctrl-C interrupts immediately."""
    inherited = os.environ.get("ETUDE_STOP_FILE")
    if threading.current_thread() is not threading.main_thread():
        yield Path(inherited) if inherited else None
        return
    with ExitStack() as scope:
        if inherited:
            stop = Path(inherited)
        else:
            folder = scope.enter_context(TemporaryDirectory(prefix="etude-stop-"))
            stop = Path(folder) / "stop"
            os.environ["ETUDE_STOP_FILE"] = str(stop)
            if inherited is None:
                scope.callback(os.environ.pop, "ETUDE_STOP_FILE", None)
            else:
                scope.callback(os.environ.__setitem__, "ETUDE_STOP_FILE", inherited)

        def request_stop(signum: int, frame: FrameType | None) -> None:
            if signum == signal.SIGINT and stop.exists():
                raise KeyboardInterrupt()
            stop.touch()

        for sig in (signal.SIGINT, signal.SIGTERM):
            previous = signal.signal(sig, request_stop)
            scope.callback(signal.signal, sig, previous)
        yield stop


@contextmanager
def _block_interrupt() -> Iterator[None]:
    """Keep Ctrl-C pending in a spawned child until its entry point ignores it."""
    previous = signal.pthread_sigmask(signal.SIG_BLOCK, {signal.SIGINT})
    try:
        yield
    finally:
        signal.pthread_sigmask(signal.SIG_SETMASK, previous)


def _ignore_interrupt() -> None:
    """Leave Ctrl-C to the parent, discarding any interrupt received during spawn."""
    signal.signal(signal.SIGINT, signal.SIG_IGN)
    signal.pthread_sigmask(signal.SIG_UNBLOCK, {signal.SIGINT})
