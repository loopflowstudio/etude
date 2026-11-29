"""Spawn and supervise the process that owns shared checkpoint inference."""

from __future__ import annotations

import multiprocessing
import selectors
import signal
import socket
import sys
import threading
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager, suppress
from dataclasses import dataclass
from multiprocessing.connection import Connection, wait
from pathlib import Path
from types import FrameType
from typing import TYPE_CHECKING, NoReturn, cast

from etude.errors import RetryRequested, explain
from etude.eval.agents import LoaderImportError
from etude.eval.resources import Placement, Resources, seconds_left
from etude.eval.shm_bus import _Frame, _Peer

if TYPE_CHECKING:
    from etude.call import Function
    from etude.checkpoints import CheckpointRef
    from etude.eval.loader import AgentLoader


@dataclass(frozen=True)
class AgentProcess:
    address: str
    process: multiprocessing.context.SpawnProcess

    def check(self) -> None:
        if self.process.exitcode is not None:
            raise RetryRequested("agent process exited unexpectedly")


def _run(
    address: str,
    load: Function,
    checkout: str | None,
    max_batch: int,
    memory: int,
    threads: int,
    control: Connection,
    resources: Resources,
) -> None:
    resources.configure(threads)
    try:
        _run_agents(
            address,
            load,
            checkout,
            max_batch,
            memory,
            control,
            str(resources.artifacts),
        )
    except Exception as error:
        print(f"etude: agents: {explain(error)}", file=sys.stderr, flush=True)
        raise SystemExit(1) from None


@contextmanager
def running_agents(
    definition: AgentLoader,
    checkout: str | None,
    resources: Resources,
    placement: Placement,
) -> Iterator[AgentProcess]:
    if definition.load is None:
        raise ValueError("an agent process needs a checkpoint loader")
    address = str(resources.scratch / "agents.sock")
    context = multiprocessing.get_context("spawn")
    parent, child = context.Pipe()
    process = context.Process(
        target=_run,
        args=(
            address,
            definition.load,
            checkout,
            definition.max_batch,
            placement.checkpoint_bytes,
            placement.inference_threads,
            child,
            resources,
        ),
    )
    process.start()
    child.close()
    agent = AgentProcess(address=address, process=process)
    try:
        ready = wait([parent, process.sentinel], timeout=seconds_left())
        if parent not in ready:
            if ready:
                raise RetryRequested("agent process exited during startup")
            raise RetryRequested("agent process failed to start before the deadline")
        try:
            startup_error: LoaderImportError | RetryRequested | None = parent.recv()
        except EOFError as error:
            raise RetryRequested("agent process exited during startup") from error
        if startup_error is not None:
            raise startup_error
        yield agent
    finally:
        failed = sys.exc_info()[0] is not None
        if process.is_alive():
            with suppress(OSError, EOFError):
                parent.send(None)
        # Let the agent close its batch report even when play failed.
        remaining = seconds_left()
        process.join(timeout=2.0 if remaining is None else min(remaining, 2.0))
        if process.is_alive():
            process.kill()
            process.join()
        parent.close()
        exitcode = process.exitcode
        process.close()
        if not failed and exitcode != 0:
            raise RetryRequested(f"agent process exited with status {exitcode}")


_REPLY_BACKLOG = 1024 * 1024


def _terminate(signum: int, frame: FrameType | None) -> NoReturn:
    raise SystemExit(128 + signum)


def _run_agents(
    address: str,
    load: Function | Callable[[CheckpointRef], object],
    checkout: str | None,
    max_batch: int,
    memory: int,
    control: Connection,
    artifacts: str,
) -> None:
    # Process entry point: configure the child before importing inference code.
    from etude.eval.batching import _Batches, _BatchReport, _resolve_loader  # noqa: PLC0415

    loader = _resolve_loader(load, checkout)
    if isinstance(loader, Exception):
        control.send(loader)
        return
    batches = _Batches[bytes](loader, max_batch, memory)
    report = _BatchReport(Path(artifacts, "batches.json"))
    pending: dict[_Peer, int] = {}
    wait_seconds = 0.0
    owns_signals = threading.current_thread() is threading.main_thread()
    try:
        if owns_signals:
            signal.signal(signal.SIGTERM, _terminate)
        with (
            socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as listener,
            selectors.DefaultSelector() as selector,
        ):
            listener.setblocking(False)
            listener.bind(address)
            listener.listen()
            selector.register(listener, selectors.EVENT_READ)
            selector.register(control, selectors.EVENT_READ)
            control.send(None)
            written: set[_Peer] = set()

            def watch(peer: _Peer) -> None:
                queued = peer.channel.queued_bytes
                events = selectors.EVENT_READ if queued < _REPLY_BACKLOG else 0
                if queued:
                    events |= selectors.EVENT_WRITE
                selector.modify(peer.channel.sock, events, peer)

            def drop(peer: _Peer) -> None:
                batches.drop_peer(peer)
                selector.unregister(peer.channel.sock)
                peer.close()
                del pending[peer]

            def write(peer: _Peer) -> None:
                written.add(peer)
                try:
                    peer.channel.write()
                    watch(peer)
                except (OSError, EOFError):
                    drop(peer)

            def read(peer: _Peer) -> None:
                def reply(data: bytes) -> None:
                    if peer not in pending:
                        return
                    pending[peer] -= 1
                    peer.channel.queue(data)
                    # Deliver a ready reply before loading or running the next
                    # checkpoint. The rest can wait for writability.
                    if peer not in written:
                        write(peer)
                    else:
                        watch(peer)

                def receive(frame: _Frame) -> None:
                    started = time.monotonic()
                    request = peer.receive(frame)
                    if isinstance(request, bytes):
                        peer.channel.queue(request)
                        watch(peer)
                    elif request is not None:
                        pending[peer] += 1
                        batches.add(
                            reply,
                            request.id,
                            request.checkpoint,
                            request.inputs,
                            request.rows,
                            time.monotonic() - started,
                            encode=request.encode,
                            peer=peer,
                        )

                peer.channel.read(receive)

            while True:
                written.clear()
                wait_started = time.monotonic()
                events = selector.select(0.0 if batches.pending else None)
                wait_seconds += time.monotonic() - wait_started
                for event, mask in events:
                    if event.fileobj is control:
                        return
                    if event.fileobj is listener:
                        try:
                            client, _ = listener.accept()
                        except BlockingIOError:
                            continue
                        peer = _Peer(client)
                        pending[peer] = 0
                        selector.register(client, selectors.EVENT_READ, peer)
                        continue
                    peer = cast(_Peer, event.data)
                    try:
                        if mask & selectors.EVENT_WRITE:
                            write(peer)
                        if mask & selectors.EVENT_READ and pending.get(peer) == 0:
                            read(peer)
                    except (OSError, EOFError):
                        drop(peer)
                    except ValueError as error:
                        print(
                            f"etude: agents: invalid peer frame: {explain(error)}", file=sys.stderr
                        )
                        drop(peer)
                flushed = batches.flush(wait_seconds)
                if flushed:
                    wait_seconds = 0.0
                    report.append(flushed)
    finally:
        if owns_signals:
            signal.signal(signal.SIGTERM, signal.SIG_IGN)
        mapped = sum(len(peer.segments) for peer in pending)
        for peer in pending:
            peer.close()
        report.close()
        print(
            f"etude: agents: stopped; {batches.loads} checkpoints loaded, "
            f"{batches.rows} rows in {batches.batches} batches, {mapped} segments still mapped",
            file=sys.stderr,
            flush=True,
        )
