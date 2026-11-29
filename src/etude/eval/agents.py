"""Shared game-to-agent transport and one process owning loaded checkpoints.

Games send batched requests over a private Unix socket. The agent process merges
ready requests by checkpoint up to `max_batch` rows without a timer, using the
common forward cache, and retains batch reports. Game-side imports stay free of
NumPy (until an array is first seen), model libraries and batching code.
"""

from __future__ import annotations

import asyncio
import multiprocessing
import socket
import struct
import sys
import time
from collections.abc import Awaitable, Callable, Iterator, Sequence
from contextlib import contextmanager, suppress
from dataclasses import dataclass
from multiprocessing.connection import Connection, wait
from multiprocessing.reduction import ForkingPickler
from typing import TYPE_CHECKING, Protocol, cast

from etude.errors import RetryRequested, explain
from etude.eval.bus import (
    BusReport,
    Flight,
    ForwardCall,
    ForwardOutcome,
    Normalized,
    PackedCall,
    _BusClosed,
    _FlightBook,
    arrays,
)
from etude.eval.resources import Placement, Resources, seconds_left
from etude.stopping import _block_interrupt, _ignore_interrupt

__all__ = ("Forward", "ModelForward", "ForwardError")


if TYPE_CHECKING:
    from etude.call import Function
    from etude.checkpoints import CheckpointRef
    from etude.eval.loader import AgentLoader


type ModelForward = Callable[[list[object]], list[object]]


class LoaderImportError(RuntimeError):
    """A permanent error resolving the group's authored checkpoint loader."""


class Forward(Protocol):
    """Game-side forward whose calls return awaitables immediately."""

    def __call__(
        self, inputs: list[object], *, rows: int | None = None
    ) -> Awaitable[list[object]]: ...

    def one(self, value: object) -> Awaitable[object]: ...

    def batch(self, value: object, *, rows: int | None = None) -> Awaitable[object]: ...


class ForwardError(RuntimeError):
    """A checkpoint load or forward call failed."""

    def __init__(self, checkpoint: str, message: str) -> None:
        super().__init__(message)
        self.checkpoint = checkpoint

    def __reduce__(self) -> tuple[type[ForwardError], tuple[str, str]]:
        return ForwardError, (self.checkpoint, str(self))


class LoadFailure(ForwardError):
    """The scheduler also fails unplayed matches seating this checkpoint."""

    def __reduce__(self) -> tuple[type[LoadFailure], tuple[str, str]]:
        return LoadFailure, (self.checkpoint, str(self))


@dataclass(frozen=True)
class CheckpointRequest:
    id: int
    checkpoint: CheckpointRef
    inputs: list[object]
    rows: int


@dataclass(frozen=True)
class Answer:
    id: int
    outcome: ForwardOutcome


_HEADER = struct.Struct("!Q")
_MESSAGE_HEADER = struct.Struct("!QQQ")
_PEER_ERROR_ID = 0  # Flight ids start at one. This answer closes the peer.


type _Message = tuple[bytes, memoryview]


def _encode_message(request_id: int, checkpoint: str, value: object) -> _Message:
    key = checkpoint.encode()
    body = ForkingPickler.dumps(value)
    return _MESSAGE_HEADER.pack(request_id, len(key), len(body)) + key, body


def _messages(payload: bytes) -> Iterator[tuple[int, str, memoryview]]:
    """Read routing metadata before unpickling so a body failure has an owner."""
    view = memoryview(payload)
    offset = 0
    while offset < len(view):
        key_start = offset + _MESSAGE_HEADER.size
        if key_start > len(view):
            raise EOFError("truncated agent message header")
        request_id, key_size, body_size = _MESSAGE_HEADER.unpack_from(view, offset)
        body_start = key_start + key_size
        offset = body_start + body_size
        if offset > len(view):
            raise EOFError("truncated agent message body")
        yield request_id, str(view[key_start:body_start], "utf-8"), view[body_start:offset]


def encode_request(request: CheckpointRequest) -> _Message:
    return _encode_message(request.id, request.checkpoint.key, request)


def _pack_request(
    request_id: int, checkpoint: CheckpointRef, inputs: Normalized, rows: int
) -> PackedCall[_Message]:
    header, body = encode_request(CheckpointRequest(request_id, checkpoint, inputs.values, rows))
    copies = 0
    copied_bytes = 0
    for array in arrays(inputs.values):
        copies += 1
        copied_bytes += int(array.nbytes)
    return PackedCall(
        payload=(header, body),
        arrays_copied=copies,
        copied_bytes=copied_bytes,
        pickled_bytes=len(body),
        wire_bytes=len(header) + len(body),
    )


def decode_requests(payload: bytes) -> Iterator[CheckpointRequest | Answer]:
    for request_id, key, body in _messages(payload):
        try:
            request = ForkingPickler.loads(body)
            if not isinstance(request, CheckpointRequest):
                raise TypeError("expected CheckpointRequest")
            if request.id != request_id or request.checkpoint.key != key:
                raise ValueError("agent request identity does not match its frame")
        except Exception as error:
            yield Answer(
                request_id,
                ForwardOutcome(
                    key, ForwardError(key, f"agent request failed to decode: {explain(error)}")
                ),
            )
        else:
            yield request


def encode_answer(request_id: int, outcome: ForwardOutcome) -> _Message:
    return _encode_message(request_id, outcome.checkpoint, outcome)


def decode_answer(payload: bytes) -> Answer:
    ((request_id, key, body),) = _messages(payload)
    try:
        outcome = ForkingPickler.loads(body)
        if not isinstance(outcome, ForwardOutcome):
            raise TypeError("expected ForwardOutcome")
        if outcome.checkpoint != key:
            raise ValueError("agent reply identity does not match its frame")
    except Exception as error:
        outcome = ForwardOutcome(
            key, ForwardError(key, f"agent reply failed to decode: {explain(error)}")
        )
    return Answer(request_id, outcome)


def send_frame(sock: socket.socket, header: bytes, body: memoryview) -> None:
    """Write one length-prefixed message without copying its payload."""
    sock.sendall(_HEADER.pack(len(header) + len(body)) + header)
    sock.sendall(body)


def _recv_exact(sock: socket.socket, size: int) -> bytes:
    buf = bytearray(size)
    view = memoryview(buf)
    offset = 0
    while offset < size:
        read = sock.recv_into(view[offset:])
        if read == 0:
            raise EOFError("peer closed connection")
        offset += read
    return bytes(buf)


def recv_frame(sock: socket.socket) -> bytes:
    """Read one length-prefixed payload from a blocking stream socket."""
    (size,) = _HEADER.unpack(_recv_exact(sock, _HEADER.size))
    return _recv_exact(sock, size)


class SocketForwardBus(asyncio.Protocol):
    """Async Unix-socket `ForwardBus` from one game process to the shared agent process."""

    def __init__(self) -> None:
        self._book = _FlightBook(ForwardError)
        self._buffer = bytearray()
        self._expected: int | None = None
        self._transport: asyncio.Transport

    @classmethod
    async def connect(cls, address: str) -> SocketForwardBus:
        try:
            _, bus = await asyncio.wait_for(
                asyncio.get_running_loop().create_unix_connection(cls, address),
                timeout=seconds_left(),
            )
        except TimeoutError as error:
            raise RetryRequested("agent connection exceeded the evaluation deadline") from error
        except OSError as error:
            raise RetryRequested("agent process is unavailable") from error
        return bus

    def connection_made(self, transport: asyncio.BaseTransport) -> None:
        # create_unix_connection provides a bidirectional stream before any data callbacks.
        self._transport = cast(asyncio.Transport, transport)

    def data_received(self, data: bytes) -> None:
        self._buffer.extend(data)
        while True:
            if self._expected is None:
                if len(self._buffer) < _HEADER.size:
                    return
                (self._expected,) = _HEADER.unpack(self._buffer[: _HEADER.size])
                del self._buffer[: _HEADER.size]
            if len(self._buffer) < self._expected:
                return
            payload = bytes(self._buffer[: self._expected])
            del self._buffer[: self._expected]
            self._expected = None
            self._receive(payload)

    def connection_lost(self, exc: Exception | None) -> None:
        self._book.fail_all(RetryRequested("agent process exited before answering"))

    @property
    def flight(self) -> Flight:
        return self._book.flight

    def bind(self, checkpoint: CheckpointRef) -> None:
        self._book.bind(checkpoint)

    def submit(self, calls: Sequence[ForwardCall]) -> list[asyncio.Future[list[object]]]:
        return self._book.submit(calls, _pack_request, self._send)

    def _send(self, messages: list[_Message]) -> None:
        parts = [part for message in messages for part in message]
        try:
            self._transport.writelines([_HEADER.pack(sum(map(len, parts))), *parts])
        except OSError:
            self._book.fail_all(RetryRequested("agent process exited before answering"))

    def _receive(self, payload: bytes) -> None:
        if self._book.closed_error is not None:
            return
        started = time.monotonic()
        try:
            answer = decode_answer(payload)
        except EOFError:
            self._book.fail_all(RetryRequested("agent process exited before answering"))
            self._transport.close()
            return
        except Exception as error:
            self._fail_peer(f"agent reply failed to decode: {explain(error)}")
            return
        finally:
            self._book.add_handoff(time.monotonic() - started, wire_bytes=len(payload))
        if answer.id == _PEER_ERROR_ID:
            result = answer.outcome.result
            self._fail_peer(
                str(result) if isinstance(result, ForwardError) else "agent peer failed"
            )
            return
        self._book.deliver(answer.id, answer.outcome)

    def _fail_peer(self, message: str) -> None:
        self._book.fail_all(lambda checkpoint: ForwardError(checkpoint, message))
        with suppress(OSError):
            self._transport.close()

    async def close(self) -> BusReport:
        with suppress(OSError):
            self._transport.close()
        self._book.fail_all(_BusClosed())
        return self._book.report()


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
    _ignore_interrupt()
    resources.configure(threads)
    try:
        # Process entry point: keep durable records and model loading out of game clients.
        from etude.eval.batching import _run_agents  # noqa: PLC0415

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
    try:
        with child, _block_interrupt():
            process.start()
        agent = AgentProcess(address=address, process=process)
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
        exitcode = None
        if process.pid is not None:
            if process.is_alive():
                with suppress(OSError, EOFError):
                    parent.send(None)
            # Let the agent close its batch report even when play failed.
            remaining = seconds_left()
            process.join(timeout=2.0 if remaining is None else min(remaining, 2.0))
            if process.is_alive():
                process.kill()
                process.join()
            exitcode = process.exitcode
        parent.close()
        process.close()
        if not failed and exitcode != 0:
            raise RetryRequested(f"agent process exited with status {exitcode}")
