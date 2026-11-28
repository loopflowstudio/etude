"""Zero-delay checkpoint batching for both the shared agent process and `LocalForwardBus`.

`_Batches` owns pending requests and runs `Forwards` loading, eviction, input
freezing and output normalization on both transports using transport-neutral
`ForwardOutcome`s. `_run_agents` drives `_Batches` over a private Unix socket
using `Answer` and `CheckpointRequest` wire envelopes.
`LocalForwardBus` drives the same `_Batches` on a dedicated non-daemon inference
thread inside a game process. Socket game processes never import this module.
"""

from __future__ import annotations

import asyncio
import os
import pickle
import queue
import select
import selectors
import signal
import socket
import sys
import threading
import time
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from multiprocessing.connection import Connection
from pathlib import Path
from types import FrameType, ModuleType
from typing import TYPE_CHECKING, NoReturn, TextIO, cast

from etude.call import Function
from etude.errors import RetryRequested, explain
from etude.eval.agents import (
    _PEER_ERROR_ID,
    Answer,
    CheckpointRequest,
    ForwardError,
    LoaderImportError,
    _ForwardFailure,
    _Message,
    decode_requests,
    encode_answer,
    recv_frame,
    send_frame,
)
from etude.eval.bus import (
    BusReport,
    Flight,
    ForwardCall,
    ForwardOutcome,
    Normalized,
    _FlightBook,
    _numpy,
    arrays,
    freeze,
    normalize_inputs,
    normalize_outputs,
)
from etude.eval.forwards import Forwards
from etude.eval.resources import seconds_left
from etude.records import Record

if TYPE_CHECKING:
    from numpy import ndarray

    from etude.checkpoints import CheckpointRef

_IMMUTABLE_PLAIN = (type(None), bool, int, float, complex, str, bytes)


@dataclass(frozen=True)
class PickledPayload:
    """Pickle protocol 5 control bytes plus out-of-band zero-copy buffers."""

    data: bytes
    buffers: list[pickle.PickleBuffer]


@dataclass(frozen=True)
class PackResult:
    """Encoded local-bus inputs with transfer accounting for `BusReport`."""

    payload: list[object] | PickledPayload
    arrays: int
    arrays_copied: int
    copied_bytes: int
    pickled: int
    pickled_bytes: int


def _is_plain_array(value: object, np: ModuleType) -> bool:
    return type(value) is np.ndarray and not bool(cast("ndarray", value).dtype.hasobject)


def _is_fast_array(value: object, np: ModuleType | None) -> bool:
    return (
        np is not None
        and _is_plain_array(value, np)
        and bool(cast("ndarray", value).flags.c_contiguous)
    )


def _pickle_with_buffers(
    values: list[object], pointer_ids: set[int], *, require_readonly: bool
) -> PickledPayload:
    """Pickle protocol 5 emitting only selected ndarray buffers out-of-band."""
    buffers: list[pickle.PickleBuffer] = []

    def collect(buf: pickle.PickleBuffer) -> bool:
        view = memoryview(buf)
        by_pointer = (not require_readonly or view.readonly) and id(view.obj) in pointer_ids
        view.release()
        if by_pointer:
            buffers.append(buf)
            return False
        return True

    data = pickle.dumps(values, protocol=5, buffer_callback=collect)
    return PickledPayload(data=data, buffers=buffers)


def pack_local_inputs(normalized: Normalized) -> PackResult:
    """Encode normalized game inputs for the local inference thread.

    Top-level non-object ndarrays skip pickle: C-contiguous ones pass a read-only
    view by pointer, and non-contiguous ones copy into a contiguous array. Every
    other shape uses pickle protocol 5 so nested C-contiguous ndarrays stay
    zero-copy while containers and non-C-contiguous arrays copy into the
    inference thread's own objects. Call after `Flight.lock` so locked game
    arrays expose read-only buffers.
    """
    np = _numpy()
    values = normalized.values
    if np is not None and values and all(_is_plain_array(item, np) for item in values):
        views: list[object] = []
        pointer_arrays = 0
        copied_arrays = 0
        copied_bytes = 0
        for item in values:
            array = cast("ndarray", item)
            if array.flags.c_contiguous:
                view = array.view()
                view.flags.writeable = False
                views.append(view)
                if id(array) not in normalized.owned_ids:
                    pointer_arrays += 1
            else:
                contiguous = np.ascontiguousarray(array)
                contiguous.flags.writeable = False
                views.append(contiguous)
                copied_arrays += 1
                copied_bytes += int(contiguous.nbytes)
        return PackResult(
            payload=views,
            arrays=pointer_arrays,
            arrays_copied=len(normalized.owned_ids) + copied_arrays,
            copied_bytes=normalized.copied_bytes + copied_bytes,
            pickled=0,
            pickled_bytes=0,
        )

    # Mark freshly materialized non-NumPy arrays read-only so pickle emits them
    # out-of-band alongside locked game arrays, while mutable bytearrays copy in-band.
    pointer_ids: set[int] = set()
    pointer_arrays = 0
    copied_arrays = 0
    copied_bytes = 0
    for array in arrays(values):
        owned = id(array) in normalized.owned_ids
        if owned:
            array.flags.writeable = False
        if _is_fast_array(array, np):
            pointer_ids.add(id(array))
            if not owned:
                pointer_arrays += 1
        elif not owned:
            copied_arrays += 1
            copied_bytes += int(array.nbytes)

    payload = _pickle_with_buffers(values, pointer_ids, require_readonly=True)
    return PackResult(
        payload=payload,
        arrays=pointer_arrays,
        arrays_copied=len(normalized.owned_ids) + copied_arrays,
        copied_bytes=normalized.copied_bytes + copied_bytes,
        pickled=1,
        pickled_bytes=len(payload.data),
    )


def pack_local_outputs(outputs: list[object]) -> list[object] | PickledPayload:
    """Encode normalized, owned model outputs for return to the game loop.

    Top-level immutable scalars and owned C-contiguous ndarrays pass directly by
    pointer. Everything else round-trips through pickle protocol 5 with
    out-of-band buffers only for owned C-contiguous ndarray leaves, copying
    containers, mutable bytearrays and opaque objects in-band.
    """
    np = _numpy()
    if all(type(item) in _IMMUTABLE_PLAIN or _is_fast_array(item, np) for item in outputs):
        return outputs
    owned_ids = {id(array) for array in arrays(outputs) if _is_fast_array(array, np)}
    return _pickle_with_buffers(outputs, owned_ids, require_readonly=False)


def unpack_local(payload: list[object] | PickledPayload) -> list[object]:
    """Reconstruct a local-bus payload on the receiving thread."""
    if isinstance(payload, PickledPayload):
        return cast(list[object], pickle.loads(payload.data, buffers=payload.buffers))
    return payload


class Batch(Record):
    checkpoint: str
    rows: int
    requests: int
    queue_wait_seconds: float
    receive_seconds: float
    load_seconds: float
    forward_seconds: float
    encode_seconds: float
    send_seconds: float
    forward_calls: int
    loads: int


@dataclass
class _Pending[Encoded]:
    reply: Callable[[Encoded], None]
    id: int
    checkpoint: CheckpointRef
    inputs: list[object]
    rows: int
    receive_seconds: float


def _failed_outcome(checkpoint: str, error: Exception) -> ForwardOutcome:
    return ForwardOutcome(
        checkpoint=checkpoint,
        outputs=[],
        error=f"agent {checkpoint}: {explain(error)}",
        retry=isinstance(error, RetryRequested),
    )


class _Batches[Encoded]:
    """Single-thread ownership of loaded agents and queued per-checkpoint requests."""

    def __init__(
        self,
        load: Callable[..., object],
        max_batch: int,
        memory: int,
        *,
        encode: Callable[[int, ForwardOutcome], Encoded],
        copy_outputs: bool = False,
    ) -> None:
        self.forwards = Forwards(load, memory)
        self.max_batch = max_batch
        self._encode = encode
        self._copy_outputs = copy_outputs
        self.pending: dict[str, list[_Pending[Encoded]]] = {}
        self.batches = 0
        self.rows = 0

    @property
    def loads(self) -> int:
        return self.forwards.loads

    def add(
        self,
        reply: Callable[[Encoded], None],
        request_id: int,
        checkpoint: CheckpointRef,
        inputs: list[object],
        rows: int,
        receive_seconds: float = 0.0,
    ) -> None:
        self.pending.setdefault(checkpoint.key, []).append(
            _Pending(reply, request_id, checkpoint, inputs, rows, receive_seconds)
        )

    def _encode_batch(
        self, outcome: ForwardOutcome, batch: list[_Pending[Encoded]]
    ) -> list[Encoded]:
        if outcome.error is not None:
            return [self._encode(item.id, outcome) for item in batch]
        replies = []
        offset = 0
        for item in batch:
            end = offset + len(item.inputs)
            part = ForwardOutcome(outcome.checkpoint, outcome.outputs[offset:end])
            try:
                reply = self._encode(item.id, part)
            except Exception as error:
                key = outcome.checkpoint
                reply = self._encode(
                    item.id,
                    ForwardOutcome(
                        key, [], error=f"agent {key}: could not encode outputs: {explain(error)}"
                    ),
                )
            replies.append(reply)
            offset = end
        return replies

    def _forward(
        self, key: str, batch: list[_Pending[Encoded]], rows: int
    ) -> tuple[ForwardOutcome, list[Batch]]:
        checkpoint = batch[0].checkpoint
        inputs = [value for pending in batch for value in pending.inputs]
        freeze(inputs)
        # Opaque pre-collated inputs have no Etude-owned row slicing operation.
        size = self.max_batch if rows == len(inputs) else len(inputs)
        # A model may reuse staging on the next forward, before the reply is encoded.
        copy_arrays = self._copy_outputs or size < len(inputs)
        outputs: list[object] = []
        observations: list[Batch] = []
        for start in range(0, len(inputs), size):
            chunk = inputs[start : start + size]
            count = len(chunk) if rows == len(inputs) else rows
            before_calls, before_loads = self.forwards.calls, self.forwards.loads
            before_forward, before_load = self.forwards.forward_seconds, self.forwards.load_seconds
            outcome = self.forwards.answer(checkpoint, chunk, self.pending.keys())
            loads = self.forwards.loads - before_loads
            if loads:
                print(f"etude: agents: loaded {key}", file=sys.stderr, flush=True)
            started = time.monotonic()
            if outcome.error is None:
                try:
                    outputs.extend(normalize_outputs(outcome.outputs, copy_arrays=copy_arrays))
                except Exception as error:
                    outcome = _failed_outcome(key, error)
            observations.append(
                Batch(
                    checkpoint=key,
                    rows=count,
                    requests=len(batch) if start == 0 else 0,
                    queue_wait_seconds=0.0,
                    receive_seconds=0.0,
                    load_seconds=self.forwards.load_seconds - before_load,
                    forward_seconds=self.forwards.forward_seconds - before_forward,
                    encode_seconds=time.monotonic() - started,
                    send_seconds=0.0,
                    forward_calls=self.forwards.calls - before_calls,
                    loads=loads,
                )
            )
            if outcome.error is not None:
                return outcome, observations
        return ForwardOutcome(key, outputs), observations

    def flush(self, queue_wait_seconds: float = 0.0) -> list[Batch]:
        """Flush ready requests by checkpoint, batching up to `max_batch` rows."""
        observations: list[Batch] = []
        remaining_wait = queue_wait_seconds
        for key, items in list(self.pending.items()):
            batch: list[_Pending[Encoded]] = []
            rows = 0
            for item in items:
                if batch and rows + item.rows > self.max_batch:
                    break
                batch.append(item)
                rows += item.rows
            del items[: len(batch)]
            if not items:
                del self.pending[key]
            outcome, forwarded = self._forward(key, batch, rows)
            started = time.monotonic()
            encoded = self._encode_batch(outcome, batch)
            encode_seconds = time.monotonic() - started
            receive_seconds = sum(p.receive_seconds for p in batch)
            started = time.monotonic()
            for item, response in zip(batch, encoded, strict=True):
                item.reply(response)
            send_seconds = time.monotonic() - started
            forwarded[0] = forwarded[0].model_copy(
                update={
                    "queue_wait_seconds": remaining_wait,
                    "receive_seconds": receive_seconds,
                    "encode_seconds": forwarded[0].encode_seconds + encode_seconds,
                    "send_seconds": send_seconds,
                }
            )
            self.rows += sum(batch.rows for batch in forwarded)
            self.batches += len(forwarded)
            observations.extend(forwarded)
            remaining_wait = 0.0
        return observations


@dataclass(frozen=True)
class _LocalCall:
    id: int
    checkpoint: str
    payload: list[object] | PickledPayload
    rows: int


# None is the stop sentinel; CheckpointRef binds a checkpoint; a tuple submits calls.
type _LocalMessage = CheckpointRef | tuple[_LocalCall, ...] | None


@dataclass(frozen=True)
class _PackedReply:
    id: int
    checkpoint: str
    payload: PickledPayload


type _LocalReply = tuple[int, ForwardOutcome] | _PackedReply


def _encode_local(request_id: int, outcome: ForwardOutcome) -> _LocalReply:
    if outcome.error is not None:
        return (request_id, outcome)
    packed = pack_local_outputs(outcome.outputs)
    if isinstance(packed, PickledPayload):
        return _PackedReply(request_id, outcome.checkpoint, packed)
    return (request_id, outcome)


def _write_batches(report: TextIO | None, flushed: Sequence[Batch]) -> None:
    if report is None or not flushed:
        return
    report.write(
        ("," if report.tell() > 1 else "") + ",".join(batch.model_dump_json() for batch in flushed)
    )
    report.flush()


def _close_batch_report(report: TextIO, end: int) -> None:
    # Close the array at its last complete append, even after a partial write.
    with report:
        report.seek(end)
        report.write("]" if end else "[]")
        report.truncate()


def _resolve_loader(
    load: Function | Callable[..., object], checkout: str | None
) -> Callable[..., object] | LoaderImportError | RetryRequested:
    """Resolve author code on its inference owner before grants start."""
    try:
        return load.load(checkout) if isinstance(load, Function) else load
    except RetryRequested as error:
        return RetryRequested(explain(error))
    except Exception as error:
        return LoaderImportError(explain(error))


def _inference_loop(
    inbox: queue.SimpleQueue[_LocalMessage],
    load: Function | Callable[..., object],
    checkout: str | None,
    max_batch: int,
    memory: int,
    report_path: Path | None,
    loop: asyncio.AbstractEventLoop,
    deliver: Callable[[_LocalReply], None],
    status: Callable[[LoaderImportError | RetryRequested | None], None],
) -> None:
    """Dedicated inference thread body; owns `Forwards`, loader and all loaded models."""
    bound: dict[str, CheckpointRef] = {}
    report: TextIO | None = None
    report_end = 0
    wait_seconds = 0.0

    def post(reply: _LocalReply) -> None:
        try:
            loop.call_soon_threadsafe(deliver, reply)
        except RuntimeError:
            pass  # Event loop closed during shutdown.

    def handle(message: CheckpointRef | tuple[_LocalCall, ...]) -> None:
        if not isinstance(message, tuple):
            bound[message.key] = message
            return
        for item in message:
            # bind and submit share a FIFO; the game has already checked the key.
            checkpoint = bound[item.checkpoint]
            started = time.monotonic()
            try:
                inputs = unpack_local(item.payload)
            except Exception as error:
                post((item.id, _failed_outcome(item.checkpoint, error)))
                continue
            batches.add(
                post,
                item.id,
                checkpoint,
                inputs,
                item.rows,
                receive_seconds=time.monotonic() - started,
            )

    try:
        # Setup sits inside the guard: a report file that cannot open must fail
        # callers at once rather than leave them waiting for the deadline.
        loader = _resolve_loader(load, checkout)
        if isinstance(loader, Exception):
            loop.call_soon_threadsafe(status, loader)
            return
        batches: _Batches[_LocalReply] = _Batches(
            loader, max_batch, memory, encode=_encode_local, copy_outputs=True
        )
        if report_path is not None:
            report_path.parent.mkdir(parents=True, exist_ok=True)
            report = report_path.open("w")
            report.write("[")
            report_end = report.tell()
        loop.call_soon_threadsafe(status, None)
        while True:
            if not batches.pending:
                wait_started = time.monotonic()
                message = inbox.get()
                wait_seconds += time.monotonic() - wait_started
                if message is None:
                    return
                handle(message)
            while True:
                try:
                    message = inbox.get_nowait()
                except queue.Empty:
                    break
                if message is None:
                    return
                handle(message)
            flushed = batches.flush(wait_seconds)
            if flushed:
                wait_seconds = 0.0
                _write_batches(report, flushed)
                if report is not None:
                    report_end = report.tell()
    except BaseException as error:
        cause = explain(error)
        failure = RetryRequested(f"inference thread exited unexpectedly: {cause}")
        try:
            loop.call_soon_threadsafe(status, failure)
        except RuntimeError:
            pass
        print(f"etude: agents: {cause}", file=sys.stderr, flush=True)
    finally:
        if report is not None:
            try:
                _close_batch_report(report, report_end)
            except OSError:
                pass  # A full disk must not keep callers from failing fast.


class LocalForwardBus:
    """In-process `ForwardBus` backed by one long-lived non-daemon inference thread."""

    def __init__(
        self,
        load: Function | Callable[..., object],
        *,
        max_batch: int,
        memory: int,
        checkout: str | None = None,
        artifacts: Path | None = None,
    ) -> None:
        self._loop = asyncio.get_running_loop()
        self._startup: asyncio.Future[LoaderImportError | RetryRequested | None] = (
            self._loop.create_future()
        )
        self._inbox: queue.SimpleQueue[_LocalMessage] = queue.SimpleQueue()
        self._bound: set[str] = set()
        self._book = _FlightBook(_ForwardFailure)
        report_path = None if artifacts is None else artifacts / f"batches-{os.getpid()}.json"
        self._thread = threading.Thread(
            target=_inference_loop,
            name="inference",
            args=(
                self._inbox,
                load,
                checkout,
                max_batch,
                memory,
                report_path,
                self._loop,
                self._receive,
                self._update_status,
            ),
            daemon=False,
        )
        self._thread.start()

    def _update_status(self, error: LoaderImportError | RetryRequested | None) -> None:
        if error is not None:
            self._book.fail_all(error)
        if not self._startup.done():
            self._startup.set_result(error)

    async def wait_until_ready(self) -> None:
        """Wait for the inference thread to resolve the loader and open observations."""
        try:
            async with asyncio.timeout(seconds_left()):
                failure = await asyncio.shield(self._startup)
        except TimeoutError as error:
            raise RetryRequested("inference thread failed to start before the deadline") from error
        if failure is not None:
            raise failure

    @property
    def flight(self) -> Flight:
        return self._book.flight

    def bind(self, checkpoint: CheckpointRef) -> None:
        if checkpoint.key in self._bound:
            return
        self._bound.add(checkpoint.key)
        self._inbox.put(checkpoint)

    def submit(self, calls: Sequence[ForwardCall]) -> list[asyncio.Future[list[object]]]:
        if not calls:
            return []
        if self._book.closed_error is not None:
            return [self._book.rejected(self._loop, call.checkpoint) for call in calls]

        for call in calls:
            if call.checkpoint not in self._bound:
                raise KeyError(f"checkpoint {call.checkpoint} is not bound")

        started = time.monotonic()
        stage = self._book.stage(self._loop, started)
        queued: list[_LocalCall] = []
        futures: list[asyncio.Future[list[object]]] = []
        arrays_count = 0
        arrays_copied = 0
        copied_bytes = 0
        pickled = 0
        pickled_bytes = 0
        try:
            for call in calls:
                request_id, future = stage.add(call)
                try:
                    packed = pack_local_inputs(normalize_inputs(call.inputs))
                except Exception as error:
                    stage.rollback_last()
                    futures.append(
                        self._book.failed(
                            self._loop,
                            ForwardError(
                                call.checkpoint, f"agent {call.checkpoint}: {explain(error)}"
                            ),
                        )
                    )
                    continue
                queued.append(_LocalCall(request_id, call.checkpoint, packed.payload, call.rows))
                futures.append(future)
                arrays_count += packed.arrays
                arrays_copied += packed.arrays_copied
                copied_bytes += packed.copied_bytes
                pickled += packed.pickled
                pickled_bytes += packed.pickled_bytes
            if queued:
                stage.commit(
                    arrays=arrays_count,
                    arrays_copied=arrays_copied,
                    copied_bytes=copied_bytes,
                    pickled=pickled,
                    pickled_bytes=pickled_bytes,
                )
                self._inbox.put(tuple(queued))
        except BaseException:
            stage.rollback()
            raise
        finally:
            self._book.add_handoff(time.monotonic() - started)
        return futures

    def _receive(self, reply: _LocalReply) -> None:
        if isinstance(reply, _PackedReply):
            started = time.monotonic()
            try:
                outcome = ForwardOutcome(
                    checkpoint=reply.checkpoint, outputs=unpack_local(reply.payload)
                )
            except Exception as error:
                outcome = _failed_outcome(reply.checkpoint, error)
            finally:
                self._book.add_handoff(time.monotonic() - started)
            self._book.deliver(reply.id, outcome)
            return
        request_id, outcome = reply
        self._book.deliver(request_id, outcome)

    async def close(self) -> BusReport:
        if self._book.closed_error is None:
            self._book.closed_error = RetryRequested("forward bus is closed")
        self._inbox.put(None)
        await asyncio.to_thread(self._thread.join, seconds_left())
        await asyncio.sleep(0)  # Let replies posted just before thread exit settle on the loop.
        if not self._thread.is_alive():
            self._book.fail_all(self._book.closed_error)
        return self._book.report()


def _add_socket_batch(
    batches: _Batches[_Message],
    reply: Callable[[_Message], None],
    requests: Sequence[CheckpointRequest | Answer],
    receive_seconds: float = 0.0,
) -> None:
    if not requests:
        return
    share = receive_seconds / len(requests)
    for request in requests:
        if isinstance(request, Answer):
            reply(encode_answer(request.id, request.outcome))
        else:
            batches.add(reply, request.id, request.checkpoint, request.inputs, request.rows, share)


def _send_peer(peer: socket.socket) -> Callable[[_Message], None]:
    def send(payload: _Message) -> None:
        try:
            send_frame(peer, *payload)
        except (OSError, EOFError):
            pass  # The game may have been cancelled at its deadline.

    return send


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
    loader = _resolve_loader(load, checkout)
    if isinstance(loader, Exception):
        control.send(loader)
        return
    batches = _Batches(loader, max_batch, memory, encode=encode_answer)
    peers: list[socket.socket] = []
    report = Path(artifacts, "batches.json").open("w")
    report.write("[")
    report_end = report.tell()
    wait_seconds = 0.0
    # Only the process main thread can own SIGTERM handling.
    owns_signals = threading.current_thread() is threading.main_thread()
    try:
        if owns_signals:
            signal.signal(signal.SIGTERM, _terminate)
        with (
            socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as listener,
            selectors.DefaultSelector() as selector,
        ):
            listener.bind(address)
            listener.listen()
            selector.register(listener, selectors.EVENT_READ)
            selector.register(control, selectors.EVENT_READ)
            control.send(None)
            while True:
                wait_started = time.monotonic()
                events = selector.select(0.0 if batches.pending else None)
                wait_seconds += time.monotonic() - wait_started
                for event, _ in events:
                    if event.fileobj is control:
                        return
                    if event.fileobj is listener:
                        peer, _ = listener.accept()
                        peers.append(peer)
                        selector.register(peer, selectors.EVENT_READ)
                    else:
                        peer = cast(socket.socket, event.fileobj)
                        while True:
                            started = time.monotonic()
                            try:
                                requests = list(decode_requests(recv_frame(peer)))
                            except (EOFError, OSError, ValueError) as error:
                                if isinstance(error, ValueError):
                                    message = f"agent request failed to decode: {explain(error)}"
                                    print(f"etude: agents: {message}", file=sys.stderr, flush=True)
                                    _send_peer(peer)(
                                        encode_answer(
                                            _PEER_ERROR_ID,
                                            ForwardOutcome("", [], error=message),
                                        )
                                    )
                                selector.unregister(peer)
                                peer.close()
                                peers.remove(peer)
                                break
                            _add_socket_batch(
                                batches, _send_peer(peer), requests, time.monotonic() - started
                            )
                            if not select.select([peer], [], [], 0.0)[0]:
                                break
                flushed = batches.flush(wait_seconds)
                if flushed:
                    wait_seconds = 0.0
                    _write_batches(report, flushed)
                    report_end = report.tell()
    finally:
        if owns_signals:
            signal.signal(signal.SIGTERM, signal.SIG_IGN)
        _close_batch_report(report, report_end)
        for peer in peers:
            peer.close()
        print(
            f"etude: agents: stopped; {batches.loads} checkpoints loaded, {batches.rows} rows in {batches.batches} batches",
            file=sys.stderr,
            flush=True,
        )
