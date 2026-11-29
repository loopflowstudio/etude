"""Direct forwards on one dedicated inference thread inside a game process.

Contiguous arrays pass by pointer. The game loop owns request futures and
locks, and the inference thread owns the model, batching and output snapshots.
"""

from __future__ import annotations

import asyncio
import os
import pickle
import queue
import sys
import threading
import time
from collections.abc import Callable, Sequence
from contextlib import suppress
from dataclasses import dataclass
from pathlib import Path
from types import ModuleType
from typing import TYPE_CHECKING, cast

from etude.call import Function
from etude.errors import RetryRequested, explain
from etude.eval.agents import ForwardError, LoaderImportError
from etude.eval.batching import _Batches, _BatchReport, _failed_outcome, _resolve_loader
from etude.eval.bus import (
    BusReport,
    Flight,
    ForwardCall,
    ForwardOutcome,
    Normalized,
    PackedCall,
    _BusClosed,
    _FlightBook,
    _numpy,
    arrays,
)
from etude.eval.resources import seconds_left

if TYPE_CHECKING:
    from numpy import ndarray

    from etude.checkpoints import CheckpointRef

_IMMUTABLE_PLAIN = (type(None), bool, int, float, complex, str, bytes)


@dataclass(frozen=True)
class PickledPayload:
    """Pickle protocol 5 control bytes plus out-of-band zero-copy buffers."""

    data: bytes
    buffers: list[pickle.PickleBuffer]

    def unpack(self) -> list[object]:
        return cast(list[object], pickle.loads(self.data, buffers=self.buffers))


@dataclass(frozen=True)
class _LocalCall:
    id: int
    checkpoint: CheckpointRef
    payload: list[object] | PickledPayload
    rows: int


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


def _pack_local_call(
    request_id: int, checkpoint: CheckpointRef, normalized: Normalized, rows: int
) -> PackedCall[_LocalCall]:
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
    pointer_arrays = 0
    copied_arrays = len(normalized.owned_ids)
    copied_bytes = normalized.copied_bytes
    pickled_bytes = None
    if np is not None and values and all(_is_plain_array(item, np) for item in values):
        views: list[object] = []
        for array in cast("list[ndarray]", values):
            if array.flags.c_contiguous:
                view = array.view()
                if id(array) not in normalized.owned_ids:
                    pointer_arrays += 1
            else:
                view = np.ascontiguousarray(array)
                copied_arrays += 1
                copied_bytes += int(view.nbytes)
            view.flags.writeable = False
            views.append(view)
        payload: list[object] | PickledPayload = views
    else:
        pointer_ids: set[int] = set()
        for array in arrays(values):
            owned = id(array) in normalized.owned_ids
            if owned:
                # Let pickle send newly materialized inputs out of band too.
                array.flags.writeable = False
            if _is_fast_array(array, np):
                pointer_ids.add(id(array))
                if not owned:
                    pointer_arrays += 1
            elif not owned:
                copied_arrays += 1
                copied_bytes += int(array.nbytes)
        payload = _pickle_with_buffers(values, pointer_ids, require_readonly=True)
        pickled_bytes = len(payload.data)
    return PackedCall(
        payload=_LocalCall(request_id, checkpoint, payload, rows),
        arrays=pointer_arrays,
        arrays_copied=copied_arrays,
        copied_bytes=copied_bytes,
        pickled_bytes=pickled_bytes,
    )


@dataclass(frozen=True)
class _PackedReply:
    id: int
    checkpoint: str
    payload: PickledPayload


type _LocalReply = tuple[int, ForwardOutcome] | _PackedReply


def _encode_local(request_id: int, outcome: ForwardOutcome) -> _LocalReply:
    np = _numpy()
    outputs = outcome.result
    if not isinstance(outputs, list) or all(
        type(item) in _IMMUTABLE_PLAIN or _is_fast_array(item, np) for item in outputs
    ):
        return (request_id, outcome)
    # Containers cross by value; their already-owned array buffers travel by pointer.
    owned_ids = {id(array) for array in arrays(outputs) if _is_fast_array(array, np)}
    payload = _pickle_with_buffers(outputs, owned_ids, require_readonly=False)
    return _PackedReply(request_id, outcome.checkpoint, payload)


def _inference_loop(
    inbox: queue.SimpleQueue[list[_LocalCall] | None],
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
    report: _BatchReport | None = None
    wait_seconds = 0.0

    def post(reply: _LocalReply) -> None:
        try:
            loop.call_soon_threadsafe(deliver, reply)
        except RuntimeError:
            pass  # Event loop closed during shutdown.

    def handle(calls: list[_LocalCall]) -> None:
        for item in calls:
            started = time.monotonic()
            try:
                inputs = (
                    item.payload.unpack()
                    if isinstance(item.payload, PickledPayload)
                    else item.payload
                )
            except Exception as error:
                post((item.id, _failed_outcome(item.checkpoint.key, error)))
                continue
            batches.add(
                post,
                item.id,
                item.checkpoint,
                inputs,
                item.rows,
                receive_seconds=time.monotonic() - started,
                encode=_encode_local,
            )

    try:
        # Setup sits inside the guard: a report file that cannot open must fail
        # callers at once rather than leave them waiting for the deadline.
        loader = _resolve_loader(load, checkout)
        if isinstance(loader, Exception):
            loop.call_soon_threadsafe(status, loader)
            return
        batches: _Batches[_LocalReply] = _Batches(loader, max_batch, memory, copy_outputs=True)
        if report_path is not None:
            report_path.parent.mkdir(parents=True, exist_ok=True)
            report = _BatchReport(report_path)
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
                if report is not None:
                    report.append(flushed)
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
                report.close()
            except OSError as error:
                # Callers already failed fast; the closing bus still reports the loss.
                failure = RetryRequested(f"inference report could not be closed: {explain(error)}")
                with suppress(RuntimeError):
                    loop.call_soon_threadsafe(status, failure)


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
        self._inbox: queue.SimpleQueue[list[_LocalCall] | None] = queue.SimpleQueue()
        self._book = _FlightBook(ForwardError)
        self.failure: RetryRequested | None = None
        """Set by `close` when the thread failed after startup or outlived the deadline."""
        self._crash: RetryRequested | None = None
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
            if self._startup.done() and isinstance(error, RetryRequested):
                self._crash = self._crash or error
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
        self._book.bind(checkpoint)

    def submit(self, calls: Sequence[ForwardCall]) -> list[asyncio.Future[list[object]]]:
        return self._book.submit(calls, _pack_local_call, self._inbox.put)

    def _receive(self, reply: _LocalReply) -> None:
        if isinstance(reply, _PackedReply):
            started = time.monotonic()
            try:
                outcome = ForwardOutcome(reply.checkpoint, reply.payload.unpack())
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
            self._book.closed_error = _BusClosed()
        self._inbox.put(None)
        await asyncio.to_thread(self._thread.join, seconds_left())
        await asyncio.sleep(0)  # Let replies posted just before thread exit settle on the loop.
        if self._thread.is_alive():
            self.failure = RetryRequested("inference thread did not stop before the deadline")
        else:
            self._book.fail_all(self._book.closed_error)
            self.failure = self._crash
        return self._book.report()


async def open_local_bus(
    load: Function,
    *,
    max_batch: int,
    memory: int,
    checkout: str | None,
    artifacts: Path,
) -> LocalForwardBus:
    bus = LocalForwardBus(
        load, max_batch=max_batch, memory=memory, checkout=checkout, artifacts=artifacts
    )
    try:
        await bus.wait_until_ready()
    except BaseException:
        await bus.close()
        raise
    return bus
