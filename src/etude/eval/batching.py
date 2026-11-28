"""The agent process's zero-delay batching loop and durable batch observations.

`_Batches` owns pending requests; `Forwards` owns loading and byte-based eviction.
`_run_agents` imports the authored loader and records batches as frozen Pydantic
records; game processes never import this module.
"""

from __future__ import annotations

import selectors
import signal
import socket
import sys
import time
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from multiprocessing.connection import Connection
from pathlib import Path
from types import FrameType
from typing import NoReturn, cast

from etude.call import Function
from etude.errors import RetryRequested, explain
from etude.eval.agents import (
    Answer,
    CheckpointRequest,
    ForwardFailure,
    ForwardResult,
    decode_requests,
    encode_answer,
    recv_frame,
    send_frame,
)
from etude.eval.forwards import Forwards
from etude.records import Record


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
class _Pending:
    peer: socket.socket
    request: CheckpointRequest
    receive_seconds: float


def _responses(
    key: str, result: ForwardResult, batch: list[_Pending]
) -> list[tuple[bytes, memoryview]]:
    responses: list[tuple[bytes, memoryview]] = []
    offset = 0
    for item in batch:
        stop = offset + len(item.request.inputs)
        part = result if isinstance(result, ForwardFailure) else result[offset:stop]
        responses.append(encode_answer(Answer(item.request.id, key, part)))
        offset = stop
    return responses


class _Batches:
    """Single-thread ownership of loaded agents and queued per-checkpoint requests."""

    def __init__(
        self,
        load: Callable[..., object],
        max_batch: int,
        memory: int,
    ) -> None:
        self.forwards = Forwards(load, memory, max_batch)
        self.max_batch = max_batch
        self.pending: dict[str, list[_Pending]] = {}
        self.batches = 0
        self.rows = 0

    @property
    def loads(self) -> int:
        return self.forwards.loads

    def add(
        self,
        peer: socket.socket,
        requests: Sequence[CheckpointRequest],
        receive_seconds: float = 0.0,
    ) -> None:
        for request in requests:
            pending = _Pending(peer, request, receive_seconds / len(requests))
            self.pending.setdefault(request.checkpoint.key, []).append(pending)

    def _forward(
        self, key: str, batch: list[_Pending], rows: int
    ) -> tuple[ForwardResult, list[Batch]]:
        checkpoint = batch[0].request.checkpoint
        inputs = [item for pending in batch for item in pending.request.inputs]
        answer = self.forwards.answer(checkpoint, inputs, self.pending.keys(), rows=rows)
        observations: list[Batch] = []
        for index, forwarded in enumerate(answer.batches):
            if forwarded.loads:
                print(f"etude: agents: loaded {key}", file=sys.stderr, flush=True)
            observations.append(
                Batch(
                    checkpoint=key,
                    rows=forwarded.rows,
                    requests=len(batch) if index == 0 else 0,
                    queue_wait_seconds=0.0,
                    receive_seconds=0.0,
                    load_seconds=forwarded.load_seconds,
                    forward_seconds=forwarded.forward_seconds,
                    encode_seconds=0.0,
                    send_seconds=0.0,
                    forward_calls=forwarded.calls,
                    loads=forwarded.loads,
                )
            )
        return answer.result, observations

    def flush(self, queue_wait_seconds: float = 0.0) -> list[Batch]:
        """Flush ready requests by checkpoint, batching up to `max_batch` rows."""
        observations: list[Batch] = []
        remaining_wait = queue_wait_seconds
        for key, items in list(self.pending.items()):
            batch: list[_Pending] = []
            rows = 0
            for item in items:
                if batch and rows + item.request.rows > self.max_batch:
                    break
                batch.append(item)
                rows += item.request.rows
            del items[: len(batch)]
            if not items:
                del self.pending[key]
            answer, forwarded = self._forward(key, batch, rows)
            started = time.monotonic()
            responses = _responses(key, answer, batch)
            encode_seconds = time.monotonic() - started
            receive_seconds = sum(p.receive_seconds for p in batch)
            started = time.monotonic()
            for item, response in zip(batch, responses, strict=True):
                try:
                    send_frame(item.peer, *response)
                except (OSError, EOFError):
                    pass  # The game may have been cancelled at its deadline.
            send_seconds = time.monotonic() - started
            forwarded[0] = forwarded[0].model_copy(
                update={
                    "queue_wait_seconds": remaining_wait,
                    "receive_seconds": receive_seconds,
                    "encode_seconds": encode_seconds,
                    "send_seconds": send_seconds,
                }
            )
            self.rows += sum(batch.rows for batch in forwarded)
            self.batches += len(forwarded)
            observations.extend(forwarded)
            remaining_wait = 0.0
        return observations


def _terminate(signum: int, frame: FrameType | None) -> NoReturn:
    raise SystemExit(128 + signum)


def _run_agents(
    address: str,
    load: Function,
    checkout: str | None,
    max_batch: int,
    memory: int,
    control: Connection,
    artifacts: str,
) -> None:
    try:
        loader = load.load(checkout)
    except Exception as error:
        detail = explain(error)
        control.send(
            RetryRequested(detail) if isinstance(error, RetryRequested) else RuntimeError(detail)
        )
        return

    batches = _Batches(loader, max_batch, memory)
    peers: list[socket.socket] = []
    report = Path(artifacts, "batches.json").open("w")
    report.write("[")
    report_end = report.tell()
    wait_seconds = 0.0
    try:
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
                        started = time.monotonic()
                        try:
                            requests: list[CheckpointRequest] = []
                            for request in decode_requests(recv_frame(peer)):
                                if isinstance(request, Answer):
                                    send_frame(peer, *encode_answer(request))
                                else:
                                    requests.append(request)
                        except (EOFError, OSError):
                            selector.unregister(peer)
                            peer.close()
                            peers.remove(peer)
                        else:
                            batches.add(peer, requests, time.monotonic() - started)
                flushed = batches.flush(wait_seconds)
                if flushed:
                    wait_seconds = 0.0
                    report.write(
                        ("," if report_end > 1 else "")
                        + ",".join(batch.model_dump_json() for batch in flushed)
                    )
                    report_end = report.tell()
    finally:
        signal.signal(signal.SIGTERM, signal.SIG_IGN)
        # A signal can interrupt an append. Close the array at its last complete flush.
        report.seek(report_end)
        report.write("]")
        report.truncate()
        report.close()
        for peer in peers:
            peer.close()
        print(
            f"etude: agents: stopped; {batches.loads} checkpoints loaded, {batches.rows} rows in {batches.batches} batches",
            file=sys.stderr,
            flush=True,
        )
