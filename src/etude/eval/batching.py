"""Checkpoint batching for shared inference and the direct inference thread.

_Batches owns loading, eviction and queued requests. Each request prepares
its reply before any reply from the same forward can be delivered.
"""

from __future__ import annotations

import sys
import time
from collections import deque
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING

from etude.call import Function
from etude.errors import RetryRequested, explain
from etude.eval.agents import ForwardError, LoaderImportError
from etude.eval.bus import ForwardOutcome, freeze, normalize_outputs
from etude.eval.forwards import Forwards
from etude.records import Record

if TYPE_CHECKING:
    from etude.checkpoints import CheckpointRef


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
    encode: Callable[[int, ForwardOutcome], Encoded]
    peer: object | None
    id: int
    checkpoint: CheckpointRef
    inputs: list[object]
    rows: int
    receive_seconds: float


def _failed_outcome(checkpoint: str, error: Exception) -> ForwardOutcome:
    detail = f"agent {checkpoint}: {explain(error)}"
    return ForwardOutcome(
        checkpoint,
        RetryRequested(detail)
        if isinstance(error, RetryRequested)
        else ForwardError(checkpoint, detail),
    )


class _Batches[Encoded]:
    """Single-thread ownership of loaded agents and queued per-checkpoint requests."""

    def __init__(
        self,
        load: Callable[..., object],
        max_batch: int,
        memory: int,
        *,
        copy_outputs: bool = False,
    ) -> None:
        self.forwards = Forwards(load, memory)
        self.max_batch = max_batch
        self._copy_outputs = copy_outputs
        self.pending: dict[str, deque[_Pending[Encoded]]] = {}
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
        *,
        encode: Callable[[int, ForwardOutcome], Encoded],
        peer: object | None = None,
    ) -> None:
        self.pending.setdefault(checkpoint.key, deque()).append(
            _Pending(reply, encode, peer, request_id, checkpoint, inputs, rows, receive_seconds)
        )

    def drop_peer(self, peer: object) -> None:
        for key, items in list(self.pending.items()):
            remaining = deque(item for item in items if item.peer is not peer)
            if remaining:
                self.pending[key] = remaining
            else:
                del self.pending[key]

    def _encode_batch(
        self, outcome: ForwardOutcome, batch: list[_Pending[Encoded]]
    ) -> list[Encoded]:
        if not isinstance(outcome.result, list):
            return [item.encode(item.id, outcome) for item in batch]
        replies = []
        offset = 0
        for item in batch:
            end = offset + len(item.inputs)
            part = ForwardOutcome(outcome.checkpoint, outcome.result[offset:end])
            try:
                reply = item.encode(item.id, part)
            except Exception as error:
                key = outcome.checkpoint
                reply = item.encode(
                    item.id,
                    ForwardOutcome(
                        key,
                        ForwardError(
                            key, f"agent {key}: could not encode outputs: {explain(error)}"
                        ),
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
            if isinstance(outcome.result, list):
                try:
                    outputs.extend(normalize_outputs(outcome.result, copy_arrays=copy_arrays))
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
            if not isinstance(outcome.result, list):
                return outcome, observations
        return ForwardOutcome(key, outputs), observations

    def flush(self, queue_wait_seconds: float = 0.0) -> list[Batch]:
        """Serve one batch of up to `max_batch` rows per ready checkpoint."""
        observations: list[Batch] = []
        remaining_wait = queue_wait_seconds
        for key in list(self.pending):
            items = self.pending.get(key)
            if items is None:
                continue
            batch = [items.popleft()]
            rows = batch[0].rows
            while items and rows + items[0].rows <= self.max_batch:
                batch.append(items.popleft())
                rows += batch[-1].rows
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


class _BatchReport:
    """A JSON array that can be closed after an interrupted append."""

    def __init__(self, path: Path) -> None:
        self.file = path.open("w")
        self._end = 0
        try:
            self.file.write("[")
            self._end = self.file.tell()
        except BaseException:
            self.close()
            raise

    def append(self, batches: Sequence[Batch]) -> None:
        prefix = "," if self._end > 1 else ""
        self.file.write(prefix + ",".join(batch.model_dump_json() for batch in batches))
        self.file.flush()
        self._end = self.file.tell()

    def close(self) -> None:
        # A partial batch must never become part of the retained JSON array.
        with self.file:
            self.file.seek(self._end)
            self.file.write("]" if self._end else "[]")
            self.file.truncate()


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
