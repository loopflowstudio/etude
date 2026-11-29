"""The one transport boundary between game code and loaded checkpoints.

`ForwardBus` takes `ForwardCall`s from a game process and resolves one future
per call with its outputs, or with `ForwardError`. Two transports implement it:
`LocalForwardBus` (an inference thread in the game process) and
`ShmForwardBus` (the shared agent process).

Both transports normalize buffer and CPU DLPack leaves on the producing
thread. Leaves are found inside lists, tuples, dicts and dataclass instances.
NumPy inputs can travel by pointer. `_FlightBook` owns their locks from
barrier staging through the reply, along with request IDs and transfer counts.
`freeze` protects the model's inputs.
Games exchanging plain values can run without importing NumPy.
"""

from __future__ import annotations

import asyncio
import copy
import importlib
import sys
import time
from collections.abc import Callable, Iterator, Sequence
from dataclasses import dataclass, field, fields, is_dataclass
from types import ModuleType
from typing import TYPE_CHECKING, Literal, Protocol

from etude.errors import RetryRequested, explain
from etude.records import Record

if TYPE_CHECKING:
    from numpy import ndarray

    from etude.checkpoints import CheckpointRef
    from etude.eval.agents import ForwardError

_PLAIN = (type(None), bool, int, float, complex, str, bytes, bytearray)


class _BusClosed(RetryRequested):
    """Normal shutdown discarded an outstanding call."""

    def __init__(self) -> None:
        super().__init__("forward bus is closed")


@dataclass(frozen=True)
class ForwardCall:
    """One merged forward request: a checkpoint key and its inputs."""

    checkpoint: str  # Key registered by bind().
    inputs: list[object]
    rows: int


@dataclass(frozen=True)
class ForwardOutcome:
    """Transport-neutral result of a checkpoint forward (no wire id)."""

    checkpoint: str
    result: list[object] | ForwardError | RetryRequested


class BusReport(Record):
    """What one game process's bus moved and how.

    `arrays` went by pointer. `arrays_copied` and `copied_bytes` count
    game-side layout or conversion copies. `pickled` and `pickled_bytes`
    count pickled requests and their in-band bytes. `wire_bytes` and
    `shared_bytes` count socket traffic and arena payloads in both directions.
    """

    calls: int = 0
    answers: int = 0
    arrays: int = 0
    arrays_copied: int = 0
    pickled: int = 0
    pickled_bytes: int = 0
    copied_bytes: int = 0
    wire_bytes: int = 0
    shared_bytes: int = 0
    fallback_calls: int = 0
    handoff_seconds: float = 0.0
    round_trip_seconds: float = 0.0


class ForwardBus(Protocol):
    @property
    def failure(self) -> Exception | None:
        """Process-level failure observed by the time the bus closes."""

    @property
    def flight(self) -> Flight:
        """The bus's lock ledger, also used by the game before submitting a batch."""

    def bind(self, checkpoint: CheckpointRef) -> None:
        """Make `checkpoint` callable by key; binding twice is a no-op."""

    def submit(self, calls: Sequence[ForwardCall]) -> list[asyncio.Future[list[object]]]:
        """Send `calls` as one unit, holding inputs read-only even if an await is cancelled."""

    async def close(self) -> BusReport: ...


@dataclass(frozen=True)
class Normalized:
    """Game inputs with non-NumPy array leaves materialized as owned ndarrays."""

    values: list[object]
    copied_bytes: int
    owned_ids: frozenset[int]


def _numpy() -> ModuleType | None:
    return sys.modules.get("numpy")


def _non_cpu_error(
    value: object, direction: Literal["input", "output"], cause: Exception | None = None
) -> ValueError:
    where = (
        "move model outputs to CPU/NumPy in load() before returning"
        if direction == "output"
        else "move game inputs to CPU/NumPy before calling forward()"
    )
    detail = f": {cause}" if cause is not None else ""
    return ValueError(
        f"cannot convert {type(value).__qualname__} to a CPU numpy array; {where}{detail}"
    )


def _as_array(
    value: object,
    direction: Literal["input", "output"],
) -> ndarray | None:
    """A buffer, else CPU DLPack, exporter as an owned ndarray; reject non-CPU tensors."""
    try:
        view = memoryview(value)  # type: ignore[arg-type]  # Probing the buffer protocol.
    except (TypeError, BufferError):
        if isinstance(value, type):
            return None
        has_dlpack = callable(getattr(value, "__dlpack__", None))
        has_cuda = getattr(value, "__cuda_array_interface__", None) is not None
        if not has_dlpack and not has_cuda:
            return None
        if not has_dlpack:
            raise _non_cpu_error(value, direction) from None
        np = importlib.import_module("numpy")
        try:
            array = np.from_dlpack(value)
        except (BufferError, RuntimeError, TypeError, ValueError) as error:
            raise _non_cpu_error(value, direction, error) from error
        owned: ndarray = np.array(array, copy=True, order="C")
    else:
        np = importlib.import_module("numpy")
        try:
            owned = np.array(view, copy=True, order="C")
        finally:
            view.release()
    return owned


def _normalize(
    values: list[object], *, copy_arrays: bool = False, copied: list[ndarray] | None = None
) -> list[object]:
    """Convert array leaves, retaining containers that have no converted descendants."""
    active: set[int] = set()
    leaves: dict[int, object] = {}
    cyclic = False

    def visit(item: object) -> object:
        nonlocal cyclic
        kind = type(item)
        if kind in _PLAIN:
            return item
        key = id(item)
        if key in active:
            cyclic = True
            return item
        if kind in (list, tuple, dict) or (is_dataclass(item) and not isinstance(item, type)):
            active.add(key)
            try:
                return visit_container(item)
            finally:
                active.remove(key)
        if key not in leaves:
            np = _numpy()
            if np is not None and isinstance(item, np.ndarray):
                array = None
                if copy_arrays or (copied is not None and item.flags.writeable):
                    # Preserve ndarray subclasses, including masked arrays' masks.
                    array = np.array(item, copy=True, order="C", subok=True)
            else:
                array = _as_array(item, "output" if copied is None else "input")
            leaves[key] = item if array is None else array
            if array is not None and copied is not None:
                copied.append(array)
        return leaves[key]

    def visit_container(item: object) -> object:
        if type(item) is list or type(item) is tuple:
            items = [visit(child) for child in item]
            if all(new is old for new, old in zip(items, item, strict=True)):
                return item
            return items if type(item) is list else tuple(items)
        if type(item) is dict:
            entries = {name: visit(child) for name, child in item.items()}
            return item if all(child is item[name] for name, child in entries.items()) else entries
        changed: dict[str, object] = {}
        for each in fields(item):  # type: ignore[arg-type]  # The caller checked the dataclass.
            original = getattr(item, each.name)
            normalized = visit(original)
            if normalized is not original:
                changed[each.name] = normalized
        if not changed:
            return item
        # Preserve frozen, slotted and init=False fields without running __post_init__.
        replaced = copy.copy(item)
        for name, child in changed.items():
            object.__setattr__(replaced, name, child)
        return replaced

    results = []
    for item in values:
        cyclic = False
        leaves.clear()
        normalized = visit(item)
        # Reconnect back-edges to the normalized graph, reusing the converted array
        # leaves. The shallow copies made during discovery can still point at originals.
        if cyclic and normalized is not item:
            normalized = copy.deepcopy(item, leaves.copy())
        results.append(normalized)
    return results


def normalize_inputs(values: list[object]) -> Normalized:
    """Copy unlocked and non-NumPy array inputs on the game thread after locking."""
    copied: list[ndarray] = []
    normalized = _normalize(values, copied=copied)
    return Normalized(
        values=normalized,
        copied_bytes=sum(array.nbytes for array in copied),
        owned_ids=frozenset(map(id, copied)),
    )


def normalize_outputs(values: list[object], *, copy_arrays: bool = False) -> list[object]:
    """Materialize model outputs on the producing thread, copying ndarrays for local delivery."""
    return _normalize(values, copy_arrays=copy_arrays)


def arrays(value: object) -> Iterator[ndarray]:
    """Every ndarray leaf of a normalized value, visiting each container or dataclass once."""
    np = _numpy()
    if np is None:
        return
    pending = [value]
    visited: set[int] = set()
    while pending:
        item = pending.pop()
        if isinstance(item, np.ndarray):
            yield item
            continue
        if type(item) in _PLAIN or id(item) in visited:
            continue
        if type(item) in (list, tuple):
            visited.add(id(item))
            pending.extend(item)  # type: ignore[arg-type]
        elif type(item) is dict:
            visited.add(id(item))
            pending.extend(item.values())
        elif is_dataclass(item) and not isinstance(item, type):
            visited.add(id(item))
            pending.extend(getattr(item, each.name) for each in fields(item))


def freeze(inputs: list[object]) -> None:
    """Make every array the model will read read-only, on either transport."""
    for array in arrays(inputs):
        array.flags.writeable = False


@dataclass
class _ArrayLock:
    array: ndarray
    calls: int = 1
    waiting_views: dict[int, _ArrayLock] | None = None


@dataclass
class Flight:
    """Game-side arrays locked read-only while a forward holds them.

    Arrays with reversible flags are counted so each unlocks after its last
    answer. A released view stays read-only while its base is locked. Lock
    state is touched only on the game process's event loop.
    """

    _held: dict[int, _ArrayLock] = field(default_factory=dict)

    def lock(self, values: list[object]) -> list[ndarray]:
        locked: list[ndarray] = []
        try:
            for array in arrays(values):
                key = id(array)
                lock = self._held.get(key)
                if lock is None:
                    if not array.flags.writeable:
                        continue
                    base = array.base
                    if base is not None and id(base) not in self._held:
                        try:
                            # Some exporters cannot restore this flag even before it changes.
                            array.flags.writeable = True
                        except ValueError:
                            continue  # Normalization snapshots writable inputs.
                    array.flags.writeable = False
                    self._held[key] = _ArrayLock(array)
                else:
                    lock.calls += 1
                locked.append(array)
        except BaseException:
            # An author's dataclass field can raise after earlier leaves were locked.
            self.unlock(locked)
            raise
        return locked

    def unlock(self, locked: list[ndarray]) -> None:
        for array in locked:
            lock = self._held[id(array)]
            lock.calls -= 1
            if not lock.calls:
                self._restore(lock)

    def _restore(self, lock: _ArrayLock) -> None:
        key = id(lock.array)
        base = self._held.get(id(lock.array.base))
        if base is not None:
            if base.waiting_views is None:
                base.waiting_views = {}
            base.waiting_views[key] = lock
            return
        lock.array.flags.writeable = True
        del self._held[key]
        if lock.waiting_views is not None:
            for view in lock.waiting_views.values():
                if not view.calls:
                    self._restore(view)


@dataclass
class _Flight:
    id: int
    checkpoint: str
    future: asyncio.Future[list[object]]
    locked: list[ndarray]
    sent_at: float
    release: Callable[[], None] | None = None


type _FlightError = BaseException | Callable[[str], BaseException]


@dataclass(frozen=True)
class PackedCall[Payload]:
    """One transport request and the input transfers needed to encode it."""

    payload: Payload
    arrays: int = 0
    arrays_copied: int = 0
    copied_bytes: int = 0
    pickled_bytes: int | None = None
    shared_bytes: int = 0
    release: Callable[[], None] | None = None


type _Pack[Payload] = Callable[[int, CheckpointRef, Normalized, int], PackedCall[Payload]]


class _FlightBook:
    """Game-loop owner of checkpoint bindings, input locks, futures and transfer counts."""

    def __init__(self, make_error: Callable[[str, str], BaseException]) -> None:
        self._make_error = make_error
        self.flight = Flight()
        self._checkpoints: dict[str, CheckpointRef] = {}
        self._next_id = 0
        self._in_flight: dict[int, _Flight] = {}
        self.closed_error: _FlightError | None = None
        self._calls = 0
        self._answers = 0
        self._arrays = 0
        self._arrays_copied = 0
        self._copied_bytes = 0
        self._pickled = 0
        self._pickled_bytes = 0
        self._shared_bytes = 0
        self._fallback_calls = 0
        self._handoff_seconds = 0.0
        self._round_trip_seconds = 0.0

    def bind(self, checkpoint: CheckpointRef) -> None:
        self._checkpoints.setdefault(checkpoint.key, checkpoint)

    def submit[Payload](
        self,
        calls: Sequence[ForwardCall],
        pack: _Pack[Payload],
        send: Callable[[list[Payload]], None],
    ) -> list[asyncio.Future[list[object]]]:
        if not calls:
            return []
        loop = asyncio.get_running_loop()
        futures: list[asyncio.Future[list[object]]] = [loop.create_future() for _ in calls]
        if self.closed_error is not None:
            for call, future in zip(calls, futures, strict=True):
                error = self.closed_error
                future.set_exception(
                    error if isinstance(error, BaseException) else error(call.checkpoint)
                )
            return futures

        # Reject an unbound batch before taking any locks or invoking author codecs.
        for call in calls:
            if call.checkpoint not in self._checkpoints:
                raise KeyError(f"checkpoint {call.checkpoint} is not bound")

        started = time.monotonic()
        try:
            payloads = self._prepare(calls, futures, pack, started)
            # Once sending starts a recipient may own these inputs, even on interruption.
            if payloads:
                send(payloads)
            return futures
        finally:
            self.add_handoff(time.monotonic() - started)

    def _prepare[Payload](
        self,
        calls: Sequence[ForwardCall],
        futures: list[asyncio.Future[list[object]]],
        pack: _Pack[Payload],
        started: float,
    ) -> list[Payload]:
        staged: list[_Flight] = []
        packets: list[PackedCall[Payload]] = []
        try:
            for call, future in zip(calls, futures, strict=True):
                self._next_id += 1
                entry = _Flight(
                    self._next_id, call.checkpoint, future, self.flight.lock(call.inputs), started
                )
                staged.append(entry)
                try:
                    packet = pack(
                        entry.id,
                        self._checkpoints[call.checkpoint],
                        normalize_inputs(call.inputs),
                        call.rows,
                    )
                except Exception as error:
                    self.flight.unlock(staged.pop().locked)
                    future.set_exception(
                        self._make_error(
                            call.checkpoint,
                            f"agent {call.checkpoint}: could not encode inputs: {explain(error)}",
                        )
                    )
                else:
                    entry.release = packet.release
                    packets.append(packet)
            for entry in staged:
                self._in_flight[entry.id] = entry
            payloads = [packet.payload for packet in packets]
        except BaseException:
            for entry in staged:
                self._in_flight.pop(entry.id, None)
                self._release(entry)
            # Submission raised before returning any futures to their callers.
            for future in futures:
                if future.done() and not future.cancelled():
                    future.exception()
            raise
        self._calls += len(packets)
        for packet in packets:
            self._arrays += packet.arrays
            self._arrays_copied += packet.arrays_copied
            self._copied_bytes += packet.copied_bytes
            if packet.pickled_bytes is not None:
                self._pickled += 1
                self._pickled_bytes += packet.pickled_bytes
            self._shared_bytes += packet.shared_bytes
        return payloads

    def add_handoff(self, seconds: float, *, shared_bytes: int = 0, fallback: bool = False) -> None:
        self._handoff_seconds += seconds
        self._shared_bytes += shared_bytes
        self._fallback_calls += fallback

    def _release(self, entry: _Flight) -> None:
        self.flight.unlock(entry.locked)
        if entry.release is not None:
            entry.release()

    def deliver(self, request_id: int, outcome: ForwardOutcome) -> None:
        entry = self._in_flight.get(request_id)
        if entry is None:
            return
        if entry.checkpoint != outcome.checkpoint:
            raise ValueError("forward reply belongs to a different checkpoint")
        del self._in_flight[request_id]
        self._release(entry)
        self._answers += 1
        self._round_trip_seconds += time.monotonic() - entry.sent_at
        future = entry.future
        if future.done():
            return
        if isinstance(outcome.result, list):
            future.set_result(outcome.result)
        else:
            # Awaiting the reply attaches a traceback. Keep it off the inference
            # owner's cached failure and off replies used by other calls.
            future.set_exception(copy.copy(outcome.result))

    def fail_all(self, error: _FlightError) -> None:
        if self.closed_error is None:
            self.closed_error = error
        for entry in self._in_flight.values():
            self._release(entry)
            if not entry.future.done():
                entry.future.set_exception(
                    error if isinstance(error, BaseException) else error(entry.checkpoint)
                )
        self._in_flight.clear()

    def report(self, *, wire_bytes: int = 0) -> BusReport:
        return BusReport(
            calls=self._calls,
            answers=self._answers,
            arrays=self._arrays,
            arrays_copied=self._arrays_copied,
            pickled=self._pickled,
            pickled_bytes=self._pickled_bytes,
            copied_bytes=self._copied_bytes,
            wire_bytes=wire_bytes,
            shared_bytes=self._shared_bytes,
            fallback_calls=self._fallback_calls,
            handoff_seconds=self._handoff_seconds,
            round_trip_seconds=self._round_trip_seconds,
        )
