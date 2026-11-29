"""Game-process event loop, forward submission and match streaming.

Each spawned game process runs one `asyncio` event loop consuming one or more
tournament streams (`MatchStream[Rules]`) over its parent pipe. `play_many`
consumes `MatchStream` directly and submits forwards eagerly on call; Etude drives
`async def play` as bounded match tasks behind a zero-delay forward barrier.
Both share one `ForwardBus` (`LocalForwardBus` or `SocketForwardBus`) and send
each finished match to the parent for storage.
"""

from __future__ import annotations

import asyncio
import builtins
import inspect
import os
import sys
import threading
import time
import typing
from collections.abc import (
    AsyncGenerator,
    AsyncIterator,
    Awaitable,
    Callable,
    Generator,
    Iterator,
    Mapping,
    Sequence,
)
from contextlib import aclosing, contextmanager, suppress
from contextvars import ContextVar
from copy import copy
from dataclasses import dataclass, field
from functools import cached_property, lru_cache, partial
from multiprocessing.connection import Connection
from multiprocessing.reduction import ForkingPickler
from operator import index
from pathlib import Path
from types import ModuleType
from typing import TYPE_CHECKING, Generic, SupportsIndex, cast

from pydantic import BaseModel, Field, TypeAdapter

from etude.call import Function
from etude.errors import LauncherError, RetryRequested, SourceLocation, explain
from etude.eval.agents import (
    Forward,
    ForwardError,
    LoaderImportError,
    LoadFailure,
    SocketForwardBus,
)
from etude.eval.bus import BusReport, ForwardBus, ForwardCall, _BusClosed
from etude.eval.composition import build_agents
from etude.eval.records import Config, Match, _MatchConfig, as_config
from etude.eval.resources import Resources, seconds_left
from etude.eval.result import Result, Tables
from etude.records import Record
from etude.stopping import _ignore_interrupt

__all__ = ("MatchStream",)

if TYPE_CHECKING:
    from numpy import ndarray

    from etude.checkpoints import CheckpointRef
    from etude.eval.batching import LocalForwardBus

MAX_GAME_IMPORTS = 256
_HEAVY = frozenset({"torch", "jax", "tensorflow", "mlx"})
GAME_IMPORT_FIX = (
    "define your game function in a lightweight module and move the import to load's module"
)

# Per-match ForwardError tracker for `play` tasks so caught forward errors still fail the match.
_match_errors: ContextVar[list[ForwardError] | None] = ContextVar("_match_errors", default=None)


class Imports(Record):
    pid: int
    module: str
    count: int
    total: int
    heavy: tuple[str, ...]
    importer: str | None
    file: Path | None = None
    line: int | None = None

    def warning(self, *, count_limit: bool = True) -> str | None:
        if not self.heavy and (not count_limit or self.count <= MAX_GAME_IMPORTS):
            return None
        reason = (
            f"imported {', '.join(self.heavy)}" if self.heavy else f"loaded {self.count} modules"
        )
        return f"game module {self.module}: {reason} via {self.importer or self.module}"


class GameReport(Record):
    """One game process's startup imports and measured work, including every sent outcome."""

    pid: int
    tournaments: tuple[str, ...]
    imports: Imports
    matches: int
    wall_seconds: float
    bus: BusReport = Field(default_factory=BusReport)


# Checkpoint load errors and inference retries need scheduler action even if caught by play.
type InferenceFailure = ForwardError | RetryRequested


@dataclass(frozen=True)
class Assign:
    """The next tournament stream for a game process."""

    tournament: str
    function: Function
    streaming: bool
    target_matches: int
    uses_checkpoints: bool
    code: dict[str, Function] = field(default_factory=dict)


@dataclass(frozen=True)
class Stop:
    """Finish the game process after its last stream."""


@dataclass(frozen=True)
class Take:
    count: int


@dataclass(frozen=True)
class Grant:
    """Matches for this take and whether this stream can request more."""

    matches: tuple[Match, ...]
    drained: bool


@dataclass(frozen=True)
class Outcome:
    match_key: str
    result: Tables | Result | None
    seconds: float
    error: BaseException | None = None
    inference_failures: tuple[InferenceFailure, ...] = ()
    refused: bool = False


@dataclass(frozen=True)
class StreamEnd:
    error: BaseException | None = None
    inference_failures: tuple[InferenceFailure, ...] = ()
    startup_failed: bool = False


@dataclass(frozen=True)
class GameEnd:
    report: GameReport
    error: BaseException | None = None
    inference_failures: tuple[InferenceFailure, ...] = ()


@dataclass(frozen=True)
class _TakenMatch:
    match: Match  # Keep the object alive while its id identifies the grant.
    scheduled_key: str
    started: float

    @cached_property
    def authored_key(self) -> str:
        return self.match.key


class MatchStream(Generic[_MatchConfig]):  # noqa: UP046  # Python 3.12 lacks PEP 696 default syntax.
    """One tournament stream's match grants and the seats built for them."""

    def __init__(
        self,
        request: Callable[[int], Awaitable[Grant]],
        kind: type[Match[_MatchConfig]],
        bind: Callable[[CheckpointRef], Forward] | None,
        build: Callable[[object, Mapping[str, Forward]], object] | None,
        *,
        target_matches: int,
        code: Mapping[str, Forward] | None = None,
    ) -> None:
        self._request = request
        self._kind = kind
        self._bind = bind
        self._build = build
        self._code = code or {}
        self._target_matches = target_matches
        self._drained = False
        # A short grant while holding matches means this stream is at its
        # share; the parent cannot grant more until a held match finishes.
        self._at_share = False
        self._take_lock = asyncio.Lock()
        self._held: dict[int, _TakenMatch] = {}

    @property
    def target_matches(self) -> int:
        """Suggested matches to hold at once, capped at `max_batch` for checkpoint tournaments."""
        return self._target_matches

    async def take(self, count: int) -> list[tuple[Match[_MatchConfig], Sequence[object]]]:
        """Request up to `count` matches. An empty grant can leave held matches to play."""
        if count <= 0:
            return []
        async with self._take_lock:
            if self._drained or self._at_share:
                return []
            grant = await self._request(count)
            self._drained = grant.drained
            # A short grant means the parent stopped at this stream's share.
            self._at_share = (
                not grant.drained
                and len(grant.matches) < count
                and bool(grant.matches or self._held)
            )
        seats: list[tuple[Match[_MatchConfig], Sequence[object]]] = []
        for match in grant.matches:
            if self._kind is Match:
                authored = cast(Match[_MatchConfig], match)
            else:
                authored = self._kind.model_validate_json(match.model_dump_json())
            # Config validation can fill defaults. Retain the parent's scheduled key.
            self._held[id(authored)] = _TakenMatch(authored, match.key, time.monotonic())
            seats.append(
                (authored, build_agents(match.players, self._bind, self._build, self._code))
            )
        return seats

    def _release(self, match: Match) -> _TakenMatch:
        self._at_share = False
        taken = self._held.pop(id(match), None)
        if taken is not None:
            return taken
        if isinstance(match, Match):
            identity = match.key
            matching = [key for key, held in self._held.items() if held.authored_key == identity]
            if len(matching) == 1:
                return self._held.pop(matching[0])
        else:
            identity = type(match).__name__
        raise ValueError(
            f"play_many yielded an unknown, ambiguous or already-yielded match: {identity}"
        )


type Play = Callable[..., Awaitable[Tables | Result]]
type PlayMany = Callable[..., AsyncIterator[tuple[Match, Tables | Result | Exception]]]
type _Outcomes = AsyncGenerator[tuple[Match, object]]


@dataclass(frozen=True)
class _PlayFailure:
    """A raised play exception, distinct from an invalid return value."""

    error: BaseException


@lru_cache(maxsize=128)
def _match_type(play: Callable[..., object], *, streaming: bool = False) -> type[Match]:
    authored = inspect.unwrap(play)
    fix = (
        "async def play_many(matches: MatchStream[Rules]) -> AsyncIterator[tuple[Match, Tables]]:"
        if streaming
        else "async def play(match: Match[Rules], agents: Sequence[Forward]) -> Tables:"
    )
    if streaming:
        if not inspect.isasyncgenfunction(authored):
            raise LauncherError(
                "play_many must be an async def generator that yields outcomes",
                fix=f"{fix}\n    yield match, tables",
                at=play,
            )
    elif not inspect.iscoroutinefunction(authored):
        raise LauncherError("play must be an async def function", fix=fix, at=play)
    parameters = list(inspect.signature(play).parameters.values())
    if len(parameters) != (1 if streaming else 2) or any(
        p.kind not in (inspect.Parameter.POSITIONAL_ONLY, inspect.Parameter.POSITIONAL_OR_KEYWORD)
        for p in parameters
    ):
        message = "play_many must take matches" if streaming else "play must take match and agents"
        raise LauncherError(message, fix=fix, at=play)
    hints = typing.get_type_hints(authored)
    if streaming:
        source = hints.get(parameters[0].name, MatchStream)
        if source is MatchStream:
            return Match
        if typing.get_origin(source) is not MatchStream:
            raise LauncherError(
                "play_many's parameter must be annotated with MatchStream[YourConfig]",
                fix=fix,
                at=play,
            )
        (config,) = typing.get_args(source)
        return Match[config]  # type: ignore[valid-type]  # Specialize from the author's annotation.
    kind = hints.get(parameters[0].name, Match)
    if not isinstance(kind, type) or not issubclass(kind, Match):
        raise LauncherError(
            "play's parameter must be annotated with Match[YourConfig]", fix=fix, at=play
        )
    return kind


def game_config(kind: type[Match], config: BaseModel | Mapping[str, object] | None) -> Config:
    """Validate and fill the defaults of the game author's config."""
    field = kind.model_fields["config"]
    adapter: TypeAdapter[BaseModel | Mapping[str, object]] = TypeAdapter(field.rebuild_annotation())
    return as_config(adapter.validate_python(as_config(config)))


@dataclass(frozen=True)
class _PendingCall:
    inputs: list[object]
    rows: int
    future: asyncio.Future[list[object]]
    locked: list[ndarray] = field(default_factory=list)

    def fail(self, error: BaseException) -> None:
        if not self.future.done():
            self.future.set_exception(error)
            # A stream can abandon its awaitable. A later await still raises this error.
            self.future.exception()


class _PendingAnswer:
    """Awaitable returned by `_BoundForward.__call__` without creating an unawaited coroutine."""

    def __init__(
        self, future: asyncio.Future[list[object]] | None, owner: _Forwarder | None = None
    ) -> None:
        self._future = future
        self._owner = owner

    async def _resolve(self) -> list[object]:
        if self._future is None:
            return []
        try:
            return await asyncio.wait_for(self._future, timeout=seconds_left())
        except TimeoutError as error:
            failure = RetryRequested("agent response exceeded the evaluation deadline")
            if self._owner is not None:
                self._owner.record_retry(failure)
            raise failure from error
        except ForwardError as error:
            tracker = _match_errors.get()
            if tracker is not None:
                tracker.append(error)
            raise

    def __await__(self) -> Generator[object, None, list[object]]:
        return self._resolve().__await__()


class _SingleAnswer:
    def __init__(self, pending: Awaitable[list[object]]) -> None:
        self._pending = pending

    async def _resolve(self) -> object:
        (answer,) = await self._pending
        return answer

    def __await__(self) -> Generator[object, None, object]:
        return self._resolve().__await__()


class _BoundForward:
    """Shared per-player handle inside one game process."""

    def __init__(self, submit: Callable[[list[object], int], _PendingAnswer]) -> None:
        self._submit = submit

    def __call__(self, inputs: list[object], *, rows: int | None = None) -> Awaitable[list[object]]:
        if not inputs:
            if rows:
                raise ValueError("rows must be 0 or omitted for empty inputs")
            return _PendingAnswer(None)
        count = len(inputs) if rows is None else rows
        if count < 1:
            raise ValueError("rows must be positive for non-empty inputs")
        return self._submit(list(inputs), count)

    def one(self, value: object) -> Awaitable[object]:
        return _SingleAnswer(self([value]))

    def batch(self, value: object, *, rows: int | None = None) -> Awaitable[object]:
        if rows is None:
            shape: object = getattr(value, "shape", None)
            if (
                not isinstance(shape, Sequence)
                or not shape
                or not isinstance(shape[0], SupportsIndex)
            ):
                raise ValueError("batch input needs a non-empty shape or an explicit rows=")
            rows = index(shape[0])
        return _SingleAnswer(self([value], rows=rows))


def _bind_code(key: str, function: Callable[..., object]) -> Forward:
    async def invoke(inputs: list[object]) -> list[object]:
        try:
            output = function(inputs)
            if inspect.isawaitable(output):
                output = await output
            if not isinstance(output, list) or len(output) != len(inputs):
                raise ValueError("baseline must return one output per input in a list")
            return cast(list[object], output)
        except RetryRequested:
            raise
        except Exception as error:
            raise ForwardError(key, explain(error)) from error

    def submit(inputs: list[object], rows: int) -> _PendingAnswer:
        task = asyncio.create_task(invoke(inputs))
        # An author may drop a pending request without awaiting its result.
        task.add_done_callback(lambda done: None if done.cancelled() else done.exception())
        return _PendingAnswer(task)

    return _BoundForward(submit)


class _Forwarder:
    """Barrier (`play`) or eager (`play_many`) forward submission in one game process."""

    def __init__(self, bus: ForwardBus, *, max_batch: int, eager: bool = False) -> None:
        self._bus = bus
        self.max_batch = max_batch
        self.eager = eager
        self._handles: dict[str, _BoundForward] = {}
        self._pending: dict[str, list[_PendingCall]] = {}
        self._failures: list[InferenceFailure] = []
        self._failed_checkpoints: set[str] = set()

    def record_retry(self, error: RetryRequested) -> None:
        self._failures.append(RetryRequested(str(error)))

    def bind(self, checkpoint: CheckpointRef) -> Forward:
        handle = self._handles.get(checkpoint.key)
        if handle is None:
            self._bus.bind(checkpoint)

            def submit(inputs: list[object], rows: int) -> _PendingAnswer:
                return _PendingAnswer(self.call(checkpoint.key, inputs, rows), self)

            handle = _BoundForward(submit)
            self._handles[checkpoint.key] = handle
        return handle

    def call(
        self, checkpoint: str, inputs: list[object], rows: int
    ) -> asyncio.Future[list[object]]:
        loop = asyncio.get_running_loop()
        future: asyncio.Future[list[object]] = loop.create_future()
        if self.eager:
            self._submit([(checkpoint, [_PendingCall(inputs, rows, future)])])
        else:
            pending = _PendingCall(inputs, rows, future, self._bus.flight.lock(inputs))
            if not self._pending:
                loop.call_soon(self._flush)
            self._pending.setdefault(checkpoint, []).append(pending)
        return future

    def clear_pending(self) -> None:
        """Release locks on calls that have not yet reached the bus."""
        for calls in self._pending.values():
            for call in calls:
                self._bus.flight.unlock(call.locked)
                call.future.cancel()
        self._pending.clear()

    def _chunks(self, calls: list[_PendingCall]) -> Iterator[list[_PendingCall]]:
        chunk: list[_PendingCall] = []
        rows = 0
        for call in calls:
            if chunk and rows + call.rows > self.max_batch:
                yield chunk
                chunk = []
                rows = 0
            chunk.append(call)
            rows += call.rows
        if chunk:
            yield chunk

    def _flush(self) -> None:
        groups = [
            (key, chunk) for key, calls in self._pending.items() for chunk in self._chunks(calls)
        ]
        self._pending.clear()
        if groups:
            self._submit(groups)

    def _submit(self, groups: list[tuple[str, list[_PendingCall]]]) -> None:
        calls = []
        for key, chunk in groups:
            if len(chunk) == 1:
                (call,) = chunk
                calls.append(ForwardCall(key, call.inputs, call.rows))
            else:
                inputs = [value for call in chunk for value in call.inputs]
                calls.append(ForwardCall(key, inputs, sum(call.rows for call in chunk)))
        try:
            futures = self._bus.submit(calls)
        except BaseException as error:
            for _, chunk in groups:
                self._deliver_failure(chunk, error)
            return
        finally:
            # Submit acquires its own references before the barrier releases
            # its references, so overlapping calls never unlock shared inputs.
            for _, chunk in groups:
                for call in chunk:
                    self._bus.flight.unlock(call.locked)
        for (_, chunk), bus_future in zip(groups, futures, strict=True):
            bus_future.add_done_callback(partial(self._on_answer, chunk))

    def _deliver_failure(self, chunk: list[_PendingCall], error: BaseException) -> None:
        if isinstance(error, LoadFailure):
            checkpoint = error.checkpoint
            failure = ForwardError(checkpoint, str(error))
            if checkpoint not in self._failed_checkpoints:
                self._failed_checkpoints.add(checkpoint)
                self._failures.append(failure)
            error = failure
        if isinstance(error, _BusClosed):
            error = RetryRequested(str(error))
        elif isinstance(error, RetryRequested):
            self.record_retry(error)
        for call in chunk:
            call.fail(copy(error) if isinstance(error, (ForwardError, RetryRequested)) else error)

    def _on_answer(
        self, chunk: list[_PendingCall], bus_future: asyncio.Future[list[object]]
    ) -> None:
        if bus_future.cancelled():
            return
        if (error := bus_future.exception()) is not None:
            self._deliver_failure(chunk, error)
            return
        outputs = bus_future.result()
        offset = 0
        for call in chunk:
            size = len(call.inputs)
            if not call.future.done():
                call.future.set_result(outputs[offset : offset + size])
            offset += size

    def drain_failures(self) -> tuple[InferenceFailure, ...]:
        fresh = tuple(self._failures)
        self._failures.clear()
        return fresh


def _portable_error(error: BaseException | None) -> BaseException | None:
    if error is None:
        return None
    try:
        ForkingPickler.dumps(error)
        return error
    except Exception:
        return RuntimeError(f"{type(error).__name__}: {error}")


async def _drive_play(
    play: Callable[[Match, Sequence[object]], Awaitable[Tables | Result]],
    matches: MatchStream,
    concurrency: int,
) -> _Outcomes:
    """Run async `play` tasks up to the stream's slot count and backfill each slot."""
    active: dict[asyncio.Task[Tables | Result], Match] = {}

    async def run_one(match: Match, agents: Sequence[object]) -> Tables | Result:
        errors: list[ForwardError] = []
        token = _match_errors.set(errors)
        try:
            result = await play(match, agents)
        except RetryRequested:
            raise
        except Exception:
            if errors:
                raise errors[0] from None
            raise
        finally:
            _match_errors.reset(token)
        if errors:
            raise errors[0]
        return result

    try:
        while True:
            if len(active) < concurrency:
                for match, agents in await matches.take(concurrency - len(active)):
                    active[asyncio.create_task(run_one(match, agents))] = match
            if not active:
                return
            done, _ = await asyncio.wait(active, return_when=asyncio.FIRST_COMPLETED)
            for task in [t for t in active if t in done]:
                match = active.pop(task)
                error = (
                    RetryRequested("game task was cancelled")
                    if task.cancelled()
                    else task.exception()
                )
                yield match, task.result() if error is None else _PlayFailure(error)
    finally:
        for task in active:
            task.cancel()
        if active:
            await asyncio.gather(*active, return_exceptions=True)


class ImportTracker:
    """Observe game imports on the calling thread in a game or check process."""

    def __init__(self) -> None:
        self._game_thread = threading.current_thread()
        self._before = frozenset(sys.modules)
        self._game_modules: set[str] = set()
        self._game_heavy: set[str] = set()
        self._first_importer: str | None = None
        self._first_location: SourceLocation | None = None
        self._paused = False
        self._original = builtins.__import__

    def __enter__(self) -> ImportTracker:
        builtins.__import__ = self._importing
        return self

    def __exit__(self, *_: object) -> None:
        builtins.__import__ = self._original

    @contextmanager
    def paused(self) -> Iterator[None]:
        """Exclude Etude's own lazy internal imports from game-side counts."""
        previous = self._paused
        self._paused = True
        try:
            yield
        finally:
            self._paused = previous

    def capture_loaded(self) -> None:
        """Include loaded modules before starting inference on another thread."""
        self._game_modules.update(set(sys.modules) - self._before)
        self._game_heavy.update(_HEAVY.intersection(sys.modules))

    def _importing(
        self,
        name: str,
        globals: Mapping[str, object] | None = None,
        locals: Mapping[str, object] | None = None,
        fromlist: Sequence[str] | None = (),
        level: int = 0,
    ) -> ModuleType:
        if self._paused or threading.current_thread() is not self._game_thread:
            return self._original(name, globals, locals, fromlist, level)
        top = name.split(".", 1)[0] if level == 0 else ""
        set_importer = top in _HEAVY and self._first_importer is None
        if set_importer:
            self._first_importer = str((globals or {}).get("__name__", "__main__"))
            frame = sys._getframe(1)
            if not frame.f_code.co_filename.startswith("<"):
                self._first_location = SourceLocation(
                    Path(frame.f_code.co_filename).resolve(), frame.f_lineno
                )
        try:
            module = self._original(name, globals, locals, fromlist, level)
        except BaseException:
            if set_importer:
                self._first_importer = None
                self._first_location = None
            raise
        if top in _HEAVY:
            self._game_heavy.add(top)
        if module.__name__ not in self._before:
            self._game_modules.add(module.__name__)
        if fromlist:
            for item in fromlist:
                sub = f"{module.__name__}.{item}"
                if sub in sys.modules and sub not in self._before:
                    self._game_modules.add(sub)
        return module

    def report(self, modules: str) -> Imports:
        location = self._first_location
        return Imports(
            pid=os.getpid(),
            module=modules,
            count=len(self._game_modules),
            total=len(sys.modules),
            heavy=tuple(sorted(self._game_heavy)),
            importer=self._first_importer,
            file=location.file if location is not None else None,
            line=location.line if location is not None else None,
        )


async def _serve_streams(
    pipe: Connection,
    *,
    agents: str | None,
    checkout: str | None,
    build: Function | None,
    load: Function | None,
    checkpoint_bytes: int,
    max_batch: int,
    artifacts: Path | None,
    imports: ImportTracker,
) -> None:
    started = time.monotonic()
    loop = asyncio.get_running_loop()
    bus: ForwardBus | None = None
    direct: LocalForwardBus | None = None
    inference_started = False
    bus_report = BusReport()
    forwarder: _Forwarder | None = None
    outcomes_sent = 0
    drained = Grant(matches=(), drained=True)
    tournaments: list[str] = []
    modules: dict[str, None] = {}
    assignments: asyncio.Queue[Assign | Stop] = asyncio.Queue()
    pending_grant: asyncio.Future[Grant] | None = None
    parent_closed = False

    async def close_bus() -> None:
        nonlocal bus, bus_report, direct
        if forwarder is not None:
            forwarder.clear_pending()
        if bus is not None:
            active, bus = bus, None
            bus_report = await active.close()
            # Let `fail_all` callbacks run so inference failures drain and unawaited
            # futures settle before process exit.
            await asyncio.sleep(0)
        if direct is not None:
            # A direct inference thread that failed after startup (or outlived the
            # deadline) fails the process, as the shared agent's exit status does.
            owner, direct = direct, None
            if owner.failure is not None:
                raise owner.failure

    def drain_failures() -> tuple[InferenceFailure, ...]:
        return forwarder.drain_failures() if forwarder else ()

    def on_pipe_readable() -> None:
        nonlocal parent_closed
        try:
            message = pipe.recv()
        except (EOFError, OSError):
            parent_closed = True
            loop.remove_reader(pipe.fileno())
            if pending_grant is not None and not pending_grant.done():
                pending_grant.set_result(drained)
            message = Stop()
        if isinstance(message, Grant):
            if pending_grant is not None and not pending_grant.done():
                pending_grant.set_result(message)
        else:
            assignments.put_nowait(message)

    async def request_grant(count: int) -> Grant:
        nonlocal pending_grant
        if parent_closed:
            return drained
        future: asyncio.Future[Grant] = loop.create_future()
        pending_grant = future
        try:
            pipe.send(Take(count))
            return await future
        except (EOFError, OSError):
            return drained
        finally:
            pending_grant = None

    process_error: BaseException | None = None
    starting = True
    loop.add_reader(pipe.fileno(), on_pipe_readable)
    try:
        build_hook: Callable[[object, Mapping[str, Forward]], object] | None = None
        build_error: Exception | None = None
        if build is not None:
            try:
                build_hook = cast(
                    Callable[[object, Mapping[str, Forward]], object], build.load(checkout)
                )
            except RetryRequested:
                raise
            except Exception as load_error:
                build_error = load_error
        starting = False
        while not parent_closed:
            spec = await assignments.get()
            if isinstance(spec, Stop):
                break
            if not isinstance(spec, Assign):
                raise TypeError(f"expected a stream assignment, got {type(spec).__name__}")
            tournaments.append(spec.tournament)
            modules[spec.function.module] = None
            stream_error: BaseException | None = None
            setup_failed = True
            if build_error is not None:
                stream_error = RuntimeError(explain(build_error))
            else:
                try:
                    play = spec.function.load(checkout)
                    kind = _match_type(play, streaming=spec.streaming)
                    code = {
                        key: _bind_code(key, function.load(checkout))
                        for key, function in spec.code.items()
                    }
                    modules.update(
                        dict.fromkeys(function.module for function in spec.code.values())
                    )
                except RetryRequested:
                    raise
                except Exception as load_error:
                    stream_error = RuntimeError(explain(load_error))
            # A direct inference thread's imports, even a failed loader's,
            # are not the game's; afterwards only the import hook counts.
            if bus is None and not inference_started:
                imports.capture_loaded()
            if stream_error is None and spec.uses_checkpoints and bus is None:
                starting = True
                if load is not None:
                    with imports.paused():
                        # Only direct-inference games import the local bus.
                        from etude.eval.batching import LocalForwardBus  # noqa: PLC0415

                    inference_started = True
                    local = LocalForwardBus(
                        load,
                        checkout=checkout,
                        max_batch=max_batch,
                        memory=checkpoint_bytes,
                        artifacts=artifacts,
                    )
                    bus = direct = local
                    try:
                        await local.wait_until_ready()
                    except LoaderImportError as failure:
                        await close_bus()
                        starting = False
                        pipe.send(StreamEnd(error=failure, startup_failed=True))
                        continue
                elif agents is not None:
                    bus = await SocketForwardBus.connect(agents)
                if bus is not None:
                    forwarder = _Forwarder(bus, max_batch=max_batch)
                starting = False
            if stream_error is None:
                if forwarder is not None:
                    forwarder.eager = spec.streaming
                try:
                    source: MatchStream = MatchStream(
                        request_grant,
                        kind,
                        forwarder.bind if spec.uses_checkpoints and forwarder is not None else None,
                        build_hook,
                        target_matches=spec.target_matches,
                        code=code,
                    )
                    stream = (
                        cast(
                            Callable[
                                [MatchStream],
                                AsyncGenerator[tuple[Match, Tables | Result | Exception]],
                            ],
                            play,
                        )(source)
                        if spec.streaming
                        else _drive_play(
                            cast(Play, play), source, max_batch if spec.uses_checkpoints else 1
                        )
                    )
                    setup_failed = False
                    async with aclosing(stream):
                        async for match, outcome in stream:
                            taken = source._release(match)
                            elapsed = time.monotonic() - taken.started
                            result: Tables | Result | None = None
                            error: BaseException | None = None
                            refused = False
                            if isinstance(outcome, (Result, Mapping)):
                                result = outcome
                            elif isinstance(outcome, _PlayFailure):
                                error = outcome.error
                            elif spec.streaming and isinstance(outcome, BaseException):
                                error = outcome
                            else:
                                error = TypeError(
                                    "game outcomes must be tables or a Result, "
                                    f"got {type(outcome).__name__}"
                                )
                                refused = True
                            pipe.send(
                                Outcome(
                                    match_key=taken.scheduled_key,
                                    result=result,
                                    seconds=elapsed,
                                    error=_portable_error(error),
                                    inference_failures=drain_failures(),
                                    refused=refused,
                                )
                            )
                            outcomes_sent += 1
                except RetryRequested:
                    raise
                except Exception as error:
                    stream_error = error
                finally:
                    if forwarder is not None:
                        forwarder.clear_pending()
            pipe.send(
                StreamEnd(
                    error=_portable_error(stream_error),
                    inference_failures=drain_failures(),
                    startup_failed=setup_failed,
                )
            )
    except Exception as error:
        if starting and not isinstance(error, RetryRequested):
            error = RetryRequested(f"game process failed during startup: {explain(error)}")
        process_error = error
    finally:
        loop.remove_reader(pipe.fileno())
        try:
            await close_bus()
        except Exception as error:
            if process_error is None:
                process_error = error

    report = GameReport(
        pid=os.getpid(),
        tournaments=tuple(tournaments),
        imports=imports.report(", ".join(modules)),
        matches=outcomes_sent,
        wall_seconds=time.monotonic() - started,
        bus=bus_report,
    )
    with suppress(EOFError, OSError):
        pipe.send(
            GameEnd(
                report=report,
                error=_portable_error(process_error),
                inference_failures=drain_failures(),
            )
        )


def run_game_process(
    pipe: Connection,
    resources: Resources,
    *,
    checkpoint_bytes: int,
    threads: int = 1,
    agents: str | None = None,
    checkout: str | None = None,
    build: Function | None = None,
    load: Function | None = None,
    max_batch: int = 32,
) -> None:
    """Spawn target for one game process; configures child environment before author imports."""
    _ignore_interrupt()
    resources.configure(threads)
    try:
        with ImportTracker() as imports:
            asyncio.run(
                _serve_streams(
                    pipe,
                    agents=agents,
                    checkout=checkout,
                    build=build,
                    load=load,
                    checkpoint_bytes=checkpoint_bytes,
                    max_batch=max_batch,
                    artifacts=resources.artifacts,
                    imports=imports,
                )
            )
    finally:
        pipe.close()
