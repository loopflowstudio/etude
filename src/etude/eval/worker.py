"""The local eval protocol and child loop. Author modules load only on assignment."""

from __future__ import annotations

import inspect
import os
import sys
import tempfile
import time
from collections import Counter
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from multiprocessing.connection import Connection
from pickle import PicklingError
from typing import get_args, get_origin, get_type_hints

from pydantic import BaseModel, TypeAdapter

from etude.call import Function
from etude.errors import LauncherError, RetryRequested, explain, sanitize
from etude.eval.records import Config, Match, as_config
from etude.eval.result import Result, Tables
from etude.stopping import _ignore_interrupt

type Play = Callable[..., Tables | Result]
type PlayBatch = Callable[..., None]

_PLAY_FIX = "def play(match: Match[Rules]) -> Tables:"
_BATCH_FIX = "def play_batch(matches: Sequence[Match[Rules]], emit: Emit[Rules]) -> None:"


def _released_import_fix(error: ImportError) -> str | None:
    if error.name == "etude.eval.game":
        return _BATCH_FIX
    if error.name == "etude.eval.agents" or (
        error.name == "etude.jobs" and str(error).startswith("cannot import name 'Agents'")
    ):
        return f"{_PLAY_FIX}\n{_BATCH_FIX}"
    return None


@dataclass(frozen=True)
class _MatchInput:
    kind: type[Match]
    as_tuple: bool = False


def _match_type(play: Callable[..., object], *, batch: bool) -> _MatchInput:
    authored = inspect.unwrap(play)
    fix = _BATCH_FIX if batch or inspect.isasyncgenfunction(authored) else _PLAY_FIX
    if (
        not inspect.isfunction(authored)
        or inspect.iscoroutinefunction(authored)
        or inspect.isasyncgenfunction(authored)
        or inspect.isgeneratorfunction(authored)
    ):
        raise LauncherError("evaluation needs a plain synchronous function", fix=fix, at=play)
    parameters = list(inspect.signature(play).parameters.values())
    count = 2 if batch else 1
    required, optional = parameters[:count], parameters[count:]
    if (
        len(required) != count
        or any(p.kind not in (p.POSITIONAL_ONLY, p.POSITIONAL_OR_KEYWORD) for p in required)
        or any(p.kind != p.KEYWORD_ONLY or p.default is p.empty for p in optional)
    ):
        message = "play_batch must take matches and emit" if batch else "play must take one match"
        raise LauncherError(message, fix=fix, at=play)
    hints = get_type_hints(authored)
    if required[0].name not in hints:
        return _MatchInput(Match)
    kind = hints[required[0].name]
    container = get_origin(kind)
    if batch:
        args = get_args(kind)
        kind = None
        if container in (Sequence, list, tuple) and (
            len(args) == 1 or container is tuple and len(args) == 2 and args[1] is Ellipsis
        ):
            kind = args[0]
    if not isinstance(kind, type) or not issubclass(kind, Match):
        annotation = "Sequence[Match[Rules]]" if batch else "Match[Rules]"
        raise LauncherError(f"annotate {required[0].name} with {annotation}", fix=fix, at=play)
    return _MatchInput(kind, as_tuple=container is tuple)


def game_config(kind: type[Match], config: BaseModel | Mapping[str, object] | None) -> Config:
    """Validate and fill the defaults of the game author's config."""
    field = kind.model_fields["config"]
    adapter: TypeAdapter[BaseModel | Mapping[str, object]] = TypeAdapter(field.rebuild_annotation())
    return as_config(adapter.validate_python(as_config(config)))


@dataclass(frozen=True)
class Assign:
    play: Function
    batch: bool
    matches: tuple[str, ...]


@dataclass(frozen=True)
class Fault:
    detail: str
    retry: bool = False
    refused: bool = False
    fix: str | None = None

    @classmethod
    def raised(cls, error: Exception) -> Fault:
        fix = error.fix if isinstance(error, LauncherError) else None
        if isinstance(error, ImportError):
            fix = _released_import_fix(error)
        return cls(
            explain(error),
            retry=isinstance(error, RetryRequested),
            fix=sanitize(fix) if fix else None,
        )


@dataclass(frozen=True)
class Outcome:
    position: int
    result: Tables | Result | Fault
    seconds: float


@dataclass(frozen=True)
class BatchEnd:
    fault: Fault | None = None
    startup: bool = False


@dataclass(frozen=True)
class Stop:
    pass


def _play(
    pipe: Connection, assignment: Assign, play: Callable[..., object], given: _MatchInput
) -> None:
    # A typed config may fill defaults and make two distinct scheduled keys
    # equal in game code. Such matches must still reach separate calls.
    rounds: list[dict[int, Match]] = []
    occurrences: Counter[str] = Counter()
    for number, encoded in enumerate(assignment.matches):
        match = given.kind.model_validate_json(encoded)
        key = match.key
        wave = occurrences[key]
        if wave == len(rounds):
            rounds.append({})
        rounds[wave][number] = match
        occurrences[key] += 1
    previous = time.monotonic()
    for matches in rounds:
        previous = _emit_results(pipe, matches, assignment.batch, play, given.as_tuple, previous)


def _emit_results(
    pipe: Connection,
    matches: dict[int, Match],
    batch: bool,
    play: Callable[..., object],
    as_tuple: bool,
    previous: float,
) -> float:
    by_identity = {id(match): number for number, match in matches.items()}
    by_key = {match.key: number for number, match in matches.items()}
    remaining = set(matches)

    def emit(match: Match, result: object) -> None:
        nonlocal previous
        number = by_identity.get(id(match))
        if number is None and isinstance(match, Match):
            number = by_key.get(match.key)
        if number is None or number not in remaining:
            raise ValueError("emit received an unknown or already-emitted match")
        if isinstance(result, Exception):
            result = Fault.raised(result)
        elif not isinstance(result, (Result, Mapping)):
            result = Fault(
                f"play returned {type(result).__name__}; expected Tables or Result", refused=True
            )
        now = time.monotonic()
        message = Outcome(number, result, now - previous)
        try:
            pipe.send(message)
        except (TypeError, AttributeError, PicklingError) as error:
            # Pickling finishes before send writes any bytes.
            pipe.send(Outcome(number, Fault.raised(error), now - previous))
        remaining.remove(number)
        previous = now
        if isinstance(result, Fault) and result.retry:
            raise RetryRequested(result.detail)

    if batch:
        values = matches.values()
        play(tuple(values) if as_tuple else list(values), emit)
    else:
        (match,) = matches.values()
        try:
            result = play(match)
        except Exception as error:
            result = error
        emit(match, result)
    if remaining:
        raise ValueError(f"play_batch returned with {len(remaining)} matches un-emitted")
    return previous


def run_worker(pipe: Connection, checkout: str | None) -> None:
    """Load each assigned function once. Return normally on Stop for author atexit hooks."""
    loaded: dict[tuple[Function, bool], tuple[Callable[..., object], _MatchInput]] = {}
    with pipe:
        while True:
            try:
                command = pipe.recv()
            except EOFError:
                return
            if isinstance(command, Stop):
                return
            if not isinstance(command, Assign):
                raise RuntimeError("unexpected eval assignment")
            key = (command.play, command.batch)
            if key not in loaded:
                try:
                    play = command.play.load(checkout)
                    loaded[key] = (play, _match_type(play, batch=command.batch))
                except Exception as error:
                    pipe.send(BatchEnd(Fault.raised(error), startup=True))
                    continue
            play, kind = loaded[key]
            try:
                _play(pipe, command, play, kind)
            except Exception as error:
                pipe.send(BatchEnd(Fault.raised(error)))
            else:
                pipe.send(BatchEnd())


def main() -> None:
    _ignore_interrupt()
    fd = int(sys.argv[1])
    os.set_inheritable(fd, False)
    # The environment was set before this interpreter started. Keep tempfile's
    # cache on the same private scratch path even if a dependency has used it.
    tempfile.tempdir = os.environ["TMPDIR"]
    pipe = Connection(fd)
    os.register_at_fork(after_in_child=pipe.close)
    run_worker(pipe, sys.argv[2] or None)
