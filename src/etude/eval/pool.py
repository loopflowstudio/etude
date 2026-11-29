"""Persistent eval processes, their in-flight tickets and their shutdown.

The router owns undispatched matches. A child owns execution until it emits a
ticket, and the parent alone writes outcomes through the tournament's Playing.
"""

from __future__ import annotations

import os
import socket
import subprocess
import sys
import tempfile
import time
from collections.abc import Iterable, Sequence
from dataclasses import dataclass, field
from itertools import count
from multiprocessing.connection import Connection, wait
from pathlib import Path
from typing import TYPE_CHECKING, cast

from etude.errors import EtudeError, RetryRequested
from etude.eval.resources import (
    GAME_BYTES,
    THREAD_VARIABLES,
    Device,
    available_cpus,
    detect_accelerator,
    memory_bytes,
    seconds_left,
)
from etude.eval.schedule import Batch, Bucket, Router, Scheduled, bucket_matches
from etude.eval.worker import Assign, BatchEnd, Fault, Outcome, Stop, Ticket

if TYPE_CHECKING:
    from etude.eval.run import Playing
    from etude.run import Run

_CHECKPOINT_PROCESS_BYTES = 2 * 1024**3
_STOP_SECONDS = 2.0


class Terminated(RetryRequested):
    """An eval stopped on request, SIGTERM or its deadline."""


@dataclass(frozen=True)
class _Lane:
    device: Device
    workers: int
    cpus: int
    memory_mb: int
    reason: str

    @property
    def threads(self) -> int:
        return self.cpus if self.device == "cpu" else 1

    def environment(self, index: int, scratch: Path) -> dict[str, str]:
        return {
            **os.environ,
            "PYTHONPATH": os.pathsep.join(sys.path),
            "ETUDE_EVAL_WORKERS": str(self.workers),
            "ETUDE_EVAL_WORKER_INDEX": str(index),
            "ETUDE_EVAL_DEVICE": self.device,
            "ETUDE_EVAL_CPUS": str(self.cpus),
            "ETUDE_EVAL_HOST_MEMORY_MB": str(self.memory_mb),
            "ETUDE_SCRATCH_DIR": str(scratch),
            "TMPDIR": str(scratch),
            **dict.fromkeys(THREAD_VARIABLES, str(self.threads)),
        }


def _lanes(buckets: Sequence[Bucket], workers: int | None) -> tuple[tuple[_Lane, Router], ...]:
    if not buckets:
        return ()
    override = os.environ.get("ETUDE_EVAL_WORKERS") if workers is None else None
    if override is not None:
        try:
            workers = int(override)
        except ValueError:
            raise EtudeError(
                "eval_workers_must_be_positive", 422, detail="ETUDE_EVAL_WORKERS"
            ) from None
    if workers is not None and workers < 1:
        raise EtudeError("eval_workers_must_be_positive", 422)
    reason = "ETUDE_EVAL_WORKERS" if override is not None else "workers=" if workers else "default"
    cpus, budget = available_cpus(), memory_bytes() * 4 // 5

    def size(
        group: Sequence[Bucket], device: Device, cost: int, *, fallback: str | None = None
    ) -> tuple[_Lane, Router]:
        maximum = (
            2 if device == "metal" else max(1, min(4, cpus // 3)) if device == "cuda" else cpus
        )
        requested = workers if workers is not None else maximum
        count = min(requested, sum(len(bucket.matches) for bucket in group))
        limit = max(1, budget // cost)
        limited = workers is None and count > limit
        if limited:
            count = limit
        sizing = "memory" if limited else reason
        if fallback is not None:
            sizing = f"{sizing}, {fallback}"
        lane = _Lane(
            device,
            count,
            max(1, cpus // count),
            budget // count // 1024**2,
            sizing,
        )
        return lane, Router(group, count)

    checkpoint = tuple(bucket for bucket in buckets if bucket.key.checkpoints)
    if not checkpoint:
        return (size(buckets, "cpu", GAME_BYTES),)
    detected = detect_accelerator()
    cost = _CHECKPOINT_PROCESS_BYTES + max(bucket.checkpoint_bytes for bucket in checkpoint)
    if detected != "metal" and detected != "cuda":
        return (size(buckets, "cpu", cost, fallback=detected),)
    accelerated = size(checkpoint, detected, cost)
    code = tuple(bucket for bucket in buckets if not bucket.key.checkpoints)
    return (accelerated, size(code, "cpu", GAME_BYTES)) if code else (accelerated,)


@dataclass
class _Child:
    index: int
    process: subprocess.Popen[bytes]
    pipe: Connection
    batch: Batch | None = None
    pending: dict[int, Scheduled] = field(default_factory=dict)

    def send(self, command: Assign | Stop) -> None:
        self.pipe.send(command)

    def stop(self) -> None:
        try:
            self.send(Stop())
        except OSError:
            pass


def _spawn(lane: _Lane, index: int, scratch: Path, checkout: str | None) -> _Child:
    directory = Path(tempfile.mkdtemp(prefix=f"{index}-", dir=scratch))
    left, right = socket.socketpair()
    pipe = Connection(left.detach())
    try:
        with right:
            fd = right.fileno()
            # A fresh interpreter runs no entry script before the thread
            # environment is set and the worker imports the assigned module.
            process = subprocess.Popen(
                [
                    sys.executable,
                    "-c",
                    "from etude.eval.worker import main\nmain()",
                    str(fd),
                    checkout or "",
                ],
                env=lane.environment(index, directory),
                pass_fds=(fd,),
            )
    except BaseException:
        pipe.close()
        raise
    return _Child(index, process, pipe)


class _Pool:
    def __init__(
        self,
        plays: Sequence[Playing],
        router: Router,
        routers: Sequence[Router],
        lane: _Lane,
        scratch: Path,
        checkout: str | None,
    ) -> None:
        self.plays = plays
        self.router = router
        self.routers = routers
        self.lane = lane
        self.scratch = scratch
        self.checkout = checkout
        self.live: dict[int, _Child] = {}
        self.tickets = count()
        self.started = time.monotonic()

    def _spawn(self, index: int) -> None:
        self.live[index] = _spawn(self.lane, index, self.scratch, self.checkout)

    def _assign(self, child: _Child, batch: Batch) -> None:
        child.batch = batch
        child.pending = {next(self.tickets): match for match in batch.matches}
        child.send(
            Assign(
                batch.key.play,
                batch.key.batch,
                tuple(
                    Ticket(number, item.match.model_dump_json())
                    for number, item in child.pending.items()
                ),
            )
        )

    def _failed(self, entries: Iterable[Scheduled], fault: Fault, code: str) -> list[Playing]:
        grouped: dict[int, list[Scheduled]] = {}
        for item in entries:
            grouped.setdefault(item.tournament, []).append(item)
        affected: list[Playing] = []
        for tournament, items in grouped.items():
            playing = self.plays[tournament]
            if playing.fail_matches([item.match for item in items], fault, code=code):
                affected.append(playing)
        return affected

    @staticmethod
    def _publish(plays: Sequence[Playing], *, deliver: bool = True) -> None:
        deliveries: dict[Run, Playing] = {}
        for playing in plays:
            playing.run._seal()
            if deliver:
                deliveries.setdefault(playing.run._delivery, playing)
        for playing in deliveries.values():
            playing.deliver()

    def _remember_batch_failure(self, batch: Batch, error: RetryRequested) -> None:
        for tournament in {item.tournament for item in batch.matches}:
            self.plays[tournament].remember_failure(error)

    def _receive(self, child: _Child, message: object, *, stopping: bool = False) -> None:
        if isinstance(message, Outcome):
            item = child.pending[message.ticket]
            playing = self.plays[item.tournament]
            if playing.aborted or item.match.key in playing.run._failed:
                del child.pending[message.ticket]
                return
            if isinstance(message.result, Fault) and message.result.retry:
                # Keep the ticket pending while shutdown drains the other results.
                if not stopping:
                    error = RetryRequested(message.result.detail)
                    playing.remember_failure(error)
                    raise error
                return
            playing.accept(item.match, message, self.started)
            del child.pending[message.ticket]
            if playing.aborted:
                for router in self.routers:
                    router.abort(item.tournament)
            if not stopping and (playing.aborted or playing.run.staging.due()):
                self._publish((playing,))
            return
        if not isinstance(message, BatchEnd) or child.batch is None:
            raise RuntimeError("unsolicited message from eval worker")
        fault = message.fault
        batch = child.batch
        if fault is not None and fault.retry:
            if not stopping:
                error = RetryRequested(fault.detail)
                self._remember_batch_failure(batch, error)
                raise error
            return
        affected = []
        if message.startup:
            assert fault is not None
            entries = [item for router in self.routers for item in router.drop(batch.key.play)]
            for other in self.live.values():
                if other.batch is not None and other.batch.key.play == batch.key.play:
                    entries.extend(other.pending.values())
            affected = self._failed(entries, fault, "eval_startup_failed")
        elif fault is not None:
            affected = self._failed(child.pending.values(), fault, "match_failed")
        child.pending.clear()
        child.batch = None
        self.router.finish(child.index, startup_failed=message.startup)
        if not stopping:
            self._publish(affected)
        if fault is not None and not message.startup and not stopping:
            self._retire(child)
            self.router.release(child.index)
            if self.router.buckets:
                self._spawn(child.index)

    def _crashed(self, child: _Child) -> None:
        # EOF follows all complete messages. If the process closed its pipe but
        # is still alive, reap it within the same stop allowance.
        batch = child.batch
        self._retire(child)
        status = child.process.returncode
        why = f"signal {-status}" if status is not None and status < 0 else f"exit status {status}"
        where = f" in bucket {batch.key}" if batch is not None else ""
        error = RetryRequested(f"eval worker {child.index} crashed ({why}){where}")
        self.router.release(child.index)
        fault = Fault(str(error), retry=True)
        entries = list(child.pending.values())
        if not self.live:
            if batch is not None and not entries:
                # The assignment can lose its worker after all tickets arrive, before BatchEnd.
                self._remember_batch_failure(batch, error)
            entries.extend(self.router.drain())
        affected = self._failed(entries, fault, "match_failed")
        self._publish(affected, deliver=bool(self.live))
        if self.live:
            return
        raise error

    def _retire(self, child: _Child) -> None:
        child.stop()
        try:
            child.process.wait(timeout=_stop_allowance())
        except subprocess.TimeoutExpired:
            child.process.kill()
            child.process.wait()
        child.pipe.close()
        del self.live[child.index]

    def _shutdown(self) -> None:
        # Keep replies local until every pipe is drained and child reaped.
        children = tuple(self.live.values())
        pipes = {child.pipe: child for child in children}
        deadline = time.monotonic() + _stop_allowance()
        try:
            for child in children:
                child.stop()
            while pipes and (left := deadline - time.monotonic()) > 0:
                for pipe in _ready(pipes, left):
                    try:
                        message = pipe.recv()
                    except (EOFError, OSError):
                        del pipes[pipe]
                    else:
                        self._receive(pipes[pipe], message, stopping=True)
        finally:
            for child in children:
                if child.process.poll() is None:
                    try:
                        child.process.wait(timeout=max(0.0, deadline - time.monotonic()))
                    except subprocess.TimeoutExpired:
                        child.process.kill()
            for child in children:
                child.process.wait()
            try:
                for pipe, child in pipes.items():
                    while pipe.poll():
                        try:
                            message = pipe.recv()
                        except (EOFError, OSError):
                            break
                        self._receive(child, message, stopping=True)
            finally:
                for child in children:
                    child.pipe.close()
                self.live.clear()

    def run(self) -> None:
        try:
            for index in range(self.lane.workers):
                self._spawn(index)
            while self.router.buckets or any(
                child.batch is not None for child in self.live.values()
            ):
                _check_stop(self.plays)
                for child in tuple(self.live.values()):
                    if child.batch is None and (batch := self.router.take(child.index)) is not None:
                        try:
                            self._assign(child, batch)
                        except OSError:
                            self._crashed(child)
                pipes = {child.pipe: child for child in self.live.values()}
                remaining = seconds_left()
                interval = 0.1 if remaining is None else min(0.1, remaining)
                for pipe in _ready(pipes, interval):
                    child = pipes[pipe]
                    try:
                        message = pipe.recv()
                    except (EOFError, OSError):
                        self._crashed(child)
                    else:
                        self._receive(child, message)
        finally:
            self._shutdown()


def _ready(pipes: Iterable[Connection], timeout: float) -> list[Connection]:
    # wait returns a subset of the objects it was given.
    return cast(list[Connection], wait(pipes, timeout=timeout))


def _stop_allowance() -> float:
    left = seconds_left()
    return _STOP_SECONDS if left is None else min(left, _STOP_SECONDS)


def _check_stop(plays: Sequence[Playing]) -> None:
    if any(playing.run.should_stop for playing in plays):
        raise Terminated("evaluation stopped before its execution deadline")


def play_pool(plays: Sequence[Playing], *, workers: int | None, checkout: str | None) -> None:
    buckets = bucket_matches(
        (playing.play, playing.batch, playing.run.environment.identity, Scheduled(index, match))
        for index, playing in enumerate(plays)
        for match in playing.run.matches
        if match.key not in playing.run.done and match.key not in playing.run._failed
    )
    if not buckets:
        return
    _check_stop(plays)
    lanes = _lanes(buckets, workers)
    routers = tuple(router for _, router in lanes)
    fast = Path("/dev/shm")
    directory = fast if fast.is_dir() and os.access(fast, os.W_OK) else None
    with tempfile.TemporaryDirectory(prefix="etude-eval-", dir=directory) as scratch:
        for lane, router in lanes:
            if not router.buckets:
                continue
            _check_stop(plays)
            names = ", ".join(plays[index].tournament for index in router.tournaments)
            worker_unit = "worker" if lane.workers == 1 else "workers"
            bucket_unit = "bucket" if router.buckets == 1 else "buckets"
            pending = router.pending
            match_unit = "match" if pending == 1 else "matches"
            print(
                f"etude: eval: {lane.workers} {worker_unit} on {lane.device} for {names} "
                f"({lane.reason}), {router.buckets} {bucket_unit}, {pending} {match_unit}",
                file=sys.stderr,
                flush=True,
            )
            _Pool(plays, router, routers, lane, Path(scratch), checkout).run()
