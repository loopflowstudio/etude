"""Process environment for game and agent processes.

`place` returns `Placement`, choosing the inference bus, game processes and
inference thread budget. `resources` owns temporary fast scratch;
`Resources.configure` sets child-only environment before author imports,
leaving the calling process untouched. Observations are kept in the run's
durable artifact folder by the group owner.
"""

import math
import os
import platform
import shutil
import subprocess
import sys
import tempfile
import time
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime
from heapq import heapify, heappop, heappush
from pathlib import Path
from typing import TYPE_CHECKING, Literal

from etude.errors import RetryRequested

if TYPE_CHECKING:
    from etude.eval.loader import AgentLoader

THREAD_VARIABLES = (
    "OMP_NUM_THREADS",
    "OPENBLAS_NUM_THREADS",
    "MKL_NUM_THREADS",
    "NUMEXPR_NUM_THREADS",
    "VECLIB_MAXIMUM_THREADS",
    "BLIS_NUM_THREADS",
)


def _cgroups(controller: str) -> Iterator[Path]:
    """The container's cgroup and ancestors, for unified and v1 controller mounts."""
    root = Path("/sys/fs/cgroup")
    membership = Path("/proc/self/cgroup")
    lines = membership.read_text().splitlines() if membership.is_file() else []
    mounts = [(root, ""), (root / controller, controller)]
    if controller == "cpu":
        mounts.append((root / "cpu,cpuacct", controller))
    for mount, name in mounts:
        location = next(
            (line.split(":", 2)[2] for line in lines if name in line.split(":", 2)[1].split(",")),
            "/",
        )
        leaf = mount / location.lstrip("/")
        # Ancestors can impose tighter limits; never walk above the controller mount.
        if leaf.is_relative_to(mount):
            yield leaf
            yield from (p for p in leaf.parents if p.is_relative_to(mount))
        else:
            yield mount


def available_cpus() -> int:
    """Respect affinity and Linux cgroup quotas rather than the host's CPU count."""
    affinity = getattr(os, "sched_getaffinity", None)
    count = len(affinity(0)) if affinity is not None else os.cpu_count() or 1
    for folder in _cgroups("cpu"):
        quota_file = folder / "cpu.max"
        if quota_file.is_file():
            quota, period = quota_file.read_text().split()
            if quota != "max":
                count = min(count, max(1, int(quota) // int(period)))
        quota_file, period_file = folder / "cpu.cfs_quota_us", folder / "cpu.cfs_period_us"
        if quota_file.is_file() and period_file.is_file():
            quota_v1, period_v1 = int(quota_file.read_text()), int(period_file.read_text())
            if quota_v1 > 0:
                count = min(count, max(1, quota_v1 // period_v1))
    return max(1, count)


GAME_BYTES = 256 * 1024**2


def memory_bytes() -> int:
    """Host memory capped by the container's inherited memory limits."""
    physical = (
        os.sysconf("SC_PHYS_PAGES") * os.sysconf("SC_PAGE_SIZE") if sys.platform != "darwin" else 0
    )
    if not physical:
        # macOS exposes physical memory through sysctl, not SC_PHYS_PAGES.
        physical = int(subprocess.check_output(["sysctl", "-n", "hw.memsize"], text=True))
    for folder in _cgroups("memory"):
        limit = folder / "memory.max"
        if limit.is_file() and (value := limit.read_text().strip()) != "max":
            physical = min(physical, int(value))
        limit = folder / "memory.limit_in_bytes"
        if limit.is_file():
            physical = min(physical, int(limit.read_text()))
    return physical


def seconds_left() -> float | None:
    """Seconds before the run's `ETUDE_DEADLINE`, never negative; None without one."""
    deadline = os.environ.get("ETUDE_DEADLINE")
    if not deadline:
        return None
    return max(0.0, datetime.fromisoformat(deadline).timestamp() - time.time())


type Accelerator = Literal["cuda", "metal"]
type Device = Literal["cuda", "metal", "cpu"]
type _Unavailable = Literal[
    "no accelerator detected", "CUDA_VISIBLE_DEVICES hides GPUs", "nvidia-smi failed"
]
type Inference = (
    Accelerator
    | _Unavailable
    | Literal[
        "no loader",
        "no checkpoints",
        "cpu-only loader",
        "loader does not declare cuda",
        "loader does not declare metal",
    ]
)


def _detect_accelerator() -> Accelerator | _Unavailable:
    """Find visible hardware or explain its absence without importing a model library."""
    if sys.platform == "darwin" and platform.machine() == "arm64":
        return "metal"
    command = shutil.which("nvidia-smi")
    if command is None:
        return "no accelerator detected"
    if os.environ.get("CUDA_VISIBLE_DEVICES") in ("", "-1"):
        return "CUDA_VISIBLE_DEVICES hides GPUs"
    try:
        listed = subprocess.check_output(
            [command, "--query-gpu=index", "--format=csv,noheader"],
            text=True,
            timeout=seconds_left(),
        )
    except subprocess.CalledProcessError:
        # Driver unloaded or mismatched: play direct, but name the fault at startup.
        return "nvidia-smi failed"
    except subprocess.TimeoutExpired as error:
        raise RetryRequested("nvidia-smi did not answer before the deadline") from error
    return "cuda" if listed.strip() else "no accelerator detected"


@dataclass(frozen=True)
class TournamentQueue:
    """Pending match demand and active processes for one tournament."""

    matches: int
    streaming: bool = False
    serving: int = 0
    unfed: int = 0  # Active processes that hold no matches.

    def process_demand(self, streaming_batch: int) -> int:
        return math.ceil(self.matches / streaming_batch) if self.streaming else self.matches


@dataclass(frozen=True)
class Placement:
    """Process topology and resources per inference owner."""

    bus: Literal["local", "socket"] | None
    processes: int
    inference_threads: int
    checkpoint_bytes: int
    reason: Inference | Literal["no pending matches"]

    def match_limit(
        self, *, streaming: bool, uses_checkpoints: bool, max_batch: int | None
    ) -> int | None:
        """Cap a stream's initial target and each grant.

        Streaming uses the declared loader's batch size as a grant limit.
        Async play divides that size only when sharing an inference owner.
        """
        if streaming:
            return max_batch
        if not uses_checkpoints or max_batch is None:
            return 1
        return math.ceil(max_batch / self.processes) if self.bus == "socket" else max_batch

    def assignments(
        self, queues: Sequence[TournamentQueue], max_batch: int, *, available: int
    ) -> tuple[int, ...]:
        """Queue indices for free process slots in order of assignment."""
        return _allocate_processes(
            queues, available, streaming_batch=_streaming_batch(self.reason, max_batch)
        )

    def describe(
        self, tournaments: Sequence[str], *, play_targets: set[int], stream_targets: set[int]
    ) -> str | None:
        """Describe the placement of one evaluation group."""
        if not self.processes or (self.bus is None and not stream_targets):
            return None
        process = "game process" if self.processes == 1 else "game processes"
        capacity = []
        if play_targets:
            low, high = min(play_targets), max(play_targets)
            if low != high:
                capacity.append(f"{low}–{high} games each")
            elif high == 1:
                capacity.append("1 game each")
            else:
                capacity.append(f"up to {high} games each")
        if stream_targets:
            low, high = min(stream_targets), max(stream_targets)
            hint = str(low) if low == high else f"{low}–{high}"
            capacity.append(f"slots requested by play_many (initial target_matches={hint})")
        games = ", ".join((f"{self.processes} {process}", *capacity))
        if self.bus is None:
            return f"etude: {games}"
        mode = "shared" if self.bus == "socket" else "direct"
        threads = self.inference_threads
        unit = "thread" if threads == 1 else "threads"
        each = " each" if self.bus == "local" and self.processes > 1 else ""
        return (
            f"etude: agents: {mode} inference for {', '.join(tournaments)} ({self.reason}); "
            f"{games}; {threads} inference {unit}{each}"
        )


def _select_inference(loader: "AgentLoader", checkpoints: bool) -> Inference:
    if loader.load is None:
        return "no loader"
    if not checkpoints:
        return "no checkpoints"
    if loader.devices == ("cpu",):
        return "cpu-only loader"
    match _detect_accelerator():
        case "cuda":
            return "cuda" if "cuda" in loader.devices else "loader does not declare cuda"
        case "metal":
            return "metal" if "metal" in loader.devices else "loader does not declare metal"
        case unavailable:
            return unavailable


def _streaming_batch(inference: Inference | Literal["no pending matches"], max_batch: int) -> int:
    if inference in ("no loader", "no checkpoints", "no pending matches"):
        return 1
    if inference in ("cuda", "metal"):
        # Give vectorized games room to step a second slot during a forward.
        return min(2, max_batch)
    return max_batch


def _allocate_processes(
    queues: Sequence[TournamentQueue], processes: int, *, streaming_batch: int
) -> tuple[int, ...]:
    """Give each free process to the least served queue with outstanding demand."""
    demand = [max(0, queue.process_demand(streaming_batch) - queue.unfed) for queue in queues]
    assigned: list[int] = []
    eligible = [(queue.serving, index) for index, queue in enumerate(queues) if demand[index]]
    heapify(eligible)
    for _ in range(processes):
        if not eligible:
            break
        serving, index = heappop(eligible)
        assigned.append(index)
        demand[index] -= 1
        if demand[index]:
            heappush(eligible, (serving + 1, index))
    return tuple(assigned)


def place(
    queues: Sequence[TournamentQueue],
    *,
    loader: "AgentLoader",
    checkpoints: bool,
    match_bytes: int = 0,
) -> Placement:
    """Allocate one host to the pending async and streaming match queues.

    `match_bytes` is the largest known total of distinct checkpoints seated in
    a pending match.
    """
    total = sum(queue.matches for queue in queues)
    if not total:
        return Placement(
            bus=None,
            processes=0,
            inference_threads=0,
            checkpoint_bytes=0,
            reason="no pending matches",
        )
    inference = _select_inference(loader, checkpoints)
    cpus = available_cpus()
    host_bytes = memory_bytes()
    if inference in ("no loader", "no checkpoints"):
        processes = min(cpus, max(1, host_bytes // GAME_BYTES), total)
        return Placement(
            bus=None,
            processes=processes,
            inference_threads=0,
            checkpoint_bytes=0,
            reason=inference,
        )
    # One reservation covers the shared cache or all direct caches combined.
    memory_gb = loader.memory_gb
    held = int(memory_gb * 1024**3) if memory_gb is not None else host_bytes // 2
    accelerator = inference in ("cuda", "metal")
    memory_processes = max(1, (host_bytes - held) // GAME_BYTES)
    cap = min(max(1, cpus - 1) if accelerator else cpus, memory_processes)
    if accelerator:
        cap = min(cap, loader.max_batch)
    elif match_bytes > 0:
        # Each direct process needs room for a match in its own checkpoint cache.
        cap = min(cap, max(1, held // match_bytes))

    streaming_batch = _streaming_batch(inference, loader.max_batch)
    processes = min(cap, sum(queue.process_demand(streaming_batch) for queue in queues))
    shared = accelerator and processes > 1
    return Placement(
        bus="socket" if shared else "local",
        processes=processes,
        inference_threads=max(1, (cpus - processes) // (1 if shared else processes)),
        checkpoint_bytes=held if shared else held // processes,
        reason=inference,
    )


@dataclass(frozen=True)
class Resources:
    """One eval's scratch lifetime and durable observation destination."""

    scratch: Path
    artifacts: Path

    def configure(self, threads: int) -> None:
        """Configure a dedicated child before loading author code."""
        os.environ.update({name: str(threads) for name in THREAD_VARIABLES})
        os.environ.update(
            TMPDIR=str(self.scratch),
            ETUDE_SCRATCH_DIR=str(self.scratch),
            ETUDE_AGENTS_DIR=str(self.artifacts),
        )
        # Libraries using tempfile must share this child's scratch lifetime.
        tempfile.tempdir = str(self.scratch)


@contextmanager
def resources(artifacts: Path) -> Iterator[Resources]:
    """Own scratch until all game and agent children have exited.

    Parent environment and tempfile defaults are process-wide, so overlapping
    evals must pass their paths to child initialization instead of changing them.
    """
    artifacts.mkdir(parents=True, exist_ok=True)
    fast = Path("/dev/shm")
    directory = fast if fast.is_dir() and os.access(fast, os.W_OK) else None
    with tempfile.TemporaryDirectory(prefix="etude-eval-", dir=directory) as scratch:
        yield Resources(scratch=Path(scratch), artifacts=artifacts.resolve())
