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

from etude.deadline import remaining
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
    """Seconds before the run or caller's deadline, never negative."""
    deadline = os.environ.get("ETUDE_DEADLINE")
    left = (
        max(0.0, datetime.fromisoformat(deadline).timestamp() - time.time()) if deadline else None
    )
    try:
        return remaining(left)
    except TimeoutError:
        return 0.0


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
    uses_checkpoints: bool = False
    held: tuple[int, ...] = ()  # Granted matches per process serving this tournament.

    def process_demand(self, streaming_batch: int) -> int:
        if self.streaming and self.uses_checkpoints:
            return math.ceil(self.matches / streaming_batch)
        return self.matches

    def available_share(self, max_batch: int, *, starting: int = 1, held: int = 0) -> int:
        """Free slots for a process given its own holdings and those of its peers."""
        share = math.ceil((self.matches + held + sum(self.held)) / (len(self.held) + starting))
        if not held:
            # Each empty process can take a share of the remaining queue.
            share = min(share, math.ceil(self.matches / (self.held.count(0) + starting)))
        if self.uses_checkpoints:
            share = min(share, max_batch)
        elif not self.streaming:
            share = min(share, 1)
        return min(self.matches, max(0, share - held))


@dataclass(frozen=True)
class Placement:
    """Game process budget, its checkpoint-capable subset and inference resources."""

    bus: Literal["local", "socket"] | None
    processes: int
    checkpoint_processes: int
    code_threads: int
    inference_threads: int
    checkpoint_bytes: int
    reason: Inference | Literal["no pending matches"]

    def assignments(
        self,
        queues: Sequence[TournamentQueue],
        max_batch: int,
        *,
        available: int,
        checkpoint_slots: int,
    ) -> tuple[int, ...]:
        """Queue indices in allocation order, limited by compatible free slots."""
        streaming_batch = _streaming_batch(self.reason, max_batch)
        demand = [
            max(0, queue.process_demand(streaming_batch) - queue.held.count(0)) for queue in queues
        ]
        assigned: list[int] = []
        eligible = [(len(queue.held), index) for index, queue in enumerate(queues) if demand[index]]
        heapify(eligible)
        while eligible and len(assigned) < available:
            serving, index = heappop(eligible)
            if queues[index].uses_checkpoints:
                if not checkpoint_slots:
                    continue
                checkpoint_slots -= 1
            assigned.append(index)
            demand[index] -= 1
            if demand[index]:
                heappush(eligible, (serving + 1, index))
        return tuple(assigned)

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
                capacity.append(f"{low}–{high} matches each")
            elif high == 1:
                capacity.append("1 match each")
            else:
                capacity.append(f"up to {high} matches each")
        if stream_targets:
            low, high = min(stream_targets), max(stream_targets)
            hint = str(low) if low == high else f"{low}–{high}"
            capacity.append(f"slots requested by play_many (initial target_matches={hint})")
        processes = f"{self.processes} {process}"
        if self.bus is not None and self.checkpoint_processes < self.processes:
            processes += f" ({self.checkpoint_processes} with checkpoints)"
        games = ", ".join((processes, *capacity))
        if self.bus is None:
            return f"etude: {games}"
        mode = "shared" if self.bus == "socket" else "direct"
        threads = self.inference_threads
        unit = "thread" if threads == 1 else "threads"
        each = " each" if self.bus == "local" and self.checkpoint_processes > 1 else ""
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
        # Keep enough matches together for vectorized stepping and batched forwards.
        return min(4, max_batch)
    return max_batch


def place(
    queues: Sequence[TournamentQueue],
    *,
    loader: "AgentLoader",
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
            checkpoint_processes=0,
            code_threads=0,
            inference_threads=0,
            checkpoint_bytes=0,
            reason="no pending matches",
        )
    checkpoint_matches = sum(queue.matches for queue in queues if queue.uses_checkpoints)
    inference = _select_inference(loader, checkpoint_matches > 0)
    cpus = available_cpus()
    host_bytes = memory_bytes()
    if inference in ("no loader", "no checkpoints"):
        processes = min(cpus, max(1, host_bytes // GAME_BYTES), total)
        return Placement(
            bus=None,
            processes=processes,
            checkpoint_processes=0,
            code_threads=max(1, cpus // processes),
            inference_threads=0,
            checkpoint_bytes=0,
            reason=inference,
        )
    # One reservation covers the shared cache or all direct caches combined.
    memory_gb = loader.memory_gb
    held = int(memory_gb * 1024**3) if memory_gb is not None else host_bytes // 2
    accelerator = inference in ("cuda", "metal")
    memory_processes = max(1, (host_bytes - held) // GAME_BYTES)
    checkpoint_cap = min(cpus, memory_processes)
    if accelerator:
        checkpoint_cap = min(checkpoint_cap, max(1, cpus - 1), loader.max_batch)
    elif match_bytes > 0:
        # Each direct process needs room for a match in its own checkpoint cache.
        checkpoint_cap = min(checkpoint_cap, max(1, held // match_bytes))

    streaming_batch = _streaming_batch(inference, loader.max_batch)
    checkpoint_processes = min(
        checkpoint_cap,
        sum(queue.process_demand(streaming_batch) for queue in queues if queue.uses_checkpoints),
    )
    shared = accelerator and checkpoint_processes > 1
    processes = min(
        cpus - int(shared), memory_processes, checkpoint_processes + total - checkpoint_matches
    )
    code_threads = max(1, cpus // processes)
    game_cores = checkpoint_processes + (processes - checkpoint_processes) * code_threads
    owners = 1 if shared else checkpoint_processes
    return Placement(
        bus="socket" if shared else "local",
        processes=processes,
        checkpoint_processes=checkpoint_processes,
        code_threads=code_threads,
        inference_threads=max(1, (cpus - game_cores) // owners),
        checkpoint_bytes=held // owners,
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
