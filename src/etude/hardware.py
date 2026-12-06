"""Inspect local CPU, memory and accelerators without importing model libraries."""

import os
import platform
import shutil
import subprocess
import sys
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Literal

ALLOCATED_VCPUS = "ETUDE_ALLOCATED_VCPUS"
ALLOCATED_RAM_GB = "ETUDE_ALLOCATED_RAM_GB"
ALLOCATED_VRAM_GB = "ETUDE_ALLOCATED_VRAM_GB"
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


def memory_bytes(*, timeout: float | None = None) -> int:
    """Host memory capped by the container's inherited memory limits."""
    physical = (
        os.sysconf("SC_PHYS_PAGES") * os.sysconf("SC_PAGE_SIZE") if sys.platform != "darwin" else 0
    )
    if not physical:
        # On macOS, launchd's PATH need not include the system administration tools.
        sysctl = "/usr/sbin/sysctl" if sys.platform == "darwin" else "sysctl"
        physical = int(
            subprocess.check_output(
                [sysctl, "-n", "hw.memsize"],
                text=True,
                stderr=subprocess.DEVNULL,
                timeout=timeout,
            )
        )
    for folder in _cgroups("memory"):
        limit = folder / "memory.max"
        if limit.is_file() and (value := limit.read_text().strip()) != "max":
            physical = min(physical, int(value))
        limit = folder / "memory.limit_in_bytes"
        if limit.is_file():
            physical = min(physical, int(limit.read_text()))
    return physical


type Device = Literal["cuda", "metal", "cpu"]
type _Unavailable = Literal[
    "no accelerator detected", "CUDA_VISIBLE_DEVICES hides GPUs", "nvidia-smi failed"
]


@dataclass(frozen=True)
class GPU:
    name: str
    memory_mib: int | None = None


@dataclass(frozen=True)
class Accelerator:
    kind: Literal["cuda", "metal"]
    gpus: tuple[GPU, ...]


def detect_accelerator(*, timeout: float | None = None) -> Accelerator | _Unavailable:
    """Find hardware or explain its absence. A CUDA probe timeout propagates to the caller."""
    if sys.platform == "darwin" and platform.machine() == "arm64":
        try:
            chip = subprocess.check_output(
                ["/usr/sbin/sysctl", "-n", "machdep.cpu.brand_string"],
                text=True,
                stderr=subprocess.DEVNULL,
                timeout=timeout,
            ).strip()
        except (OSError, subprocess.SubprocessError):
            chip = ""
        return Accelerator("metal", (GPU(chip or "Apple Silicon"),))
    command = shutil.which("nvidia-smi")
    if command is None:
        return "no accelerator detected"
    if os.environ.get("CUDA_VISIBLE_DEVICES") in ("", "-1"):
        return "CUDA_VISIBLE_DEVICES hides GPUs"
    try:
        listed = subprocess.check_output(
            [command, "--query-gpu=name,memory.total", "--format=csv,noheader,nounits"],
            text=True,
            stderr=subprocess.DEVNULL,
            timeout=timeout,
        )
    except (OSError, subprocess.CalledProcessError):
        # A missing or mismatched driver leaves the CPU available.
        return "nvidia-smi failed"
    gpus = []
    for row in listed.splitlines():
        name, _, memory = row.rpartition(",")
        if name.strip():
            mib = int(memory) if memory.strip().isdecimal() else 0
            gpus.append(GPU(name.strip(), mib or None))
    return Accelerator("cuda", tuple(gpus)) if gpus else "no accelerator detected"
