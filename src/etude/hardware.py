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


@dataclass(frozen=True)
class HardwareTelemetry:
    """Point-in-time CPU, RAM and GPU utilization without importing model libraries."""

    cpu_load_1m: float | None = None
    memory_used_mb: float | None = None
    memory_total_mb: float | None = None
    gpu_util_percent: float | None = None
    gpu_memory_used_mb: float | None = None
    gpu_memory_total_mb: float | None = None

    def is_empty(self) -> bool:
        return (
            self.cpu_load_1m is None
            and self.memory_used_mb is None
            and self.memory_total_mb is None
            and self.gpu_util_percent is None
            and self.gpu_memory_used_mb is None
            and self.gpu_memory_total_mb is None
        )


def _memory_usage_mb(
    *, timeout: float | None = None, total_memory_mb: float | None = None
) -> tuple[float | None, float | None]:
    meminfo = Path("/proc/meminfo")
    if meminfo.is_file():
        values: dict[str, int] = {}
        try:
            for line in meminfo.read_text().splitlines():
                key, _, rest = line.partition(":")
                parts = rest.split()
                if parts and parts[0].isdecimal():
                    values[key] = int(parts[0])
        except OSError:
            return None, total_memory_mb
        total_kb = values.get("MemTotal")
        available_kb = values.get("MemAvailable", values.get("MemFree"))
        if total_kb is not None and total_kb > 0:
            linux_total_mb = total_kb / 1024.0
            used_mb = (
                max(0.0, (total_kb - available_kb) / 1024.0) if available_kb is not None else None
            )
            return used_mb, linux_total_mb
        return None, total_memory_mb
    total_mb = total_memory_mb
    if total_mb is None:
        try:
            total_bytes = memory_bytes(timeout=timeout)
        except (OSError, ValueError, subprocess.SubprocessError):
            return None, None
        total_mb = total_bytes / (1024.0 * 1024.0) if total_bytes > 0 else None
    if sys.platform == "darwin" and total_mb is not None:
        try:
            out = subprocess.check_output(
                ["vm_stat"], text=True, stderr=subprocess.DEVNULL, timeout=timeout
            )
        except (OSError, subprocess.SubprocessError):
            return None, total_mb
        page_size = 4096
        counts: dict[str, int] = {}
        for line in out.splitlines():
            if "page size of" in line:
                digits = "".join(ch for ch in line if ch.isdigit())
                if digits:
                    page_size = int(digits)
                continue
            key, _, rest = line.partition(":")
            num = rest.strip().rstrip(".")
            if num.isdecimal():
                counts[key.strip()] = int(num)
        used_pages = (
            counts.get("Pages active", 0)
            + counts.get("Pages wired down", 0)
            + counts.get("Pages occupied by compressor", 0)
        )
        if used_pages > 0:
            return (used_pages * page_size) / (1024.0 * 1024.0), total_mb
    return None, total_mb


def _gpu_usage(*, timeout: float | None = None) -> tuple[float | None, float | None, float | None]:
    command = shutil.which("nvidia-smi")
    if command is None or os.environ.get("CUDA_VISIBLE_DEVICES") in ("", "-1"):
        return None, None, None
    try:
        listed = subprocess.check_output(
            [
                command,
                "--query-gpu=utilization.gpu,memory.used,memory.total",
                "--format=csv,noheader,nounits",
            ],
            text=True,
            stderr=subprocess.DEVNULL,
            timeout=timeout,
        )
    except (OSError, subprocess.SubprocessError):
        return None, None, None
    utils: list[float] = []
    used_sum = 0.0
    total_sum = 0.0
    has_mem = False
    for row in listed.splitlines():
        parts = [p.strip() for p in row.split(",")]
        if len(parts) != 3:
            continue
        try:
            util = float(parts[0])
            used = float(parts[1])
            total = float(parts[2])
        except ValueError:
            continue
        if 0.0 <= util <= 100.0:
            utils.append(util)
        if used >= 0.0 and total > 0.0:
            used_sum += used
            total_sum += total
            has_mem = True
    mean_util = sum(utils) / len(utils) if utils else None
    return (
        mean_util,
        used_sum if has_mem else None,
        total_sum if has_mem else None,
    )


def sample_telemetry(
    *, timeout: float | None = None, total_memory_mb: float | None = None
) -> HardwareTelemetry:
    """Read local CPU load, memory and CUDA GPU utilization without importing model libraries."""
    cpu_load: float | None = None
    getloadavg = getattr(os, "getloadavg", None)
    if getloadavg is not None:
        try:
            load = float(getloadavg()[0])
            if load >= 0.0:
                cpu_load = round(load, 2)
        except OSError:
            pass
    mem_used, mem_total = _memory_usage_mb(timeout=timeout, total_memory_mb=total_memory_mb)
    gpu_util, gpu_used, gpu_total = _gpu_usage(timeout=timeout)
    return HardwareTelemetry(
        cpu_load_1m=cpu_load,
        memory_used_mb=round(mem_used, 1) if mem_used is not None else None,
        memory_total_mb=round(mem_total, 1) if mem_total is not None else None,
        gpu_util_percent=round(gpu_util, 1) if gpu_util is not None else None,
        gpu_memory_used_mb=round(gpu_used, 1) if gpu_used is not None else None,
        gpu_memory_total_mb=round(gpu_total, 1) if gpu_total is not None else None,
    )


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
