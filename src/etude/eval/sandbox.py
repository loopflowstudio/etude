"""Isolated execution of external `Entrant` runtimes behind a framed `EntrantChannel`.

The tournament worker owns the authoritative environment, seeds, clocks and
replays. Each external `Entrant` runs in its own isolated `UvRuntime`
subprocess or `--network=none` `ContainerRuntime` OCI container, with pinned
artifacts staged read-only via `etude.cache`. Communication uses length-prefixed
frames over a dedicated Unix domain socket so entrant stdout/stderr noise never
corrupts the wire protocol.
"""

from __future__ import annotations

import errno
import hashlib
import json
import os
import select
import shutil
import socket
import struct
import subprocess
import sys
import tempfile
import time
from collections.abc import Callable, Iterator, Sequence
from contextlib import contextmanager, suppress
from pathlib import Path
from typing import Protocol

from pydantic import Field

from etude.artifacts import stage_artifacts
from etude.cache import Cache
from etude.deadline import remaining
from etude.errors import EtudeError, sanitize
from etude.eval.records import ContainerRuntime, Entrant, ResourceLimits, UvRuntime
from etude.home import home
from etude.records import Record

__all__ = (
    "EntrantUsage",
    "EntrantFault",
    "EntrantChannel",
    "build_container_command",
    "open_entrants",
    "serve_channel",
)

_HEADER = struct.Struct("!I")
_STOP_SECONDS = 2.0
_STDERR_TAIL_BYTES = 4096

# Safe environment prefixes/keys forwarded into a UvRuntime subprocess.
# Secrets (ETUDE_SERVER_*, AWS_*, R2_*, HF_TOKEN, provider keys) are never inherited.
_SAFE_ENV_KEYS = frozenset(
    {
        "PATH",
        "LANG",
        "LC_ALL",
        "LC_CTYPE",
        "TERM",
        "CUDA_VISIBLE_DEVICES",
        "NVIDIA_VISIBLE_DEVICES",
        "LD_LIBRARY_PATH",
        "DYLD_LIBRARY_PATH",
        "DYLD_FALLBACK_LIBRARY_PATH",
        "OMP_NUM_THREADS",
        "OPENBLAS_NUM_THREADS",
        "MKL_NUM_THREADS",
        "NUMEXPR_NUM_THREADS",
        "VECLIB_MAXIMUM_THREADS",
        "BLIS_NUM_THREADS",
        "ETUDE_EVAL_DEVICE",
        "ETUDE_EVAL_CPUS",
        "ETUDE_EVAL_HOST_MEMORY_MB",
    }
)

# Pure-stdlib runner executed inside the entrant's own Python interpreter so an
# entrant environment never needs `etude` installed.
_STDLIB_ENTRY_SCRIPT = """
import importlib, os, socket, struct, sys

HEADER = struct.Struct("!I")
MAX_FRAME = int(os.environ.get("ETUDE_ENTRANT_MAX_FRAME_BYTES", str(64 * 1024 * 1024)))


def recv_exact(sock, n):
    buf = bytearray()
    while len(buf) < n:
        chunk = sock.recv(n - len(buf))
        if not chunk:
            if not buf:
                return None
            raise EOFError("truncated frame")
        buf.extend(chunk)
    return bytes(buf)


def load_handler(entrypoint):
    mod_name, sep, attr_name = entrypoint.partition(":")
    if not sep or not mod_name or not attr_name:
        raise ValueError(f"invalid entrypoint {entrypoint!r}; expected 'module:attr'")
    module = importlib.import_module(mod_name)
    obj = module
    for part in attr_name.split("."):
        obj = getattr(obj, part)
    if not callable(obj):
        raise TypeError(f"entrypoint {entrypoint!r} is not callable")
    return obj


def main():
    entrypoint = sys.argv[1]
    sock_path = os.environ["ETUDE_ENTRANT_SOCKET"]
    source_dir = os.environ.get("ETUDE_ENTRANT_SOURCE_DIR")
    if source_dir and source_dir not in sys.path:
        sys.path.insert(0, source_dir)
    handler = load_handler(entrypoint)
    if getattr(handler, "__etude_entrant_factory__", False):
        handler = handler()
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as sock:
        sock.connect(sock_path)
        while True:
            raw_len = recv_exact(sock, HEADER.size)
            if raw_len is None:
                return
            (length,) = HEADER.unpack(raw_len)
            if length > MAX_FRAME:
                raise ValueError(f"frame length {length} exceeds max {MAX_FRAME}")
            payload = recv_exact(sock, length)
            if payload is None:
                raise EOFError("truncated frame body")
            reply = handler(payload)
            if not isinstance(reply, (bytes, bytearray)):
                raise TypeError(f"entrant handler must return bytes, got {type(reply).__name__}")
            sock.sendall(HEADER.pack(len(reply)))
            sock.sendall(reply)


if __name__ == "__main__":
    main()
""".strip()


class EntrantUsage(Record):
    """Measured runtime statistics for one isolated entrant channel."""

    calls: int = Field(default=0, ge=0)
    total_seconds: float = Field(default=0.0, ge=0.0)
    max_decision_ms: float = Field(default=0.0, ge=0.0)
    p95_decision_ms: float = Field(default=0.0, ge=0.0)
    peak_memory_mb: float | None = None


class EntrantFault(EtudeError):
    """An isolated entrant crashed, timed out, or violated the channel protocol."""

    def __init__(self, entrant_key: str, code: str, detail: str) -> None:
        self.entrant_key = entrant_key
        super().__init__(code, 422, detail=sanitize(detail)[:2000])


class EntrantChannel(Protocol):
    """Framed request/reply channel to one live isolated entrant runtime."""

    entrant: Entrant

    def request(self, payload: bytes, *, timeout: float | None = None) -> bytes: ...

    def stats(self) -> EntrantUsage: ...


def _read_exact(sock: socket.socket, count: int, deadline: float | None) -> bytes | None:
    buf = bytearray()
    while len(buf) < count:
        if deadline is not None:
            left = deadline - time.monotonic()
            if left <= 0:
                raise TimeoutError("entrant request timed out")
            sock.settimeout(left)
        else:
            sock.settimeout(None)
        try:
            chunk = sock.recv(count - len(buf))
        except TimeoutError:
            raise TimeoutError("entrant request timed out") from None
        if not chunk:
            if not buf:
                return None
            raise EOFError("entrant closed connection mid-frame")
        buf.extend(chunk)
    return bytes(buf)


def _write_frame(
    sock: socket.socket, payload: bytes, *, max_frame_bytes: int, deadline: float | None
) -> None:
    if len(payload) > max_frame_bytes:
        raise ValueError(f"payload length {len(payload)} exceeds max {max_frame_bytes}")
    if deadline is not None:
        left = deadline - time.monotonic()
        if left <= 0:
            raise TimeoutError("entrant request timed out")
        sock.settimeout(left)
    else:
        sock.settimeout(None)
    sock.sendall(_HEADER.pack(len(payload)))
    sock.sendall(payload)


def _read_frame(
    sock: socket.socket, *, max_frame_bytes: int, deadline: float | None
) -> bytes | None:
    raw_len = _read_exact(sock, _HEADER.size, deadline)
    if raw_len is None:
        return None
    (length,) = _HEADER.unpack(raw_len)
    if length > max_frame_bytes:
        raise ValueError(f"entrant reply length {length} exceeds max {max_frame_bytes}")
    body = _read_exact(sock, length, deadline)
    if body is None:
        raise EOFError("entrant closed connection mid-frame")
    return body


def serve_channel(
    handler: Callable[[bytes], bytes],
    *,
    socket_path: Path | str | None = None,
    max_frame_bytes: int = 64 * 1024 * 1024,
) -> None:
    """Connect to `ETUDE_ENTRANT_SOCKET` and serve framed requests until EOF."""
    target = str(socket_path or os.environ["ETUDE_ENTRANT_SOCKET"])
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as sock:
        sock.connect(target)
        while True:
            payload = _read_frame(sock, max_frame_bytes=max_frame_bytes, deadline=None)
            if payload is None:
                return
            reply = handler(payload)
            _write_frame(sock, reply, max_frame_bytes=max_frame_bytes, deadline=None)


def _p95(values: Sequence[float]) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    index = min(len(ordered) - 1, int(0.95 * (len(ordered) - 1) + 0.999999))
    return ordered[index]


def _read_stderr_tail(path: Path) -> str:
    try:
        size = path.stat().st_size
        with path.open("rb") as stream:
            if size > _STDERR_TAIL_BYTES:
                stream.seek(size - _STDERR_TAIL_BYTES)
            text = stream.read().decode("utf-8", errors="replace").strip()
    except OSError:
        return ""
    return sanitize(text)


def _rss_mb(pid: int) -> float | None:
    # Read resident memory for a live child without external dependencies.
    proc_status = Path(f"/proc/{pid}/status")
    if proc_status.is_file():
        with suppress(OSError):
            for line in proc_status.read_text().splitlines():
                if line.startswith(("VmHWM:", "VmRSS:")):
                    parts = line.split()
                    if len(parts) >= 2 and parts[1].isdigit():
                        return int(parts[1]) / 1024.0
    return None


class _UnixEntrantChannel:
    """Live host-side channel bound to one isolated child process or container."""

    def __init__(
        self,
        entrant: Entrant,
        conn: socket.socket,
        process: subprocess.Popen[bytes],
        stderr_path: Path,
        limits: ResourceLimits,
        *,
        container_name: str | None = None,
        container_engine: str = "docker",
    ) -> None:
        self.entrant = entrant
        self._conn = conn
        self._process = process
        self._stderr_path = stderr_path
        self._limits = limits
        self._container_name = container_name
        self._container_engine = container_engine
        self._latencies_ms: list[float] = []
        self._total_seconds = 0.0
        self._peak_memory_mb: float | None = None
        self._closed = False
        self._started = time.monotonic()

    def _effective_timeout(self, timeout: float | None) -> float | None:
        candidates: list[float] = []
        if timeout is not None:
            candidates.append(timeout)
        if self._limits.max_decision_seconds is not None:
            candidates.append(self._limits.max_decision_seconds)
        if self._limits.max_wall_seconds is not None:
            wall_left = self._limits.max_wall_seconds - (time.monotonic() - self._started)
            candidates.append(max(0.0, wall_left))
        try:
            caller_left = remaining()
        except TimeoutError:
            candidates.append(0.0)
        else:
            if caller_left is not None:
                candidates.append(caller_left)
        return min(candidates) if candidates else None

    def _fault(self, code: str, message: str) -> EntrantFault:
        tail = _read_stderr_tail(self._stderr_path)
        detail = f"{self.entrant.label}: {message}"
        if tail:
            detail = f"{detail} | stderr: {tail}"
        return EntrantFault(self.entrant.key, code, detail)

    def request(self, payload: bytes, *, timeout: float | None = None) -> bytes:
        if self._closed:
            raise self._fault("entrant_closed", "channel is closed")
        effective = self._effective_timeout(timeout)
        deadline = None if effective is None else time.monotonic() + effective
        started = time.monotonic()
        try:
            _write_frame(
                self._conn,
                payload,
                max_frame_bytes=self._limits.max_frame_bytes,
                deadline=deadline,
            )
            reply = _read_frame(
                self._conn,
                max_frame_bytes=self._limits.max_frame_bytes,
                deadline=deadline,
            )
        except TimeoutError as error:
            self.close(force=True)
            raise self._fault(
                "entrant_timeout",
                f"exceeded timeout ({effective:.3f}s)"
                if effective is not None
                else "request timed out",
            ) from error
        except ValueError as error:
            self.close(force=True)
            raise self._fault("entrant_frame_too_large", str(error)) from error
        except (EOFError, OSError) as error:
            code = self._process.poll()
            self.close(force=True)
            suffix = f" (exit {code})" if code is not None else ""
            raise self._fault("entrant_crashed", f"connection lost{suffix}: {error}") from error
        if reply is None:
            code = self._process.poll()
            self.close(force=True)
            suffix = f" (exit {code})" if code is not None else ""
            raise self._fault("entrant_crashed", f"entrant closed channel unexpectedly{suffix}")
        elapsed = time.monotonic() - started
        self._total_seconds += elapsed
        self._latencies_ms.append(elapsed * 1000.0)
        rss = _rss_mb(self._process.pid)
        if rss is not None:
            self._peak_memory_mb = max(self._peak_memory_mb or 0.0, rss)
        return reply

    def stats(self) -> EntrantUsage:
        return EntrantUsage(
            calls=len(self._latencies_ms),
            total_seconds=self._total_seconds,
            max_decision_ms=max(self._latencies_ms, default=0.0),
            p95_decision_ms=_p95(self._latencies_ms),
            peak_memory_mb=self._peak_memory_mb,
        )

    def close(self, *, force: bool = False) -> None:
        if self._closed:
            return
        self._closed = True
        with suppress(OSError):
            self._conn.shutdown(socket.SHUT_RDWR)
        with suppress(OSError):
            self._conn.close()
        if not force:
            try:
                self._process.wait(timeout=_STOP_SECONDS)
                return
            except subprocess.TimeoutExpired:
                pass
        if self._container_name is not None:
            with suppress(OSError, subprocess.SubprocessError):
                subprocess.run(
                    [self._container_engine, "kill", self._container_name],
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL,
                    timeout=5.0,
                    check=False,
                )
        with suppress(OSError):
            self._process.terminate()
        try:
            self._process.wait(timeout=_STOP_SECONDS)
        except subprocess.TimeoutExpired:
            with suppress(OSError):
                self._process.kill()
            with suppress(subprocess.TimeoutExpired):
                self._process.wait(timeout=_STOP_SECONDS)


def _sanitized_uv_env(
    entrant: Entrant,
    *,
    socket_path: Path,
    artifacts_dir: Path,
    source_dir: Path | None,
    scratch_dir: Path,
    limits: ResourceLimits,
) -> dict[str, str]:
    env = {key: value for key, value in os.environ.items() if key in _SAFE_ENV_KEYS}
    env.update(
        {
            "ETUDE_ENTRANT_SOCKET": str(socket_path),
            "ETUDE_ENTRANT_ARTIFACTS_DIR": str(artifacts_dir),
            "ETUDE_ENTRANT_CONFIG": json.dumps(
                entrant.config, sort_keys=True, separators=(",", ":")
            ),
            "ETUDE_ENTRANT_KEY": entrant.key,
            "ETUDE_ENTRANT_MAX_FRAME_BYTES": str(limits.max_frame_bytes),
            "TMPDIR": str(scratch_dir),
            "PYTHONUNBUFFERED": "1",
        }
    )
    if source_dir is not None:
        env["ETUDE_ENTRANT_SOURCE_DIR"] = str(source_dir)
    return env


def _resolve_uv_source(runtime: UvRuntime, *, env_root: Path) -> tuple[Path, Path]:
    """Verify `uv.lock` digest and return `(source_dir, python_executable)` for a `UvRuntime`."""
    source_text = runtime.source
    if source_text.startswith("file://"):
        source_dir = Path(source_text.removeprefix("file://")).resolve()
    else:
        candidate = Path(source_text)
        if candidate.exists():
            source_dir = candidate.resolve()
        else:
            source_dir = _clone_git_source(source_text, runtime.revision, env_root)
    if not source_dir.is_dir():
        raise EtudeError("entrant_source_missing", 422, detail=f"not a directory: {source_dir}")

    lock_path = source_dir / "uv.lock"
    if not lock_path.is_file():
        raise EtudeError(
            "entrant_lock_missing",
            422,
            detail=f"UvRuntime requires uv.lock at {lock_path}",
        )
    actual_lock = hashlib.sha256(lock_path.read_bytes()).hexdigest()
    if actual_lock != runtime.lock_sha256:
        raise EtudeError(
            "entrant_lock_mismatch",
            422,
            detail=f"uv.lock digest {actual_lock} != pinned {runtime.lock_sha256}",
        )

    venv_key = hashlib.sha256(
        f"{runtime.revision}:{runtime.lock_sha256}:{runtime.python}".encode()
    ).hexdigest()[:24]
    venv_dir = env_root / "venvs" / venv_key
    python_bin = venv_dir / "bin" / "python"
    if not python_bin.is_file():
        _prepare_uv_venv(source_dir, venv_dir, runtime.python)
    return source_dir, python_bin


def _clone_git_source(url: str, revision: str, env_root: Path) -> Path:
    checkout_key = hashlib.sha256(f"{url}@{revision}".encode()).hexdigest()[:24]
    checkout = env_root / "sources" / checkout_key
    if checkout.is_dir():
        return checkout
    checkout.parent.mkdir(parents=True, exist_ok=True)
    partial = env_root / "sources" / f".{checkout_key}.{os.getpid()}"
    if partial.exists():
        shutil.rmtree(partial)
    try:
        subprocess.run(
            ["git", "clone", "--no-checkout", url, str(partial)],
            check=True,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.PIPE,
            text=True,
            timeout=remaining(),
        )
        subprocess.run(
            ["git", "-C", str(partial), "checkout", "--detach", revision],
            check=True,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.PIPE,
            text=True,
            timeout=remaining(),
        )
        try:
            partial.replace(checkout)
        except OSError as error:
            if error.errno not in (errno.EEXIST, errno.ENOTEMPTY) or not checkout.is_dir():
                raise
            shutil.rmtree(partial, ignore_errors=True)
    except subprocess.CalledProcessError as error:
        shutil.rmtree(partial, ignore_errors=True)
        raise EtudeError(
            "entrant_source_clone_failed",
            422,
            detail=sanitize(error.stderr or str(error)),
        ) from error
    return checkout


_UV_BUILD_ENV_KEYS = (
    "PATH",
    "HOME",
    "TMPDIR",
    "TEMP",
    "TMP",
    "LANG",
    "LC_ALL",
    "USER",
    "LOGNAME",
    "SSL_CERT_FILE",
    "SSL_CERT_DIR",
    "UV_CACHE_DIR",
    "UV_PYTHON_INSTALL_DIR",
    "UV_PYTHON_PREFERENCE",
    "XDG_CACHE_HOME",
)


def _uv_build_env(venv_path: Path) -> dict[str, str]:
    """Build a minimal non-secret env so untrusted uv sync build hooks cannot read host secrets."""
    env = {key: value for key in _UV_BUILD_ENV_KEYS if (value := os.environ.get(key)) is not None}
    env["UV_PROJECT_ENVIRONMENT"] = str(venv_path)
    return env


def _prepare_uv_venv(source_dir: Path, venv_dir: Path, python_version: str) -> None:
    venv_dir.parent.mkdir(parents=True, exist_ok=True)
    partial = venv_dir.parent / f".{venv_dir.name}.{os.getpid()}"
    if partial.exists():
        shutil.rmtree(partial)
    running_version = f"{sys.version_info.major}.{sys.version_info.minor}"
    python_arg = sys.executable if python_version == running_version else python_version
    pyproject = source_dir / "pyproject.toml"
    env = _uv_build_env(partial)
    try:
        if pyproject.is_file():
            result = subprocess.run(
                [
                    "uv",
                    "sync",
                    "--locked",
                    "--no-dev",
                    "--no-install-project",
                    "--python",
                    python_arg,
                    "--project",
                    str(source_dir),
                ],
                env=env,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.PIPE,
                text=True,
                timeout=remaining(),
                check=False,
            )
            if result.returncode != 0:
                shutil.rmtree(partial, ignore_errors=True)
                raise EtudeError(
                    "entrant_uv_sync_failed",
                    422,
                    detail=sanitize(result.stderr or f"uv sync exited {result.returncode}"),
                )
        else:
            subprocess.run(
                ["uv", "venv", "--python", python_arg, str(partial)],
                env=env,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.PIPE,
                text=True,
                timeout=remaining(),
                check=True,
            )
        try:
            partial.replace(venv_dir)
        except OSError as error:
            if error.errno not in (errno.EEXIST, errno.ENOTEMPTY) or not venv_dir.is_dir():
                raise
            shutil.rmtree(partial, ignore_errors=True)
    except subprocess.CalledProcessError as error:
        shutil.rmtree(partial, ignore_errors=True)
        raise EtudeError(
            "entrant_uv_venv_failed",
            422,
            detail=sanitize(error.stderr or str(error)),
        ) from error


def _default_container_user() -> str:
    getuid = getattr(os, "getuid", None)
    getgid = getattr(os, "getgid", None)
    if getuid is not None and getgid is not None:
        uid = int(getuid())
        gid = int(getgid())
        if uid > 0:
            return f"{uid}:{gid}"
    return "65534:65534"


def build_container_command(
    entrant: Entrant,
    *,
    socket_dir: Path,
    artifacts_dir: Path,
    limits: ResourceLimits,
    container_name: str,
    engine: str = "docker",
    device: str = "cpu",
    user: str | None = None,
) -> list[str]:
    """Construct the hardened OCI `run` invocation for a `ContainerRuntime` entrant."""
    if not isinstance(entrant.runtime, ContainerRuntime):
        raise TypeError("build_container_command requires a ContainerRuntime entrant")
    resolved_user = user or _default_container_user()
    command = [
        engine,
        "run",
        "--rm",
        "--init",
        "--name",
        container_name,
        "--user",
        resolved_user,
        f"--network={limits.network}",
        "--read-only",
        "--cap-drop=ALL",
        "--security-opt=no-new-privileges:true",
        "--tmpfs",
        "/tmp:rw,noexec,nosuid,size=256m",
        "--mount",
        f"type=bind,source={socket_dir},target=/run/etude",
        "--mount",
        f"type=bind,source={artifacts_dir},target=/entrant/artifacts,readonly",
    ]
    if limits.max_cpus is not None:
        command.extend(["--cpus", f"{limits.max_cpus:g}"])
    if limits.max_memory_mb is not None:
        command.extend(["--memory", f"{limits.max_memory_mb}m"])
    if limits.pids_limit is not None:
        command.extend(["--pids-limit", str(limits.pids_limit)])
    if device == "cuda" and (limits.allow_gpu or "gpu" in entrant.compute_class):
        command.extend(["--gpus", "all"])
    command.extend(
        [
            "-e",
            "ETUDE_ENTRANT_SOCKET=/run/etude/s",
            "-e",
            "ETUDE_ENTRANT_ARTIFACTS_DIR=/entrant/artifacts",
            "-e",
            "ETUDE_ENTRANT_CONFIG="
            + json.dumps(entrant.config, sort_keys=True, separators=(",", ":")),
            "-e",
            f"ETUDE_ENTRANT_KEY={entrant.key}",
            "-e",
            f"ETUDE_ENTRANT_MAX_FRAME_BYTES={limits.max_frame_bytes}",
            entrant.runtime.reference,
            *entrant.runtime.command,
        ]
    )
    return command


def _accept_entrant(
    listener: socket.socket,
    process: subprocess.Popen[bytes],
    entrant: Entrant,
    stderr_path: Path,
    startup_seconds: float,
) -> socket.socket:
    deadline = time.monotonic() + startup_seconds
    listener.setblocking(False)
    while True:
        code = process.poll()
        if code is not None:
            tail = _read_stderr_tail(stderr_path)
            detail = f"{entrant.label}: exited with status {code} before connecting"
            if tail:
                detail = f"{detail} | stderr: {tail}"
            raise EntrantFault(entrant.key, "entrant_startup_failed", detail)
        left = deadline - time.monotonic()
        if left <= 0:
            tail = _read_stderr_tail(stderr_path)
            detail = f"{entrant.label}: did not connect within {startup_seconds:.1f}s"
            if tail:
                detail = f"{detail} | stderr: {tail}"
            raise EntrantFault(entrant.key, "entrant_startup_timeout", detail)
        ready, _, _ = select.select([listener], [], [], min(0.05, left))
        if ready:
            conn, _ = listener.accept()
            conn.setblocking(True)
            return conn


def _start_entrant(
    entrant: Entrant,
    *,
    limits: ResourceLimits,
    cache: Cache,
    holder: str,
    work_dir: Path,
    sock_dir: Path,
    env_root: Path,
    container_engine: str,
    hf_endpoint: str | None,
) -> _UnixEntrantChannel:
    short = hashlib.sha256(entrant.key.encode()).hexdigest()[:12]
    entrant_dir = work_dir / short
    artifacts_dir = entrant_dir / "artifacts"
    scratch_dir = entrant_dir / "tmp"
    artifacts_dir.mkdir(parents=True, exist_ok=True)
    scratch_dir.mkdir(parents=True, exist_ok=True)
    if entrant.artifacts:
        stage_artifacts(
            entrant.artifacts,
            artifacts_dir,
            holder=holder,
            cache=cache,
            hf_endpoint=hf_endpoint,
        )

    entrant_sock_dir = sock_dir / short
    entrant_sock_dir.mkdir(parents=True, exist_ok=True)
    sock_path = entrant_sock_dir / "s"
    stderr_path = entrant_dir / "stderr.log"

    listener = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    process: subprocess.Popen[bytes] | None = None
    container_name: str | None = None
    try:
        listener.bind(str(sock_path))
        listener.listen(1)
        if isinstance(entrant.runtime, UvRuntime):
            source_dir, python_bin = _resolve_uv_source(entrant.runtime, env_root=env_root)
            cmd = [str(python_bin), "-c", _STDLIB_ENTRY_SCRIPT, entrant.runtime.entrypoint]
            env = _sanitized_uv_env(
                entrant,
                socket_path=sock_path,
                artifacts_dir=artifacts_dir,
                source_dir=source_dir,
                scratch_dir=scratch_dir,
                limits=limits,
            )
            with stderr_path.open("wb") as stderr_file:
                process = subprocess.Popen(
                    cmd,
                    env=env,
                    cwd=str(scratch_dir),
                    stdin=subprocess.DEVNULL,
                    stdout=stderr_file,
                    stderr=subprocess.STDOUT,
                )
        else:
            container_name = f"etude-entrant-{short}-{os.getpid()}"
            device = os.environ.get("ETUDE_EVAL_DEVICE", "cpu")
            cmd = build_container_command(
                entrant,
                socket_dir=entrant_sock_dir,
                artifacts_dir=artifacts_dir,
                limits=limits,
                container_name=container_name,
                engine=container_engine,
                device=device,
            )
            with stderr_path.open("wb") as stderr_file:
                process = subprocess.Popen(
                    cmd,
                    stdin=subprocess.DEVNULL,
                    stdout=stderr_file,
                    stderr=subprocess.STDOUT,
                )

        conn = _accept_entrant(listener, process, entrant, stderr_path, limits.startup_seconds)
        return _UnixEntrantChannel(
            entrant,
            conn,
            process,
            stderr_path,
            limits,
            container_name=container_name,
            container_engine=container_engine,
        )
    except BaseException:
        if process is not None:
            if container_name is not None:
                with suppress(OSError, subprocess.SubprocessError):
                    subprocess.run(
                        [container_engine, "kill", container_name],
                        stdout=subprocess.DEVNULL,
                        stderr=subprocess.DEVNULL,
                        timeout=5.0,
                        check=False,
                    )
            with suppress(OSError):
                process.terminate()
            with suppress(subprocess.TimeoutExpired):
                process.wait(timeout=_STOP_SECONDS)
            if process.poll() is None:
                with suppress(OSError):
                    process.kill()
        raise
    finally:
        listener.close()


def _short_socket_root() -> Path:
    # Keep Unix domain socket paths well below macOS's 104-byte AF_UNIX limit.
    candidate = tempfile.gettempdir()
    base = candidate if len(candidate) <= 48 else "/tmp"
    return Path(tempfile.mkdtemp(prefix="etude-s-", dir=base))


@contextmanager
def open_entrants(
    entrants: Sequence[Entrant],
    *,
    limits: ResourceLimits = ResourceLimits(),
    cache: Cache | None = None,
    env_root: Path | None = None,
    container_engine: str = "docker",
    hf_endpoint: str | None = None,
) -> Iterator[dict[str, EntrantChannel]]:
    """Stage pinned artifacts and launch one isolated channel per unique `Entrant.key`."""
    unique: dict[str, Entrant] = {entrant.key: entrant for entrant in entrants}
    active_cache = cache or Cache()
    active_env_root = env_root or (home() / "entrants")
    holder = f"entrant-{os.getpid()}-{int(time.monotonic() * 1000)}"
    sock_root = _short_socket_root()
    work_root = Path(tempfile.mkdtemp(prefix="etude-entrant-"))
    channels: dict[str, _UnixEntrantChannel] = {}
    try:
        for key, entrant in unique.items():
            channels[key] = _start_entrant(
                entrant,
                limits=limits,
                cache=active_cache,
                holder=holder,
                work_dir=work_root,
                sock_dir=sock_root,
                env_root=active_env_root,
                container_engine=container_engine,
                hf_endpoint=hf_endpoint,
            )
        yield dict(channels)
    finally:
        for channel in channels.values():
            channel.close()
        active_cache.release(holder)
        shutil.rmtree(sock_root, ignore_errors=True)
        shutil.rmtree(work_root, ignore_errors=True)
