"""Enroll a host, send its heartbeats and run the sessions they bring back.

Each heartbeat carries a `SessionReport` of every session this host holds; the
reply carries each open session's `Outbox`. `_Host` lays an outbox out as a
session folder (`$ETUDE_HOME/machine/sessions/SESSION`), spawns `etude worker`
on it without `ETUDE_SERVER_*`, and reads the folder back for the next report.
Workers outlive this process, so a job that ends while Etude Server or this
host is down reports its real exit on the next heartbeat.
"""

from __future__ import annotations

import os
import platform
import signal
import socket
import sys
import time
from collections import Counter
from contextlib import ExitStack, suppress
from datetime import UTC, datetime
from pathlib import Path
from select import select
from subprocess import DEVNULL, STDOUT, Popen, SubprocessError, TimeoutExpired
from tempfile import NamedTemporaryFile
from types import FrameType
from typing import Self

from pydantic import ValidationError

from etude.deadline import limit_time, remaining
from etude.errors import EtudeError, LauncherError, sanitize
from etude.hardware import (
    Accelerator,
    Device,
    available_cpus,
    detect_accelerator,
    memory_bytes,
    sample_telemetry,
)
from etude.home import home
from etude.identity import machine_name
from etude.launch.environment import startup_timeout
from etude.launch.schemas import (
    COURIER_DELIVERED,
    OUTBOX_PATH,
    MachineHeartbeat,
    MachineReply,
    Observation,
    Outbox,
    Packet,
    SessionReport,
    Work,
    read_progress,
)
from etude.launch.storage.files import write, write_bytes
from etude.launch.usage import Transfer
from etude.push import (
    MAX_MACHINE_REQUEST_BYTES,
    IssuerKey,
    KeyRefused,
    MachineCredential,
    MachineGPU,
    MachineHardware,
    MachineJoinRequest,
    ServerOrigin,
    ServerSigner,
    Telemetry,
    configured_origin,
    get_machine_source,
    post_machine_join,
    put_heartbeat,
)

_JOIN_EXCHANGE_SECONDS = 5
_HEARTBEAT_EXCHANGE_SECONDS = 30
_SOURCE_SECONDS = 60
_SHUTDOWN_SECONDS = 5
_PROBE_SECONDS = 5
# A joined host may be handed work at any time; any other only reports inventory.
_JOINED_HEARTBEAT_SECONDS = 5
_HEARTBEAT_SECONDS = 30


class Membership(MachineCredential):
    """The identity and heartbeat credential assigned to this host."""

    origin: ServerOrigin

    @classmethod
    def read(cls, path: Path) -> Self | None:
        try:
            return cls.model_validate_json(path.read_bytes())
        except FileNotFoundError:
            return None
        except ValidationError:
            raise LauncherError(
                f"invalid machine membership at {path}", fix="join again with a fresh --token"
            ) from None

    def signer(self) -> ServerSigner:
        return ServerSigner(self.origin, IssuerKey.parse(self.key))


def _enroll(path: Path | None, token: str, name: str | None) -> Membership:
    origin = configured_origin()
    if origin is None:
        raise LauncherError("set ETUDE_SERVER_URL to exchange a join token")
    try:
        request = MachineJoinRequest(name=machine_name(name), ephemeral=path is None)
    except ValidationError:
        raise LauncherError(
            "machine name must be 1-255 characters without '/' or controls"
        ) from None
    if path is None:
        delay = 1
        while True:
            remaining()
            try:
                response = post_machine_join(origin, token, request, seconds=_JOIN_EXCHANGE_SECONDS)
            except OSError as error:
                left = remaining()
                if left is None:
                    raise  # No provisioned startup allowance to retry within.
                if delay == 1:
                    detail = sanitize(" ".join(str(error).splitlines()))
                    print(
                        f"Etude Server at {origin}: {detail}; retrying join",
                        file=sys.stderr,
                        flush=True,
                    )
                time.sleep(min(delay, left))
                delay = min(delay * 2, _HEARTBEAT_SECONDS)
            else:
                return Membership(origin=origin, name=response.name, key=response.key)
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    # Open a private file before spending the token. Replace the prior record only on success.
    with NamedTemporaryFile(dir=path.parent, prefix=".machine-", delete_on_close=False) as staged:
        try:
            response = post_machine_join(origin, token, request, seconds=_JOIN_EXCHANGE_SECONDS)
        except EtudeError as error:
            if error.code != "join_token_used":
                raise
            prior = None
            with suppress(OSError, LauncherError):
                prior = Membership.read(path)
            if prior is None or prior.origin != origin:
                raise
            raise EtudeError(
                error.code,
                error.status,
                detail=f"this host is already joined as {prior.name}",
                fix="run etude machine join without --token",
            ) from None
        membership = Membership(origin=origin, name=response.name, key=response.key)
        staged.write(membership.model_dump_json().encode())
        staged.close()
        Path(staged.name).replace(path)
    return membership


def _join_credentials(
    name: str | None, token: str | None, *, ephemeral: bool
) -> tuple[ServerSigner, str, bool]:
    """Return the signer, the machine name and whether both come from this host's membership."""
    if ephemeral and token is None:
        raise LauncherError("etude machine join --ephemeral requires --token or ETUDE_JOIN_TOKEN")
    path = None if ephemeral else home() / "machine.json"
    if token is not None:
        joined = _enroll(path, token, name)
        print(f"joined as {joined.name}", flush=True)
        return joined.signer(), joined.name, True
    assert path is not None  # an ephemeral join always exchanges a token
    membership = Membership.read(path)
    if membership is not None:
        if name is not None and name != membership.name:
            raise LauncherError(
                f"this host is already joined as {membership.name}",
                fix="omit NAME to heartbeat as that machine, or rejoin with a fresh --token",
            )
        return membership.signer(), membership.name, True
    signer = ServerSigner.configured()
    if signer is None:
        raise LauncherError(
            "use --token, a saved machine membership, or set ETUDE_SERVER_URL and ETUDE_SERVER_KEY"
        )
    return signer, machine_name(name), False


def _probe_hardware() -> MachineHardware:
    cpus = None
    memory = None
    accelerator = None
    with limit_time(_PROBE_SECONDS):
        with suppress(OSError, ValueError):
            cpus = available_cpus()
        with suppress(OSError, ValueError, SubprocessError):
            memory = memory_bytes(timeout=remaining())
        with suppress(OSError, ValueError, SubprocessError):
            accelerator = detect_accelerator(timeout=remaining())
    kind: Device | None = None
    gpus: tuple[MachineGPU, ...] = ()
    if isinstance(accelerator, Accelerator):
        kind = accelerator.kind
        gpus = tuple(
            MachineGPU(
                name=gpu.name,
                count=count,
                memory_gb=gpu.memory_mib / 1024 if gpu.memory_mib else None,
            )
            for gpu, count in Counter(accelerator.gpus).items()
        )
    elif accelerator in ("no accelerator detected", "CUDA_VISIBLE_DEVICES hides GPUs"):
        kind = "cpu"
    return MachineHardware(
        cpus=cpus,
        memory_gb=memory / 1024**3 if memory is not None and memory > 0 else None,
        accelerator=kind,
        gpus=gpus,
        platform=platform.system() or None,
        arch=platform.machine() or None,
    )


_TELEMETRY_SECONDS = 30.0
_TELEMETRY_TIMEOUT_SECONDS = 1.0


def _sample_telemetry(*, total_memory_mb: float | None = None) -> Telemetry | None:
    sample = None
    with limit_time(_TELEMETRY_TIMEOUT_SECONDS), suppress(OSError, ValueError, SubprocessError):
        sample = sample_telemetry(timeout=remaining(), total_memory_mb=total_memory_mb)
    if sample is None or sample.is_empty():
        return None
    return Telemetry(
        cpu_load_1m=sample.cpu_load_1m,
        memory_used_mb=sample.memory_used_mb,
        memory_total_mb=sample.memory_total_mb,
        gpu_util_percent=sample.gpu_util_percent,
        gpu_memory_used_mb=sample.gpu_memory_used_mb,
        gpu_memory_total_mb=sample.gpu_memory_total_mb,
    )


class _Host:
    """This host's session folders, as `etude worker` reads and writes them."""

    def __init__(
        self, signer: ServerSigner, name: str, root: Path, *, ephemeral: bool = False
    ) -> None:
        self._signer, self._name = signer, name
        self._ephemeral = ephemeral
        self._sessions = root.resolve() / "sessions"
        self._sources = root / "sources"  # archives by SHA256, shared by sessions
        self._open: dict[str, str | None] = {}  # open sessions and their last applied digest
        self._children: dict[str, Popen[bytes]] = {}
        self._usage_position = 0

    def reports(self) -> dict[str, SessionReport]:
        """Open sessions, including their final journals while the server still knows them."""
        self._children = {
            name: child for name, child in self._children.items() if child.poll() is None
        }
        if not self._sessions.is_dir():
            return {}
        reports: dict[str, SessionReport] = {}
        for session in sorted(self._sessions.iterdir()):
            if not session.is_dir():
                continue
            courier = (session / "start-claim").exists()
            if courier:
                path = session / OUTBOX_PATH
                if path.exists() and (session / COURIER_DELIVERED).exists():
                    try:
                        path.unlink(missing_ok=True)
                    except OSError as error:
                        detail = sanitize(" ".join(str(error).splitlines()))
                        print(f"session {session.name}: {detail}", file=sys.stderr, flush=True)
            if not courier and not (session / "packet.json").exists() and _ended(session) is None:
                continue
            if session.name not in self._open and _ended(session) is not None:
                continue
            # Check the process before reading progress so dead processes report a final journal.
            alive = self._alive(session)
            started = (session / "pid").exists()
            ended_at = None if alive else _ended(session)
            if not alive and ended_at is None and (courier or started):
                # An acknowledged end request is not replayed when its child later dies.
                ended_at = datetime.now(UTC)
                write(session / "ended", ended_at.isoformat())
            attempts = session / "attempts"
            names = sorted(attempts.iterdir()) if attempts.is_dir() else []
            reports[session.name] = SessionReport(
                observation=Observation(
                    alive=alive,
                    progress=tuple(
                        read_progress(attempt, require_delivered=courier) for attempt in names
                    ),
                ),
                started=started,
                # A courier owns the session through its worker's exit and final delivery.
                ended_at=ended_at,
                outbox=self._open.get(session.name),
            )
        return reports

    def heartbeat(self, beat: MachineHeartbeat) -> MachineReply:
        """Send current progress and one bounded batch from the open session's journal."""
        reports = self.reports()
        # Web admits one open session per machine. After a join restart, its
        # first reply tells us which journal to read. Replayed IDs deduplicate.
        session = next(iter(self._open), None)
        report = reports.get(session) if session is not None else None
        finished = self._ephemeral and report is not None and report.ended_at is not None
        beat = beat.model_copy(update={"sessions": reports, "ended": beat.ended or finished})
        body = beat.model_dump_json().encode()
        end = self._usage_position
        if session is not None and report is not None:
            batch, end = self._transfers(session, MAX_MACHINE_REQUEST_BYTES - len(body))
            if batch:
                reports[session] = report.model_copy(
                    update={
                        "observation": report.observation.model_copy(update={"transfers": batch})
                    }
                )
                body = beat.model_copy(update={"sessions": reports}).model_dump_json().encode()
            else:
                self._usage_position = end  # no valid records to acknowledge
        reply = MachineReply.model_validate_json(
            put_heartbeat(self._signer, self._name, body, seconds=_HEARTBEAT_EXCHANGE_SECONDS),
            extra="ignore",
        )
        if session is not None and reply.usage_accepted == session:
            self._usage_position = end
        return reply

    def _transfers(self, session: str, budget: int) -> tuple[tuple[Transfer, ...], int]:
        path = self._sessions / session / "usage.jsonl"
        position = self._usage_position
        events: list[Transfer] = []
        if budget <= 0:
            return (), position
        try:
            with path.open("rb") as usage:
                usage.seek(position)
                block = usage.read(MAX_MACHINE_REQUEST_BYTES)
        except FileNotFoundError:
            return (), position
        # Both the read and the encoded events are bounded. A partial line
        # may still be appending, so leave it for the next heartbeat.
        lines = block.split(b"\n")
        for line in lines[:-1]:
            try:
                event = Transfer.model_validate_json(line)
            except ValueError:
                position += len(line) + 1
                continue
            cost = len(event.model_dump_json().encode()) + bool(events)
            if cost > budget:
                break
            budget -= cost
            position += len(line) + 1
            events.append(event)
        return tuple(events), position

    def _alive(self, session: Path) -> bool:
        child = self._children.get(session.name)
        if child is not None and child.poll() is None:
            return True
        return _running(_pid(session, "courier-pid")) or (
            _ended(session) is None and _running(_pid(session, "pid"))
        )

    def _end(self, session: Path) -> None:
        if not self._alive(session):
            if _ended(session) is None:
                write(session / "ended", datetime.now(UTC).isoformat())
            return
        pid = _pid(session, "courier-pid")
        child = self._children.get(session.name)
        if pid is None and child is not None and (session / "start-claim").exists():
            pid = child.pid
        if _running(pid):
            if _ended(session) is not None:
                return  # let the courier finish delivery after its worker has exited
            if not (session / "pid").exists():
                (session / "cancel-start").touch()
        else:
            pid = _pid(session, "pid") or (None if child is None else child.pid)
        if pid is not None:
            with suppress(ProcessLookupError):
                os.kill(pid, signal.SIGTERM)

    def apply(self, reply: MachineReply) -> None:
        previous = self._open
        self._open = {name: previous.get(name) for name in reply.unchanged}
        for outbox in reply.sessions:
            name = outbox.packet.session
            self._open[name] = previous.get(name)
            try:
                self._apply(outbox)
            except OSError as error:
                # The next heartbeat brings the same outbox again.
                detail = sanitize(" ".join(str(error).splitlines()))
                print(f"session {name}: {detail}", file=sys.stderr, flush=True)
            else:
                self._open[name] = reply.digest
        if self._open.keys() != previous.keys():
            self._usage_position = 0

    def drain(self) -> None:
        """Stop local workers and let their couriers finish within the caller's allowance."""
        for session in self._children:
            self._end(self._sessions / session)
        for child in self._children.values():
            with suppress(TimeoutError, TimeoutExpired):
                child.wait(timeout=remaining())

    def _apply(self, outbox: Outbox) -> None:
        packet = outbox.packet
        session = self._sessions / packet.session
        if outbox.end:
            session.mkdir(parents=True, mode=0o700, exist_ok=True)
            self._end(session)
            return
        if outbox.storage is not None:
            # The join alone owns the local outbox. A replay cannot repopulate it
            # after the courier has recorded final delivery.
            if (session / COURIER_DELIVERED).exists():
                return
            path = session / OUTBOX_PATH
            path.parent.mkdir(parents=True, mode=0o700, exist_ok=True)
            write(path, outbox.model_dump_json())
            self._start_courier(session, packet)
            return
        if not (session / "packet.json").exists():
            session.mkdir(parents=True, mode=0o700, exist_ok=True)
            for work in packet.work:
                self._place_source(session, work)
            packet.place(session, outbox.grants)
            try:
                self._start_worker(session, packet)
            except OSError as error:
                # No worker will write its end: record it so the report is final.
                write(session / "ended", datetime.now(UTC).isoformat())
                raise OSError(f"worker did not start: {error}") from error
            write(session / "pid", str(self._children[session.name].pid))
        if outbox.stop:
            stop = session / "stop"
            stop.mkdir(exist_ok=True)
            for attempt in outbox.stop:
                (stop / attempt).touch(exist_ok=True)
        for work in outbox.work:
            if not (session / "work" / f"{work.attempt}.json").exists():
                self._place_source(session, work)
                (session / "work").mkdir(exist_ok=True)
                work.place(session, outbox.grants.get(work.attempt))
        if outbox.finish:
            (session / "finish").touch(exist_ok=True)

    def _start_worker(self, session: Path, packet: Packet) -> None:
        if (session / "cancel-start").exists():
            raise OSError("startup cancelled before worker entry")
        limits = [d for d in (packet.deadline, packet.startup_deadline) if d is not None]
        if limits and datetime.now(UTC) >= min(limits):
            raise TimeoutError("startup or rental deadline reached before worker entry")
        self._spawn(session, ["etude", "worker", str(session)], "session.log")

    def _start_courier(self, session: Path, packet: Packet) -> None:
        """Run the session's courier once: it reads the packet and runs the worker."""
        session.mkdir(parents=True, mode=0o700, exist_ok=True)
        try:
            with (session / "start-claim").open("x"):
                pass
        except FileExistsError:
            return
        provider_cutoff = os.environ.get("ETUDE_STARTUP_DEADLINE") if self._ephemeral else None
        limits = [
            d
            for d in (
                packet.startup_deadline,
                datetime.fromisoformat(provider_cutoff) if provider_cutoff else None,
            )
            if d is not None
        ]
        deadline = min(limits) if limits else None
        try:
            self._spawn(
                session,
                ["etude.launch.worker.courier", str(session)],
                "courier.log",
                ETUDE_SESSION=packet.session,
                ETUDE_DEADLINE=os.environ.get("ETUDE_DEADLINE", "") if self._ephemeral else "",
                ETUDE_STARTUP_DEADLINE="" if deadline is None else deadline.isoformat(),
                ETUDE_STARTUP_CANCEL=str(session / "cancel-start"),
            )
        except OSError as error:
            write(session / "ended", datetime.now(UTC).isoformat())
            raise OSError(f"courier did not start: {error}") from error
        write(session / "courier-pid", str(self._children[session.name].pid))

    def _spawn(self, session: Path, args: list[str], log_name: str, **settings: str) -> None:
        environment = {
            name: value
            for name, value in os.environ.items()
            if not name.startswith("ETUDE_SERVER_")
            and name
            not in {
                "ETUDE_DEADLINE",
                "ETUDE_BOOTSTRAP_LOG_URL",
                "ETUDE_GUARDIAN",
                "ETUDE_JOIN_TOKEN",
                "ETUDE_LOG_PATH",
                "RUNPOD_API_KEY",
                "CONTAINER_API_KEY",
                "ETUDE_PACKAGE_URL",
            }
        }
        with ExitStack() as scope:
            # Rental courier diagnostics belong to the bootstrap's captured console.
            log = (
                None
                if self._ephemeral and log_name == "courier.log"
                else scope.enter_context((session / log_name).open("wb"))
            )
            self._children[session.name] = Popen(
                [sys.executable, "-m", *args],
                cwd=session,
                env={
                    **environment,
                    **settings,
                    "PYTHONPATH": str(Path(__file__).resolve().parents[1]),
                },
                stdin=DEVNULL,
                stdout=log,
                stderr=STDOUT,
                # The independent watchdog owns the entire rental process group.
                start_new_session=not self._ephemeral,
            )

    def _place_source(self, session: Path, work: Work) -> None:
        if work.archive is None:
            return
        digest = work.archive.sha256
        placed = session / "sources" / f"{digest}.tar"
        if placed.exists():
            return
        cached = self._sources / f"{digest}.tar"
        if not cached.exists():
            body = get_machine_source(self._signer, self._name, digest, seconds=_SOURCE_SECONDS)
            self._sources.mkdir(parents=True, exist_ok=True)
            write_bytes(cached, body)
        placed.parent.mkdir(exist_ok=True)
        write_bytes(placed, cached.read_bytes())


def _ended(session: Path) -> datetime | None:
    try:
        text = (session / "ended").read_text().strip()
    except FileNotFoundError:
        return None
    return datetime.fromisoformat(text) if text else None


def _pid(session: Path, name: str) -> int | None:
    try:
        text = (session / name).read_text().strip()
    except FileNotFoundError:
        return None
    return (int(text) or None) if text.isascii() and text.isdecimal() else None


def _running(pid: int | None) -> bool:
    if pid is None:
        return False
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        pass
    # On Linux a zombie can answer kill(0) even after a restarted host has lost its Popen.
    try:
        return Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()[0] != "Z"
    except (OSError, IndexError):
        return True


def _shutdown_allowance(stopped_at: float, *, ephemeral: bool) -> float:
    allowance = stopped_at + _SHUTDOWN_SECONDS - time.monotonic()
    deadline = os.environ.get("ETUDE_DEADLINE")
    if ephemeral and deadline:
        allowance = min(
            allowance, (datetime.fromisoformat(deadline) - datetime.now(UTC)).total_seconds()
        )
    return allowance


def join_machine(
    *,
    name: str | None = None,
    labels: tuple[str, ...] = (),
    token: str | None = None,
    ephemeral: bool = False,
) -> None:
    """Send heartbeats on the main thread and bound the final write on a clean stop."""
    join_token = os.environ.pop("ETUDE_JOIN_TOKEN", None)
    with limit_time(startup_timeout() if ephemeral else None):
        signer, local_name, joined = _join_credentials(
            name, token if token is not None else join_token, ephemeral=ephemeral
        )
    hardware = _probe_hardware()
    total_memory_mb = hardware.memory_gb * 1024.0 if hardware.memory_gb is not None else None
    heartbeat = MachineHeartbeat(labels=labels, hardware=hardware)
    host = _Host(
        signer,
        local_name,
        Path(os.environ.get("ETUDE_HOME", "/run/etude")).expanduser()
        if ephemeral
        else home() / "machine",
        ephemeral=ephemeral,
    )
    closed = False
    stopped_at: float | None = None

    def send(update: MachineHeartbeat, *, report_failure: bool) -> bool:
        nonlocal closed
        try:
            response = host.heartbeat(update)
        except ValidationError:
            print("Etude Server: invalid heartbeat reply", file=sys.stderr, flush=True)
            return False
        except OSError as error:
            if ephemeral and isinstance(error, KeyRefused) and error.permanent:
                closed = True
                return False
            if report_failure:
                if joined and not ephemeral and isinstance(error, KeyRefused):
                    # The generic hint names ETUDE_SERVER_KEY, which a joined host does not read.
                    detail = (
                        f"refused the machine key for {local_name} (HTTP 401). "
                        "Rejoin with a fresh --token from etude server token create"
                    )
                else:
                    detail = sanitize(" ".join(str(error).splitlines()))
                print("Etude Server: " + detail, file=sys.stderr, flush=True)
            return False
        if stopped_at is None:
            host.apply(response)
        closed = ephemeral and not (response.sessions or response.unchanged)
        return True

    with ExitStack() as scope:
        wake, notify = socket.socketpair()
        scope.enter_context(wake)
        scope.enter_context(notify)

        def stop(signum: int, frame: FrameType | None) -> None:
            nonlocal stopped_at
            if stopped_at is None:
                stopped_at = time.monotonic()
                notify.send(b"\0")

        for sig in (signal.SIGINT, signal.SIGTERM):
            previous = signal.signal(sig, stop)
            scope.callback(signal.signal, sig, previous)
        backoff = 1
        printed_link = False
        cached_telemetry: Telemetry | None = None
        last_telemetry_at: float | None = None
        while stopped_at is None:
            now_mono = time.monotonic()
            if last_telemetry_at is None or now_mono - last_telemetry_at >= _TELEMETRY_SECONDS:
                cached_telemetry = _sample_telemetry(total_memory_mb=total_memory_mb)
                last_telemetry_at = now_mono
            current = heartbeat.model_copy(update={"telemetry": cached_telemetry})
            if send(current, report_failure=backoff == 1):
                if not printed_link:
                    print(f"server: {signer.origin}/machines", flush=True)
                    printed_link = True
                delay = _JOINED_HEARTBEAT_SECONDS if joined else _HEARTBEAT_SECONDS
                backoff = 1
            else:
                delay = backoff
                backoff = min(backoff * 2, _HEARTBEAT_SECONDS)
            if closed:
                # An ordinary final reply arrives after the courier has finished.
                # Revocation can instead happen while a local child still runs.
                allowance = _shutdown_allowance(time.monotonic(), ephemeral=ephemeral)
                if ephemeral and allowance > 0:
                    with limit_time(allowance):
                        host.drain()
                return
            select([wake], [], [], delay)

        # An in-flight heartbeat counts toward the clean-stop allowance.
        allowance = _shutdown_allowance(stopped_at, ephemeral=ephemeral)
        if allowance > 0:
            with limit_time(allowance):
                if ephemeral:
                    host.drain()
                with suppress(TimeoutError):
                    remaining()
                    send(heartbeat.model_copy(update={"ended": True}), report_failure=backoff == 1)
