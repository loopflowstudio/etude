"""Optional SSH controller: command transport, frozen inputs and a standing loop.

SSH streams ordinary CLI commands. Python submissions and file transfers use
a small wire envelope. Provider/storage keys stay in the
controller's environment. The local setting never opens the launcher database.
"""

from __future__ import annotations

import base64
import hashlib
import math
import os
import re
import shlex
import subprocess
import sys
import tempfile
import time
from collections.abc import Callable, Iterator, Sequence
from contextlib import closing, contextmanager
from datetime import UTC, datetime, timedelta
from functools import cache
from pathlib import Path
from typing import Annotated, Any, Literal, NoReturn

from pydantic import Field, RootModel, TypeAdapter, field_validator

from etude.deadline import limit_time, remaining
from etude.errors import LauncherError, explain, sanitize
from etude.home import CONTROLLER_FILE, home
from etude.launch.database import launcher_file, open_home
from etude.launch.errors import LaunchError, SchemaAdvanced
from etude.launch.logs import ConsoleTail
from etude.launch.openssh import ssh_command
from etude.launch.provisioner.providers.package import program_archive
from etude.launch.records import (
    ExperimentLimit,
    Launch,
    LogSnapshot,
    MachineStatus,
    Quote,
    RunObservation,
    Standing,
    Status,
    Storage,
)
from etude.launch.scheduler.loop import Pacer, Scheduler
from etude.launch.source import freeze, retain, source_archive, stored
from etude.launch.ssh import (
    _MISSING,
    EncodedOutput,
    boot_script,
    login_shell,
    remote_python,
)
from etude.launch.storage.files import write
from etude.launch.usage import Usage
from etude.observations import ServerOrigin, configured_origin
from etude.records import RunRecord
from etude.spec import Job, Record, RunRequest, expand_runs
from etude.view_link import local_origin


class Source(Record):
    repo: str
    commit: str
    sha256: str
    body: str

    @classmethod
    def read(cls, repo: str, commit: str) -> Source:
        body = source_archive(repo, commit)
        return cls(
            repo=repo,
            commit=commit,
            sha256=hashlib.sha256(body).hexdigest(),
            body=base64.b64encode(body).decode(),
        )

    @field_validator("commit")
    @classmethod
    def _valid_commit(cls, value: str) -> str:
        if not re.fullmatch(r"[A-Za-z0-9._-]+", value) or value in (".", ".."):
            raise ValueError(f"invalid source commit {value!r}")
        return value


class LaunchInput(Record):
    runs: tuple[RunRequest, ...]
    pool: str | None
    rent: str | None = None
    sources: tuple[Source, ...] = ()
    queued: bool = False
    launch: str | None = None

    def retain_sources(self) -> None:
        for source in self.sources:
            body = base64.b64decode(source.body, validate=True)
            if hashlib.sha256(body).hexdigest() != source.sha256:
                raise LauncherError("source archive digest mismatch")
            retain(source.repo, source.commit, body)


class FetchRequest(Record):
    run: str
    name: str
    destination: Path


# Server operations, one record per shape of request. No credentials or
# provider authority cross this wire; both ends run the same program.


class SubmissionRequest(Record):
    operation: Literal["launch", "prepare_launch", "quote", "missing_sources"]
    submission: LaunchInput
    refresh: bool = True  # a quote may use only retained machine state


class FailLaunchRequest(Record):
    operation: Literal["fail_launch"] = "fail_launch"
    launch: str
    message: str


class OutputRequest(Record):
    operation: Literal["fetch"] = "fetch"
    run: str
    output: str  # the output's name below the run's output directory


class RunOperation(Record):
    operation: Literal["record", "status", "read", "cancel"]
    run: str


class ServerURLRequest(Record):
    operation: Literal["server_url"] = "server_url"


class StandingRequest(Record):
    operation: Literal["standing"] = "standing"
    experiment: str | None = None
    job: str | None = None


class RunObservationRequest(Record):
    operation: Literal["observe_runs"] = "observe_runs"
    experiment: str
    positions: dict[str, dict[str, int]] | None
    refresh: bool


class StorageRequest(Record):
    operation: Literal["storage"] = "storage"
    name: str

    def read(self) -> Storage | None:
        if address := selected():
            return TypeAdapter(Storage | None).validate_json(PythonClient(address)._request(self))
        return self.read_local()

    def read_local(self) -> Storage | None:
        root = home()
        if not launcher_file(root).is_file():
            return None
        with closing(open_home(root)) as store:
            return store.find_storage(self.name)


class LimitsRequest(Record):
    operation: Literal["limits"] = "limits"
    experiment: str | None = None
    for_default_target: bool = False

    def read(self) -> tuple[ExperimentLimit, ...]:
        if address := selected():
            return TypeAdapter(tuple[ExperimentLimit, ...]).validate_json(
                PythonClient(address)._request(self)
            )
        return self.read_local()

    def read_local(self) -> tuple[ExperimentLimit, ...]:
        with retained_scheduler() as scheduler:
            if scheduler is None:
                return ()
            if self.for_default_target and scheduler.default_target().rent is None:
                return ()
            if self.experiment is None:
                return scheduler.limits()
            limit = scheduler.limit(self.experiment)
            return (limit,) if limit is not None else ()


def read_limit(experiment: str, *, for_default_target: bool = False) -> ExperimentLimit | None:
    """For a declaration using the default target, only a rentable target needs a ceiling."""
    limits = LimitsRequest(experiment=experiment, for_default_target=for_default_target).read()
    return limits[0] if limits else None


class ObservationRequest(Record):
    operation: Literal["observation"] = "observation"
    consoles: tuple[str, ...]


class LauncherObservation(Record):
    runs: tuple[Standing, ...] = ()
    limits: tuple[ExperimentLimit, ...] = ()
    machines: tuple[MachineStatus, ...] | None = None
    last_loop: datetime | None = None
    consoles: dict[str, ConsoleTail] = Field(default_factory=dict)

    @classmethod
    def read(cls, consoles: tuple[str, ...], *, machines: bool = False) -> LauncherObservation:
        with retained_scheduler() as scheduler:
            if scheduler is None:
                return cls()
            runs = scheduler.standing()
            requested = set(consoles)
            return cls(
                runs=runs,
                limits=scheduler.limits(standing=runs),
                machines=scheduler.machine_statuses() if machines else None,
                last_loop=last_loop(),
                consoles={
                    item.record.id: ConsoleTail.from_snapshot(
                        scheduler.logs(run=item.record.id), item.status
                    )
                    for item in runs
                    if item.record.id in requested
                },
            )


@contextmanager
def retained_scheduler() -> Iterator[Scheduler | None]:
    """Open this machine's existing records without configuring providers or pools."""
    if not launcher_file(home()).exists():
        yield None
        return
    store = open_home(home())
    try:
        with store.reading():
            yield Scheduler(store, {})
    finally:
        store.close()


class WaitRequest(Record):
    operation: Literal["wait"] = "wait"
    runs: tuple[str, ...]
    every: float | None = None
    timeout: float | None = None


class EvidenceRequest(Record):
    operation: Literal["usage"] = "usage"
    run: str | None = None
    machine: str | None = None


class LogsRequest(Record):
    operation: Literal["logs"] = "logs"
    run: str | None = None
    machine: str | None = None
    refresh: bool = False
    timeout: float | None = None


type Request = Annotated[
    SubmissionRequest
    | FailLaunchRequest
    | OutputRequest
    | RunOperation
    | StandingRequest
    | ServerURLRequest
    | RunObservationRequest
    | StorageRequest
    | LimitsRequest
    | ObservationRequest
    | WaitRequest
    | EvidenceRequest
    | LogsRequest,
    Field(discriminator="operation"),
]
_REQUEST: TypeAdapter[Request] = TypeAdapter(Request)


type Response = (
    tuple[str, ...]
    | list[Status]
    | RunRecord
    | Status
    | LaunchInput
    | EncodedOutput
    | Usage
    | LogSnapshot
    | LauncherObservation
    | RunObservation
    | tuple[ExperimentLimit, ...]
    | tuple[RunRecord, ...]
    | tuple[Standing, ...]
    | Storage
    | None
    | Launch
    | Quote
    | None
    | str
)


class ControllerReply(RootModel[Response]):
    model_config = {"frozen": True}


def selected() -> str | None:
    if os.environ.get("ETUDE_CONTROLLER_LOCAL"):
        return None
    path = home() / CONTROLLER_FILE
    return path.read_text().strip() if path.exists() else None


def set_address(address: str, *, startup_seconds: float | None = None) -> None:
    if not address or address.startswith("-") or any(c.isspace() for c in address):
        raise LauncherError("controller needs an SSH address, such as user@host or an SSH alias")
    install(
        address, startup_seconds=startup_seconds
    )  # fails here, with a reason, if the machine cannot be a controller
    home().mkdir(parents=True, exist_ok=True, mode=0o700)
    write(home() / CONTROLLER_FILE, address)


def unset() -> None:
    (home() / CONTROLLER_FILE).unlink(missing_ok=True)


# The controller runs the client's own code, sent over SSH and kept by digest
# beside its database, installed with uv in its own environment. The two sides
# always use the same source and dependency lock.


@cache
def _program() -> tuple[str, bytes]:
    code = program_archive()
    return hashlib.sha256(code).hexdigest(), code


def _command(address: str, argv: Sequence[str]) -> list[str]:
    # A remote setting cannot forward again. No local environment/keys are serialized.
    root = '"${ETUDE_HOME:-$HOME/.etude}/programs/controller-' + _program()[0] + '"'
    run = root + "/.venv/bin/python -m etude"
    # The remote CLI resolves the full run address. Give it the reader's local
    # fallback when it will print a link, even if the controller has its own local view.
    fallback = local_origin() if argv and argv[0] in ("status", "continue") else None
    client_view = "ETUDE_CLIENT_VIEW_URL=" + shlex.quote(fallback or "")
    return ssh_command(
        address,
        login_shell(
            f"test -f {root}/ready || exit {_MISSING}; "
            f"ETUDE_CONTROLLER_LOCAL=1 {client_view} exec {run} {shlex.join(argv)}"
        ),
    )


def install(address: str, *, startup_seconds: float | None = None) -> None:
    """Send this client's code to the controller. Safe to repeat."""
    if startup_seconds is not None and (not math.isfinite(startup_seconds) or startup_seconds <= 0):
        raise ValueError("startup_seconds must be positive and finite, or None")
    allowance = remaining(startup_seconds)
    deadline = (
        (datetime.now(UTC) + timedelta(seconds=allowance)).isoformat()
        if allowance is not None
        else ""
    )
    try:
        done = subprocess.run(
            ssh_command(
                address,
                login_shell(
                    shlex.join(
                        [remote_python(), "-c", boot_script(), "--install-controller", deadline]
                    )
                ),
            ),
            input=_program()[1],
            capture_output=True,
            timeout=allowance,
        )
    except (OSError, subprocess.TimeoutExpired):
        raise LauncherError(f"controller {address!r} did not answer over SSH") from None
    if done.returncode:
        said = done.stderr.decode(errors="replace").strip().splitlines()
        detail = sanitize(said[-1]) if said else ""
        raise LauncherError(
            f"controller {address!r} could not take the program"
            + (f": {detail}" if detail else "")
            + f". It needs {remote_python()} and uv on its login shell's PATH and working SSH keys"
        )


def _ssh(address: str, argv: Sequence[str], **options: Any) -> subprocess.CompletedProcess[bytes]:
    """Run one command on the controller, sending the program first if it is not there.

    Exit status 97 means the command did not start, so running it again is safe.
    """
    options["timeout"] = remaining(options.get("timeout"))
    done = subprocess.run(_command(address, argv), **options)
    if done.returncode == _MISSING:
        install(address)
        if "timeout" in options:
            options["timeout"] = remaining(options["timeout"])
        done = subprocess.run(_command(address, argv), **options)
    return done


def server_url() -> str | None:
    if address := selected():
        reply = PythonClient(address)._request(ServerURLRequest())
        return TypeAdapter(ServerOrigin | None).validate_json(reply)
    return configured_origin()


def forward(address: str, argv: Sequence[str]) -> int:
    """Run the same CLI on the selected host, preserving its output and exit status."""
    return _ssh(address, argv).returncode


def _save_output(raw: EncodedOutput, request: FetchRequest) -> Path:
    content = base64.b64decode(raw.body, validate=True)
    if hashlib.sha256(content).hexdigest() != raw.sha256:
        raise LauncherError("fetched output digest mismatch")
    request.destination.mkdir(parents=True, exist_ok=True)
    target = request.destination / Path(request.name).name
    with tempfile.NamedTemporaryFile(dir=request.destination, delete=False) as temporary:
        temporary.write(content)
        partial = Path(temporary.name)
    partial.replace(target)
    return target


class PythonClient:
    """Python submissions and retained evidence over SSH.

    Each request is sent once. In particular a lost launch reply never resubmits.
    Explicit Scheduler instances continue to own only their local database.
    """

    def __init__(self, address: str) -> None:
        self.address = address

    def _request(self, request: Request) -> bytes:
        done = _ssh(
            self.address,
            ["--controller-request"],
            input=_REQUEST.dump_json(request),
            capture_output=True,
            **({"timeout": remaining(request.timeout)} if isinstance(request, LogsRequest) else {}),
        )
        if done.returncode:
            detail = sanitize(done.stderr.decode(errors="replace").strip())
            raise LauncherError(detail or "controller request failed; outcome unknown")
        return done.stdout

    def _prepare_sources(self, launch: Launch, submission: LaunchInput) -> LaunchInput:
        runs = tuple(freeze(run) for run in launch.addressed(submission.runs))
        prepared = submission.model_copy(update={"launch": launch.id, "runs": runs})
        missing = set(
            TypeAdapter(tuple[str, ...]).validate_json(
                self._request(SubmissionRequest(operation="missing_sources", submission=prepared))
            )
        )
        sources: dict[tuple[str, str], Source] = {}
        for run in runs:
            if run.id in missing and run.job.repo is not None:
                assert run.job.revision is not None  # frozen above
                key = (run.job.repo, run.job.revision)
                if key not in sources:
                    sources[key] = Source.read(*key)
        return prepared.model_copy(update={"sources": tuple(sources.values())})

    def _submit(self, submission: LaunchInput) -> tuple[str, ...]:
        launch = Launch.model_validate_json(
            self._request(SubmissionRequest(operation="prepare_launch", submission=submission))
        )
        ids = tuple(request.run for request in launch.requests)
        try:
            prepared = self._prepare_sources(launch, submission)
        except BaseException as error:
            message = explain(error)
            try:
                self._request(FailLaunchRequest(launch=launch.id, message=message))
            except Exception:
                message += "; controller evidence update unconfirmed"
            if not isinstance(error, Exception):
                raise
            raise LaunchError(launch.id, ids, message) from error
        try:
            return TypeAdapter(tuple[str, ...]).validate_json(
                self._request(SubmissionRequest(operation="launch", submission=prepared))
            )
        except Exception as error:
            # Once submitted, a lost reply can mean the runs were admitted.
            raise LaunchError(launch.id, ids, explain(error)) from error

    def queue(
        self,
        runs: RunRequest | Job | Sequence[RunRequest | Job],
        pool: str | None = None,
        *,
        rent: str | None = None,
    ) -> tuple[str, ...]:
        return self._submit(
            LaunchInput(runs=tuple(expand_runs(runs)), pool=pool, rent=rent, queued=True)
        )

    def launch(
        self,
        runs: RunRequest | Job | Sequence[RunRequest | Job],
        pool: str | None = None,
        *,
        rent: str | None = None,
    ) -> tuple[str, ...]:
        return self._submit(LaunchInput(runs=tuple(expand_runs(runs)), pool=pool, rent=rent))

    def quote(
        self,
        runs: Sequence[RunRequest],
        pool: str | None = None,
        *,
        rent: str | None = None,
        refresh: bool = True,
    ) -> Quote:
        submission = LaunchInput(runs=tuple(runs), pool=pool, rent=rent)
        return Quote.model_validate_json(
            self._request(
                SubmissionRequest(operation="quote", submission=submission, refresh=refresh)
            )
        )

    def standing(
        self, experiment: str | None = None, *, job: str | None = None
    ) -> tuple[Standing, ...]:
        return TypeAdapter(tuple[Standing, ...]).validate_json(
            self._request(StandingRequest(experiment=experiment, job=job))
        )

    def observe_runs(
        self, experiment: str, positions: dict[str, dict[str, int]] | None, *, refresh: bool
    ) -> RunObservation:
        return RunObservation.model_validate_json(
            self._request(
                RunObservationRequest(experiment=experiment, positions=positions, refresh=refresh)
            )
        )

    def observation(self, consoles: tuple[str, ...]) -> LauncherObservation:
        return LauncherObservation.model_validate_json(
            self._request(ObservationRequest(consoles=consoles))
        )

    def record(self, run: str) -> RunRecord:
        return RunRecord.model_validate_json(
            self._request(RunOperation(operation="record", run=run))
        )

    def status(self, run: str) -> Status:
        return Status.model_validate_json(self._request(RunOperation(operation="status", run=run)))

    def read(self, run: str) -> Status:
        return Status.model_validate_json(self._request(RunOperation(operation="read", run=run)))

    def wait(
        self, *runs: str, every: float | None = None, timeout: float | None = None
    ) -> list[Status]:
        return TypeAdapter(list[Status]).validate_json(
            self._request(WaitRequest(runs=runs, every=every, timeout=timeout))
        )

    def cancel(self, run: str) -> Status:
        return Status.model_validate_json(self._request(RunOperation(operation="cancel", run=run)))

    def logs(
        self,
        *,
        run: str | None = None,
        machine: str | None = None,
        refresh: bool = False,
        timeout: float | None = None,
    ) -> LogSnapshot:
        if timeout is not None and not refresh:
            raise ValueError("a log timeout bounds a refresh")
        if timeout is not None and timeout <= 0:
            raise ValueError("log timeout must be positive")
        request = LogsRequest(run=run, machine=machine, refresh=refresh, timeout=timeout)
        try:
            with limit_time(timeout):
                return LogSnapshot.model_validate_json(self._request(request))
        except (subprocess.TimeoutExpired, TimeoutError):
            raise LauncherError(
                "controller log retrieval time limit reached; evidence remains on the controller"
            ) from None

    def usage(self, *, run: str | None = None, machine: str | None = None) -> Usage:
        return Usage.model_validate_json(self._request(EvidenceRequest(run=run, machine=machine)))

    def fetch(self, run: str, name: str, destination: Path) -> Path:
        return _save_output(
            EncodedOutput.model_validate_json(self._request(OutputRequest(run=run, output=name))),
            FetchRequest(run=run, name=name, destination=destination),
        )


def receive(open_scheduler: Callable[[], Scheduler]) -> int:
    request = _REQUEST.validate_json(sys.stdin.buffer.read())
    response: Response
    if isinstance(request, ObservationRequest):
        response = LauncherObservation.read(request.consoles)
    elif isinstance(request, ServerURLRequest):
        response = configured_origin()
    elif isinstance(request, (LimitsRequest, StorageRequest)):
        response = request.read_local()
    else:
        response = _answer(open_scheduler(), request)
    print(ControllerReply(response).model_dump_json())
    return 0


def _answer(scheduler: Scheduler, request: Request) -> Response:
    response: Response
    match request:
        case SubmissionRequest(operation="prepare_launch", submission=submission):
            response = scheduler.prepare_launch(
                submission.runs, submission.pool, rent=submission.rent
            )
        case SubmissionRequest(operation="missing_sources", submission=submission):
            if submission.launch is not None:
                scheduler.renew_preparation(submission.launch)
            response = tuple(
                run.id
                for run in submission.runs
                if run.id is not None
                and run.job.repo is not None
                and run.job.revision is not None
                and not stored(run.job.repo, run.job.revision).is_file()
            )
        case SubmissionRequest(operation="launch", submission=submission):
            identity, runs = submission.launch, submission.runs
            if identity is None:
                launch = scheduler.prepare_launch(runs, submission.pool, rent=submission.rent)
                identity, runs = launch.id, launch.addressed(runs)
            response = scheduler.submit_launch(
                identity,
                runs,
                queued=submission.queued,
                retain_source=submission.retain_sources,
            )
        case SubmissionRequest(operation="quote", submission=submission, refresh=refresh):
            response = scheduler.quote(
                submission.runs,
                submission.pool,
                rent=submission.rent,
                refresh=refresh,
            )
        case FailLaunchRequest():
            scheduler.fail_launch(request.launch, request.message)
            response = "failed; no run admitted"
        case OutputRequest():
            with tempfile.TemporaryDirectory() as temporary:
                path = scheduler.fetch(request.run, request.output, Path(temporary))
                body = path.read_bytes()
                response = EncodedOutput(
                    body=base64.b64encode(body).decode(), sha256=hashlib.sha256(body).hexdigest()
                )
        case RunOperation(operation="record"):
            response = scheduler.record(request.run)
        case RunOperation(operation="status"):
            response = scheduler.status(request.run)
        case RunOperation(operation="cancel"):
            response = scheduler.cancel(request.run)
        case StandingRequest():
            response = scheduler.standing(request.experiment, job=request.job)
        case RunObservationRequest():
            response = scheduler.observe_runs(
                request.experiment, request.positions, refresh=request.refresh
            )
        case WaitRequest():
            response = scheduler.wait(*request.runs, every=request.every, timeout=request.timeout)
        case EvidenceRequest():
            response = scheduler.usage(run=request.run, machine=request.machine)
        case LogsRequest():
            response = scheduler.logs(
                run=request.run,
                machine=request.machine,
                refresh=request.refresh,
                timeout=request.timeout,
            )
        case RunOperation(operation="read"):
            response = scheduler.read(request.run)
        case _:
            raise LauncherError(f"unknown controller operation {request.operation!r}")
    return response


_CONTROLLER_IDLE_MAX = 4.0


def loop(scheduler: Scheduler, every: float | None = None) -> None:
    """Keep matching even when the queue empties; heartbeat means a completed tick.

    When a newer etude migrates the database, this loop replaces itself with that
    program's loop, so running rentals keep a controller through an upgrade.
    """
    pacer = Pacer(every, idle_max=_CONTROLLER_IDLE_MAX)
    while True:
        try:
            scheduler.tick()
        except SchemaAdvanced as error:
            _hand_over(error.program)
        write(home() / "server-heartbeat", datetime.now(UTC).isoformat())
        time.sleep(pacer.delay(scheduler._pace_snapshot() if every is None else None))


def _hand_over(program: str | None) -> NoReturn:
    if program is None:
        raise LauncherError(
            "database upgraded; restart etude controller run with the upgraded client"
        )
    python = Path(program) / ".venv" / "bin" / "python"
    if not python.is_file():
        raise LauncherError(
            "upgrade program unavailable; restart etude controller run with the upgraded client"
        )
    checked = subprocess.run(
        [
            str(python),
            "-c",
            "from pathlib import Path; from etude.launch.database import open_home; import sys; open_home(Path(sys.argv[1])).close()",
            str(home()),
        ],
        capture_output=True,
    )
    if checked.returncode:
        raise LauncherError(
            "installed program cannot open the upgraded database; restart etude controller run with a compatible client"
        )
    print(f"etude was upgraded; the loop continues in {python}", file=sys.stderr, flush=True)
    os.execv(str(python), [str(python), "-m", "etude", "controller", "run"])


def last_loop() -> datetime | None:
    """UTC timestamp written on this controller after a completed scheduler tick."""
    try:
        at = datetime.fromisoformat((home() / "server-heartbeat").read_text().strip())
        return at.astimezone(UTC) if at.tzinfo is not None else None
    except (ValueError, OSError):
        return None


def warning(scheduler: Scheduler) -> str | None:
    at = last_loop()
    recent = at is not None and 0 <= (datetime.now(UTC) - at).total_seconds() < 30
    if not recent and any(scheduler.read(run.id).phase == "queued" for run in scheduler.runs()):
        return "work is waiting; no controller loop has run recently (etude controller run)"
    return None


def show_freshness(scheduler: Scheduler | None = None) -> None:
    """Print when the controller loop last passed: how fresh the database's answers are."""
    at = last_loop()
    if at is not None:
        age = int((datetime.now(UTC) - at).total_seconds())
        said = f"{age} seconds ago" if 0 <= age < 120 else f"{at:%Y-%m-%d %H:%M} UTC"
    else:
        said = "never"
    print("last loop: " + said)
    if scheduler is not None and (problem := warning(scheduler)):
        print("warning: " + problem, file=sys.stderr)
