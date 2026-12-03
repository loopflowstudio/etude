"""Etude Server push protocol: grants, evidence keys and request bodies."""

from __future__ import annotations

import base64
import hmac
import os
import re
import time
from collections.abc import Iterator
from contextlib import contextmanager
from decimal import Decimal
from http.client import HTTPConnection, HTTPResponse, HTTPSConnection
from pathlib import Path
from tempfile import NamedTemporaryFile
from typing import Annotated, Literal, Self, TextIO
from urllib.parse import quote, unquote, urlsplit

from pydantic import AfterValidator, AwareDatetime, Field, model_validator

from etude.block_file import NAME
from etude.cache import Content
from etude.carriage import within
from etude.deadline import remaining
from etude.errors import EtudeError, LauncherError
from etude.identity import SAFE_NAME
from etude.records import Cause, Outcome, RunUid, Tally
from etude.spec import Record, Until

MAX_OBSERVATION_BYTES = 8 * 1024 * 1024
MAX_FILE_BYTES = 32 * 1024 * 1024
# A block request carries its index as JSON text, which escaping can enlarge.
MAX_BLOCK_REQUEST_BYTES = 2 * MAX_FILE_BYTES
MAX_MACHINE_REQUEST_BYTES = 64 * 1024
_WRITER_RECORD = re.compile(r"metrics/[0-9a-f]{12}\.json")
_BLOCK = r"blocks/[0-9]{20}\.[0-9a-f]+/"
_EVAL_INDEX = re.compile(_BLOCK + r"block\.json")
_EVAL_OBJECT = re.compile(_BLOCK + r"(?:[A-Za-z0-9_]+\.parquet|blobs\.zip)")
_ARTIFACT = re.compile(r"artifacts/[0-9a-f]{64}\.json")


def member_folder(name: str) -> bool:
    parts = name.split("/")
    return len(parts) <= 2 and all(
        SAFE_NAME.fullmatch(part) and part not in {"out", "artifacts"} for part in parts
    )


def evaluation_file(key: str) -> bool:
    return key in ("run.json", "outcome.json", "tournament.json", "environment.json") or bool(
        _WRITER_RECORD.fullmatch(key) or _EVAL_INDEX.fullmatch(key)
    )


def evaluation_object(key: str) -> bool:
    return bool(_EVAL_OBJECT.fullmatch(key))


def run_file(key: str) -> bool:
    """Portable evidence relative to a run root."""
    return evaluation_file(key) or bool(
        NAME.fullmatch(key)
        or _ARTIFACT.fullmatch(key)
        or re.fullmatch(r"checkpoints/[^./][^/]*\.json", key)
    )


def split_run_key(key: str, *, object_key: bool = False) -> tuple[str, str]:
    """Split a group-relative key. The receiver checks membership against the root declaration."""
    root_file = evaluation_object if object_key else run_file
    member_file = evaluation_object if object_key else evaluation_file
    if root_file(key):
        return "", key
    parts = key.split("/")
    for count in (1, 2):
        folder, name = "/".join(parts[:count]), "/".join(parts[count:])
        if member_folder(folder) and member_file(name):
            return folder, name
    raise ValueError("invalid server evidence key")


def loopback(origin: str) -> bool:
    return urlsplit(origin).hostname in ("localhost", "127.0.0.1", "::1")


def _origin(value: str) -> str:
    url = urlsplit(value)
    if (
        any(c.isspace() for c in value)
        or url.port == 0
        or not url.hostname
        or url.username is not None
        or url.password is not None
        or url.query
        or url.fragment
        or url.path not in ("", "/")
        or not (url.scheme == "https" or loopback(value) and url.scheme == "http")
    ):
        raise ValueError("server URL must be an HTTPS origin or loopback HTTP origin")
    return value.rstrip("/")


ServerOrigin = Annotated[str, AfterValidator(_origin)]


@contextmanager
def send_push(
    method: Literal["POST", "PUT"],
    *,
    origin: str,
    route: str,
    token: str,
    body: bytes,
    headers: dict[str, str],
) -> Iterator[HTTPResponse]:
    """Exchange one signed request at a validated origin without following redirects."""
    url = urlsplit(origin)
    assert url.hostname is not None
    connection = HTTPSConnection if url.scheme == "https" else HTTPConnection
    client = connection(url.hostname, url.port, timeout=remaining())
    try:
        client.request(method, route, body, {**headers, "Authorization": "Bearer " + token})
        with client.getresponse() as response:
            yield response
    finally:
        client.close()


def validate_storage_root(value: str) -> str:
    scheme, _, location = value.partition("://")
    if scheme in ("s3", "r2"):
        # Bucket locators carry literal object keys, including URL punctuation.
        bucket, _, key = location.partition("/")
        if re.fullmatch(r"[a-z0-9][a-z0-9.\-]*", bucket) and within(key):
            return value
    if scheme == "file":
        url = urlsplit(value)
        path = unquote(url.path)
        if (
            not (url.netloc or url.query or url.fragment)
            and path.startswith("/")
            and within(path[1:])
        ):
            return value
    raise ValueError("invalid server storage root")


StorageRoot = Annotated[str, AfterValidator(validate_storage_root)]


def _sign(grant: Record, secret: bytes, domain: bytes = b"") -> str:
    payload = base64.urlsafe_b64encode(grant.model_dump_json().encode())
    return payload.decode() + "." + hmac.digest(secret, domain + payload, "sha256").hex()


def _verify[T: Record](model: type[T], token: str, secret: bytes, domain: bytes = b"") -> T:
    try:
        payload, signature = token.split(".")
        expected = hmac.digest(secret, domain + payload.encode("ascii"), "sha256").hex()
        if not signature.isascii() or not hmac.compare_digest(expected, signature):
            raise ValueError
        return model.model_validate_json(base64.urlsafe_b64decode(payload))
    except ValueError:
        raise EtudeError("invalid_server_grant", 401) from None


def _check_grant(expires: int, granted_origin: str, origin: str | None) -> None:
    if expires <= time.time() or origin is not None and granted_origin != origin.rstrip("/"):
        raise EtudeError("server_grant_refused", 403)


class ServerGrant(Record):
    v: Literal[1] = 1
    origin: ServerOrigin
    run: str
    run_uid: RunUid
    attempt: str
    attempt_number: int | None = Field(
        default=None, ge=1, le=2**63 - 1, exclude_if=lambda number: number is None
    )
    exp: int
    storage_root: StorageRoot | None = None

    @property
    def experiment(self) -> str:
        """Experiment inferred from the address before its run record arrives."""
        return self.run.partition("/")[0].partition("@")[0]

    def sign(self, secret: bytes) -> str:
        return _sign(self, secret)

    @classmethod
    def verify(cls, token: str, secret: bytes, origin: str | None) -> ServerGrant:
        grant = _verify(cls, token, secret)
        _check_grant(grant.exp, grant.origin, origin)
        if (
            grant.storage_root
            and grant.storage_root.startswith("file://")
            and not loopback(grant.origin)
        ):
            raise EtudeError("server_file_root_refused", 403)
        return grant


_MACHINE_DOMAIN = b"machine\0"
_MachineText = Annotated[str, Field(min_length=1, pattern=r"^[^\x00-\x1f\x7f]+$")]
_MachineId = Annotated[str, Field(min_length=1, max_length=255, pattern=r"^[^/\x00-\x1f\x7f]+$")]
_Gigabytes = Annotated[float, Field(gt=0, allow_inf_nan=False)]


class MachineGrant(Record):
    v: Literal[1] = 1
    scope: Literal["machine"] = "machine"
    origin: ServerOrigin
    machine_id: _MachineId
    exp: int

    def sign(self, secret: bytes) -> str:
        return _sign(self, secret, _MACHINE_DOMAIN)

    @classmethod
    def verify(cls, token: str, secret: bytes, origin: str | None, machine_id: str) -> MachineGrant:
        grant = _verify(cls, token, secret, _MACHINE_DOMAIN)
        _check_grant(grant.exp, grant.origin, origin)
        if grant.machine_id != machine_id:
            raise EtudeError("server_grant_refused", 403)
        return grant


class MachineGPU(Record):
    name: _MachineText
    count: int = Field(default=1, ge=1)
    memory_gb: _Gigabytes | None = None


class MachineHardware(Record):
    cpus: int | None = Field(default=None, ge=1)
    memory_gb: _Gigabytes | None = None
    gpus: tuple[MachineGPU, ...] = ()
    accelerator: Literal["cuda", "metal", "cpu"] | None = None
    platform: _MachineText | None = None
    arch: _MachineText | None = None


class MachineActiveRun(Record):
    run_uid: RunUid
    attempt_id: _MachineText | None = None


class MachineAnnouncement(Record):
    name: _MachineText = Field(max_length=255)
    provider: _MachineText = "self-hosted"
    pool: _MachineText | None = None
    labels: tuple[_MachineText, ...] = ()
    hardware: MachineHardware
    ephemeral: bool = False
    hourly_rate: Decimal | None = Field(default=None, ge=0, max_digits=10, decimal_places=4)
    state: Literal["online", "draining", "offline"] = "online"
    active_runs: tuple[MachineActiveRun, ...] = ()


def configured_origin() -> str | None:
    origin = os.environ.get("ETUDE_SERVER_URL")
    try:
        return _origin(origin) if origin else None
    except ValueError:
        raise LauncherError(
            "ETUDE_SERVER_URL must be an HTTPS origin or loopback HTTP origin"
        ) from None


def run_path(uid: str) -> str:
    return "/runs/" + quote(uid, safe="")


def print_server(uid: str | None, *, origin: str | None, file: TextIO | None = None) -> None:
    if origin and uid:
        print(f"server: {origin}{run_path(uid)}", file=file, flush=True)


class ServerSigner(Record):
    origin: ServerOrigin
    secret: bytes = Field(repr=False, exclude=True)

    @classmethod
    def configured(cls) -> Self | None:
        origin = configured_origin()
        secret = os.environ.get("ETUDE_SERVER_SECRET")
        if origin and secret:
            return cls(origin=origin, secret=secret.encode())
        if origin or secret:
            raise LauncherError("set ETUDE_SERVER_URL and ETUDE_SERVER_SECRET together")
        return None

    def issue(
        self,
        *,
        run: str,
        run_uid: str,
        attempt: str,
        attempt_number: int | None = None,
        expires: int,
        context: AttemptContext,
        storage_root: StorageRoot | None,
    ) -> ServerGrantTarget:
        grant = ServerGrant(
            origin=self.origin,
            run=run,
            run_uid=run_uid,
            attempt=attempt,
            attempt_number=attempt_number,
            exp=expires,
            storage_root=storage_root,
        )
        return ServerGrantTarget(
            origin=self.origin,
            token=grant.sign(self.secret),
            context=context,
            storage_root=storage_root,
        )


class AttemptContext(Record):
    machine: str
    hardware: str | None
    max_attempts: int | None
    until: Until | None
    source: str | None
    config: str | None


class ConsoleObservation(Record):
    position: int = Field(ge=0, le=2**63 - 1)
    body: str
    gaps: bool
    complete: bool


class BlockObject(Content):
    """An evaluation object at the signed storage root."""

    key: str
    size_bytes: int = Field(ge=1, le=2**63 - 1)
    modified_at: AwareDatetime


class SealedBlock(Record):
    """A sealed evaluation block: its `block.json` and every object it names, committed together."""

    key: str
    sha256: str
    modified_at: AwareDatetime
    body: str = Field(max_length=MAX_FILE_BYTES)
    objects: tuple[BlockObject, ...]
    requires_tournament: bool = False


class AttemptObservation(Record):
    producer_seq: int = Field(ge=1, le=2**63 - 1)
    phase: Literal["setting_up", "running", "done"]
    started_at: AwareDatetime | None
    finished_at: AwareDatetime | None
    outcome: Outcome | None
    cause: Cause | None
    exit_code: int | None
    clocks: dict[str, float]
    tally: Tally | None
    context: AttemptContext
    console: ConsoleObservation | None
    progress_idle_seconds: float | None = Field(default=None, ge=0, le=2**31 - 1)

    @model_validator(mode="after")
    def _check_phase(self) -> Self:
        done = self.phase == "done"
        if (self.finished_at is not None) != done or (self.outcome is not None) != done:
            raise ValueError("a finished attempt needs both its time and its outcome")
        if self.phase == "running" and self.started_at is None:
            raise ValueError("a running attempt needs its claim time")
        if self.console and self.console.complete and not done:
            raise ValueError("an active attempt cannot close its console")
        return self


class ServerGrantTarget(Record):
    origin: ServerOrigin
    token: str = Field(repr=False)
    context: AttemptContext
    storage_root: StorageRoot | None = None

    def place(self, session: Path, attempt: str) -> None:
        folder = session / ".server"
        folder.mkdir(mode=0o700, exist_ok=True)
        # NamedTemporaryFile creates the grant with mode 0600 before writing any bytes.
        with NamedTemporaryFile(dir=folder, delete=False) as staged:
            staged.write(self.model_dump_json().encode())
        Path(staged.name).replace(folder / (attempt + ".json"))
