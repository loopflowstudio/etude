"""Etude Server push protocol: grants, evidence bodies and HTTP delivery.

An issuer signs grants for attempts, experiment declarations and machine
heartbeats with its HMAC key from `ETUDE_SERVER_KEY`. Only attempt grants
go to workers.
"""

from __future__ import annotations

import base64
import binascii
import hmac
import json
import os
import re
import socket
import ssl
import time
from collections.abc import Callable, Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import datetime
from functools import cache
from hashlib import sha256
from http.client import HTTPConnection, HTTPException, HTTPResponse, HTTPSConnection
from importlib.metadata import version
from math import ceil
from pathlib import Path
from tempfile import NamedTemporaryFile
from typing import Annotated, ClassVar, Literal, Self, TextIO
from urllib.parse import quote, urlsplit

from pydantic import AfterValidator, AwareDatetime, ConfigDict, Field, model_validator

from etude.block_file import NAME
from etude.deadline import call, limit_time, remaining
from etude.errors import EtudeError, LauncherError, sanitize
from etude.identity import SAFE_NAME
from etude.records import Cause, Digest, Outcome, RunUid, Tally
from etude.spec import Record, Until
from etude.tls import loopback

MAX_OBSERVATION_BYTES = 8 * 1024 * 1024
MAX_FILE_BYTES = 32 * 1024 * 1024
MAX_MACHINE_REQUEST_BYTES = 64 * 1024
# A heartbeat reply carries the open session's outbox: its work and attempt grants.
MAX_MACHINE_REPLY_BYTES = 32 * 1024 * 1024
MAX_LAUNCH_REQUEST_BYTES = 64 * 1024 * 1024
MAX_QUOTE_REQUEST_BYTES = 16 * 1024 * 1024
MACHINE_JOIN_ROUTE = "/api/machines/join"
CLIENT_VERSION_HEADER = "X-Etude-Client-Version"
CLIENT_UPGRADE_REQUIRED = "client_upgrade_required"
_WRITER_RECORD = re.compile(r"metrics/[0-9a-f]{12}\.json")
_BLOCK = r"blocks/[0-9]{20}\.[0-9a-f]+/"
_EVAL_INDEX = re.compile(_BLOCK + r"block\.json")
_EVAL_TABLE = re.compile(_BLOCK + r"[A-Za-z0-9_]+\.parquet")
_ARTIFACT = re.compile(r"artifacts/[0-9a-f]{64}\.json")


def describe_payload_limit(actual: int, limit: int) -> str:
    """Round the measured size up so one byte over the limit is visible."""
    unit, label = (1024 * 1024, "MiB") if limit >= 1024 * 1024 else (1024, "KiB")
    size = ceil(actual * 10 / unit) / 10
    return f"{size:.1f} {label} (limit {limit / unit:g} {label})"


@cache
def sdk_version() -> str:
    return version("etude-sdk")


def _check_machine_upgrade(status: int) -> None:
    if status == 426:
        raise EtudeError(CLIENT_UPGRADE_REQUIRED, 426, fix="upgrade etude-sdk on this machine")


def member_folder(name: str) -> bool:
    parts = name.split("/")
    return len(parts) <= 2 and all(
        SAFE_NAME.fullmatch(part) and part not in {"out", "artifacts"} for part in parts
    )


def evaluation_file(key: str) -> bool:
    return key in ("run.json", "outcome.json", "tournament.json", "environment.json") or bool(
        _WRITER_RECORD.fullmatch(key) or _EVAL_INDEX.fullmatch(key) or evaluation_table(key)
    )


def evaluation_table(key: str) -> bool:
    return bool(_EVAL_TABLE.fullmatch(key))


def run_file(key: str) -> bool:
    """Portable evidence relative to a run root."""
    return evaluation_file(key) or bool(
        NAME.fullmatch(key)
        or _ARTIFACT.fullmatch(key)
        or re.fullmatch(r"checkpoints/[^./][^/]*\.json", key)
    )


def split_run_key(key: str) -> tuple[str, str]:
    """Split a group-relative key. The receiver checks membership against the root declaration."""
    if run_file(key):
        return "", key
    parts = key.split("/")
    for count in (1, 2):
        folder, name = "/".join(parts[:count]), "/".join(parts[count:])
        if member_folder(folder) and evaluation_file(name):
            return folder, name
    raise ValueError("invalid server evidence key")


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


# A grant names its attempt's deadline; longer windows are reissued, never trusted.
MAX_GRANT_SECONDS = 30 * 24 * 3600
_PUSH_GRANT_SECONDS = 60
# Issuer and server clocks may disagree by this much about signed timestamps.
CLOCK_SKEW_SECONDS = 300
_KEY_PREFIX = "etudekey_"


def encode_base64url(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode()


def decode_base64url(text: str) -> bytes:
    if not re.fullmatch(r"[A-Za-z0-9_-]*", text):
        raise ValueError("expected unpadded base64url")
    try:
        return base64.urlsafe_b64decode(text + "=" * (-len(text) % 4))
    except binascii.Error:
        raise ValueError("expected unpadded base64url") from None


@dataclass(frozen=True)
class IssuerKey:
    """An issuer's 384-bit HMAC key, identified by a random public id."""

    kid: str
    secret: bytes = field(repr=False)

    def __post_init__(self) -> None:
        if not re.fullmatch(_KEY_PREFIX + r"[0-9a-f]{32}", self.kid) or len(self.secret) != 48:
            raise ValueError("expected the issuer key from etude server key create")

    @classmethod
    def generate(cls) -> IssuerKey:
        return cls(_KEY_PREFIX + os.urandom(16).hex(), os.urandom(48))

    @classmethod
    def parse(cls, text: str) -> IssuerKey:
        kid, _, secret = text.partition(":")
        try:
            return cls(kid, decode_base64url(secret))
        except ValueError:
            raise ValueError("expected the issuer key from etude server key create") from None

    def text(self) -> str:
        """The key as `ETUDE_SERVER_KEY` holds it."""
        return self.kid + ":" + encode_base64url(self.secret)

    def sign(self, message: bytes) -> bytes:
        return hmac.digest(self.secret, message, "sha384")


def _issuer_key_text(value: str) -> str:
    IssuerKey.parse(value)
    return value


class _Grant(Record):
    model_config = ConfigDict(extra="forbid", strict=True)
    _max_seconds: ClassVar[int]

    v: Literal[1]
    kid: str
    origin: ServerOrigin
    iat: int
    exp: int

    def sign(self, key: IssuerKey) -> str:
        if key.kid != self.kid:
            raise ValueError("the grant names a different issuer key")
        payload = encode_base64url(self.model_dump_json().encode())
        return payload + "." + encode_base64url(key.sign(payload.encode()))

    @classmethod
    def verify(
        cls, token: str, find_key: Callable[[str], IssuerKey | None], audience: str | None
    ) -> Self:
        """Check the signature, lifetime and audience. Unpinned servers accept only loopback.

        `find_key` returns an issuer key or None; its own failures propagate.
        Ingest checks revocation and ownership.
        """
        try:
            payload, signature = token.split(".")
            grant = cls.model_validate_json(decode_base64url(payload))
            key = find_key(grant.kid)
            if key is None or not hmac.compare_digest(
                key.sign(payload.encode()), decode_base64url(signature)
            ):
                raise ValueError
        except ValueError:
            raise EtudeError("invalid_server_grant", 401) from None
        now = time.time()
        if (
            grant.exp <= now
            or grant.iat > now + CLOCK_SKEW_SECONDS
            or not 0 < grant.exp - grant.iat <= cls._max_seconds
            or (grant.origin != audience if audience else not loopback(grant.origin))
        ):
            raise EtudeError("server_grant_refused", 403)
        return grant


class AttemptGrant(_Grant):
    """Authority to send evidence for one run attempt."""

    _max_seconds = MAX_GRANT_SECONDS
    run: str
    run_uid: RunUid
    attempt: str
    attempt_number: int | None = Field(
        default=None, ge=1, le=2**63 - 1, exclude_if=lambda number: number is None
    )

    @property
    def experiment(self) -> str:
        """Experiment inferred from the address before its run record arrives."""
        return self.run.partition("/")[0].partition("@")[0]


class ExperimentGrant(_Grant):
    """Short-lived authority to deliver one exact experiment declaration."""

    _max_seconds = _PUSH_GRANT_SECONDS
    experiment: str = Field(pattern=SAFE_NAME.pattern)
    sha256: Digest


type ControlMethod = Literal["GET", "POST", "PUT", "DELETE"]

_ENCODED = r"(?:[A-Za-z0-9._~!$&'()*+,;=:@/-]|%[0-9A-F]{2})"


_KEY_REFUSAL_FIXES = {
    "server_key_role_refused": "this key's role does not allow it: a member key reads, launches "
    "and manages its own runs; an admin key also configures the server",
    "server_key_revoked": "ETUDE_SERVER_KEY was revoked: ask whoever runs Etude Server for a new key",
}


def _control_path(path: str) -> str:
    # The grant signs the exact request target, so a read's filters are part of what it allows.
    if not re.fullmatch(rf"/api/{_ENCODED}+(?:\?(?:{_ENCODED}|\?)*)?", path):
        raise ValueError("expected an encoded API path and query without a fragment")
    return path


class ControlGrant(_Grant):
    """Short-lived authority for one exact control-plane request."""

    _max_seconds = _PUSH_GRANT_SECONDS
    method: ControlMethod
    path: Annotated[str, AfterValidator(_control_path)]
    sha256: Digest


MachineText = Annotated[str, Field(min_length=1, pattern=r"^[^\x00-\x1f\x7f]+$")]
# A machine's name is its key and one URL path segment.
MachineName = Annotated[str, Field(min_length=1, max_length=255, pattern=r"^[^/\x00-\x1f\x7f]+$")]
_Gigabytes = Annotated[float, Field(gt=0, allow_inf_nan=False)]


class MachineGrant(_Grant):
    """Short-lived authority to send heartbeats for one machine."""

    _max_seconds = _PUSH_GRANT_SECONDS
    name: MachineName


class MachineJoinRequest(Record):
    """The host's proposed name and whether it is joining for a single rental."""

    model_config = ConfigDict(extra="forbid", strict=True, hide_input_in_errors=True)

    name: MachineName
    ephemeral: bool = Field(default=False, exclude_if=lambda ephemeral: not ephemeral)


class MachineCredential(Record):
    """The server's selected name and the key it issued for that name."""

    model_config = ConfigDict(extra="forbid", strict=True, hide_input_in_errors=True)

    name: MachineName
    key: Annotated[str, AfterValidator(_issuer_key_text)] = Field(repr=False)


class MachineGPU(Record):
    name: MachineText
    count: int = Field(default=1, ge=1)
    memory_gb: _Gigabytes | None = None


class MachineHardware(Record):
    cpus: int | None = Field(default=None, ge=1)
    memory_gb: _Gigabytes | None = None
    gpus: tuple[MachineGPU, ...] = ()
    accelerator: Literal["cuda", "metal", "cpu"] | None = None
    platform: MachineText | None = None
    arch: MachineText | None = None


class Telemetry(Record):
    """Point-in-time host utilization sent on outbound machine heartbeats and attempt updates."""

    cpu_load_1m: float | None = Field(default=None, ge=0, allow_inf_nan=False)
    memory_used_mb: float | None = Field(default=None, ge=0, allow_inf_nan=False)
    memory_total_mb: float | None = Field(default=None, ge=0, allow_inf_nan=False)
    gpu_util_percent: float | None = Field(default=None, ge=0, le=100, allow_inf_nan=False)
    gpu_memory_used_mb: float | None = Field(default=None, ge=0, allow_inf_nan=False)
    gpu_memory_total_mb: float | None = Field(default=None, ge=0, allow_inf_nan=False)


class ExperimentCapture(Record):
    """Serialized declaration with the fields the issuer uses to order and sign it."""

    experiment: str = Field(pattern=SAFE_NAME.pattern)
    declared_at: AwareDatetime
    body: str = Field(repr=False, max_length=MAX_FILE_BYTES)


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


@dataclass(frozen=True)
class ServerSigner:
    origin: str
    key: IssuerKey

    @classmethod
    def configured(cls) -> Self | None:
        origin = configured_origin()
        text = os.environ.get("ETUDE_SERVER_KEY")
        if origin and text:
            try:
                return cls(origin, IssuerKey.parse(text))
            except ValueError as error:
                raise LauncherError(f"ETUDE_SERVER_KEY: {error}") from None
        if origin or text:
            raise LauncherError("set ETUDE_SERVER_URL and ETUDE_SERVER_KEY together")
        return None

    def control_grant(self, method: ControlMethod, path: str, body: bytes = b"") -> str:
        now = int(time.time())
        return ControlGrant(
            v=1,
            kid=self.key.kid,
            origin=self.origin,
            iat=now,
            exp=now + _PUSH_GRANT_SECONDS,
            method=method,
            path=path,
            sha256=sha256(body).hexdigest(),
        ).sign(self.key)

    def issue(
        self,
        *,
        run: str,
        run_uid: str,
        attempt: str,
        attempt_number: int | None = None,
        expires: int,
        context: AttemptContext,
    ) -> ServerGrantTarget:
        now = int(time.time())
        grant = AttemptGrant(
            v=1,
            kid=self.key.kid,
            origin=self.origin,
            iat=now,
            run=run,
            run_uid=run_uid,
            attempt=attempt,
            attempt_number=attempt_number,
            exp=min(expires, now + MAX_GRANT_SECONDS),
        )
        return ServerGrantTarget(
            origin=self.origin,
            token=grant.sign(self.key),
            context=context,
        )


class AttemptContext(Record):
    machine: str
    hardware: str | None
    max_attempts: int | None
    until: Until | None
    source: str | None
    config: str | None


class ConsoleObservation(Record):
    position: int = Field(ge=0, le=2**63 - 1)  # raw file bytes, for the ingest fence
    body: str
    gaps: bool
    complete: bool
    text_offset: int = Field(default=0, ge=0, le=2**63 - 1)  # sanitized characters before body


class AttemptStatus(Record):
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
    telemetry: Telemetry | None = None


class AttemptExit(AttemptStatus):
    """A settled execution, with an optional retained console tail."""

    phase: Literal["done"] = "done"
    finished_at: AwareDatetime
    outcome: Outcome


class AttemptObservation(AttemptStatus):
    producer_seq: int = Field(ge=1, le=2**63 - 1)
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

    def place(self, session: Path, attempt: str) -> None:
        folder = session / ".server"
        folder.mkdir(mode=0o700, exist_ok=True)
        # NamedTemporaryFile creates the grant with mode 0600 before writing any bytes.
        with NamedTemporaryFile(dir=folder, delete=False) as staged:
            staged.write(self.model_dump_json().encode())
        Path(staged.name).replace(folder / (attempt + ".json"))


class EvidencePending(ValueError):
    """The server needs more evidence before it can accept this delivery."""


class SupersededAttempt(Exception):
    """The server has accepted a newer attempt for this run."""


class EvidenceRefused(Exception):
    """The server refused evidence, possibly for the lifetime of this publisher."""

    def __init__(self, message: str, *, permanent: bool = False) -> None:
        super().__init__(message)
        self.permanent = permanent


class KeyRefused(OSError):
    """The issuer is unknown, revoked or past its rental deadline."""

    def __init__(self, message: str, *, permanent: bool = False) -> None:
        super().__init__(message)
        self.permanent = permanent


def post_file(
    target: ServerGrantTarget,
    key: str,
    body: bytes,
    modified: datetime,
    *,
    seconds: float | None = 5,
) -> None:
    _send(
        "POST",
        target.origin,
        target.token,
        "/api/files",
        body,
        headers={
            "Content-Type": "application/octet-stream",
            "X-Etude-Key": key,
            "X-Etude-Sha256": sha256(body).hexdigest(),
            "X-Etude-Modified-At": modified.isoformat(),
        },
        seconds=seconds,
    )


def post_observation(
    target: ServerGrantTarget, observation: AttemptObservation, *, seconds: float | None = 5
) -> None:
    _send(
        "POST",
        target.origin,
        target.token,
        "/api/attempts",
        observation.model_dump_json().encode(),
        seconds=seconds,
    )


def post_experiment(
    signer: ServerSigner, capture: ExperimentCapture, *, seconds: float | None
) -> None:
    """Sign and send the declaration while the issuer holds the key."""
    data = capture.body.encode()
    if len(data) > MAX_FILE_BYTES:
        raise ValueError(
            f"experiment declaration is {describe_payload_limit(len(data), MAX_FILE_BYTES)}"
        )
    now = int(time.time())
    grant = ExperimentGrant(
        v=1,
        kid=signer.key.kid,
        origin=signer.origin,
        iat=now,
        exp=now + _PUSH_GRANT_SECONDS,
        experiment=capture.experiment,
        sha256=sha256(data).hexdigest(),
    )
    _send("POST", grant.origin, grant.sign(signer.key), "/api/experiments", data, seconds=seconds)


def _machine_grant(signer: ServerSigner, name: str) -> str:
    now = int(time.time())
    try:
        grant = MachineGrant(
            v=1,
            kid=signer.key.kid,
            origin=signer.origin,
            name=name,
            iat=now,
            exp=now + _PUSH_GRANT_SECONDS,
        )
    except ValueError:
        raise LauncherError(
            "machine name must be 1-255 characters without '/' or controls"
        ) from None
    return grant.sign(signer.key)


def _machine_route(name: str) -> str:
    return "/api/machines/" + quote(name, safe="")


def put_heartbeat(signer: ServerSigner, name: str, body: bytes, *, seconds: float | None) -> bytes:
    """Send one serialized heartbeat with a fresh grant and return the server's reply body."""
    if len(body) > MAX_MACHINE_REQUEST_BYTES:
        raise LauncherError(
            f"machine heartbeat is {describe_payload_limit(len(body), MAX_MACHINE_REQUEST_BYTES)}"
        )
    token = _machine_grant(signer, name)
    return _send("PUT", signer.origin, token, _machine_route(name), body, seconds=seconds)


def get_machine_source(
    signer: ServerSigner, name: str, digest: str, *, seconds: float | None
) -> bytes:
    """Read the source archive an open attempt on this machine runs, verified by its digest."""
    route = f"{_machine_route(name)}/sources/{digest}"
    token = _machine_grant(signer, name)

    def exchange() -> bytes:
        with _response("GET", signer.origin, token, route, b"", {}) as response:
            _check_machine_upgrade(response.status)
            if response.status != 200:
                code = response.read(128).decode("ascii", errors="replace")
                raise OSError(
                    f"Etude Server refused source {digest} (HTTP {response.status}, {code})"
                )
            # Source bytes were admitted inside a launch, not as pushed evidence.
            body = response.read(MAX_LAUNCH_REQUEST_BYTES + 1)
        if len(body) > MAX_LAUNCH_REQUEST_BYTES:
            raise OSError(
                f"source archive {digest} is at least "
                f"{describe_payload_limit(len(body), MAX_LAUNCH_REQUEST_BYTES)}"
            )
        if sha256(body).hexdigest() != digest:
            raise OSError(f"source archive {digest} arrived with another digest")
        return body

    with limit_time(seconds):
        return call(exchange)


def post_machine_join(
    origin: str, token: str, request: MachineJoinRequest, *, seconds: float | None
) -> MachineCredential:
    """Exchange one bearer token without retrying or following redirects."""
    origin = _origin(origin)
    # Prevent malformed arguments from reaching header encoding or error diagnostics.
    if not token.isascii() or not token.isprintable() or " " in token:
        raise EtudeError("invalid_join_token", 401)
    with limit_time(seconds):
        return call(lambda: _join_exchange(origin, token, request))


def _join_exchange(origin: str, token: str, request: MachineJoinRequest) -> MachineCredential:
    with _response(
        "POST",
        origin,
        token,
        MACHINE_JOIN_ROUTE,
        request.model_dump_json().encode(),
        {"Content-Type": "application/json"},
    ) as response:
        _check_machine_upgrade(response.status)
        if response.status == 200:
            try:
                return MachineCredential.model_validate_json(response.read(4096), extra="ignore")
            except ValueError:
                raise LauncherError("Etude Server returned an invalid machine membership") from None
        if 500 <= response.status < 600:
            raise OSError(
                f"Etude Server could not accept the machine join (HTTP {response.status})"
            )
        code = response.read(128).decode("ascii", errors="replace")
        messages = {
            (401, "missing_join_token"): "pass a join token with --token",
            (401, "invalid_join_token"): "use a join token from etude server token create",
            (401, "join_token_expired"): "create a fresh join token",
            (401, "join_token_used"): "create a fresh join token",
            (403, "join_token_scope_refused"): "use --ephemeral only with a rental session token",
            (409, "pool_not_found"): "create a token for an existing pool",
            (409, "machine_name_in_use"): "join under another name",
        }
        if fix := messages.get((response.status, code)):
            raise EtudeError(code, response.status, fix=fix)
        raise LauncherError(f"Etude Server refused machine join (HTTP {response.status})")


def control_request(
    signer: ServerSigner,
    method: ControlMethod,
    path: str,
    *,
    body: Mapping[str, object] | Record | None = None,
    seconds: float | None = None,
) -> dict[str, object]:
    """Sign and send one JSON request within the caller's deadline."""
    origin = _origin(signer.origin)
    if isinstance(body, Record):
        data = body.model_dump_json().encode()
    elif body is not None:
        data = json.dumps(dict(body), allow_nan=False).encode()
    else:
        data = b""
    if method in ("GET", "DELETE") and data:
        raise ValueError(f"{method} takes no request body")
    if method != "GET" and "?" in path:
        raise ValueError("only reads take a query")
    limit = {
        "/api/launch": MAX_LAUNCH_REQUEST_BYTES,
        "/api/quote": MAX_QUOTE_REQUEST_BYTES,
    }.get(path)
    if limit is not None and len(data) > limit:
        action = path.removeprefix("/api/")
        raise EtudeError(
            "payload_too_large",
            413,
            detail=f"{action} request is {describe_payload_limit(len(data), limit)}",
        )
    token = signer.control_grant(method, path, data)

    def exchange() -> dict[str, object]:
        with _response(
            method, origin, token, path, data, {"Content-Type": "application/json"}
        ) as response:
            if response.status != 200:
                try:
                    error = json.loads(response.read(4096))
                except ValueError:
                    error = None
                code = error.get("code") if isinstance(error, dict) else None
                if not isinstance(code, str) or not re.fullmatch(r"[a-z][a-z0-9_]*", code):
                    code = "server_request_refused"
                message = error.get("message") if isinstance(error, dict) else None
                detail = " ".join(sanitize(message).split()) if isinstance(message, str) else None
                raise EtudeError(
                    code, response.status, detail=detail or None, fix=_KEY_REFUSAL_FIXES.get(code)
                )
            try:
                result = json.loads(response.read())
                if isinstance(result, dict):
                    return result
            except ValueError:
                pass
            raise LauncherError("Etude Server returned an invalid control-plane response")

    with limit_time(seconds):
        return call(exchange)


def _send(
    method: Literal["POST", "PUT"],
    origin: str,
    token: str,
    route: str,
    body: bytes,
    *,
    seconds: float | None,
    headers: dict[str, str] | None = None,
) -> bytes:
    content_headers = headers or {"Content-Type": "application/json"}
    # Even a peer that slowly drips bytes cannot hold up final delivery.
    with limit_time(seconds):
        return call(lambda: _exchange(method, origin, token, route, body, content_headers))


def _exchange(
    method: Literal["POST", "PUT"],
    origin: str,
    token: str,
    route: str,
    body: bytes,
    headers: dict[str, str],
) -> bytes:
    with _response(method, origin, token, route, body, headers) as response:
        if response.status == 200:
            reply = response.read(MAX_MACHINE_REPLY_BYTES + 1)
            if len(reply) > MAX_MACHINE_REPLY_BYTES:
                raise OSError(
                    "Etude Server reply is at least "
                    f"{describe_payload_limit(len(reply), MAX_MACHINE_REPLY_BYTES)}"
                )
            return reply
        if response.status == 401:
            refusal = response.read(128)
            if refusal == b"server_rental_expired":
                raise KeyRefused("Etude Server: the rental deadline passed", permanent=True)
            raise KeyRefused(
                f"Etude Server rejected the grant for {route} (HTTP 401). "
                "Check that ETUDE_SERVER_KEY names an active issuer key.",
                permanent=refusal == b"server_key_revoked",
            )
        if method == "PUT":
            _check_machine_upgrade(response.status)
            if response.status == 403:
                code = response.read(128).decode("ascii", errors="replace")
                if code == "server_machine_scope_refused":
                    raise OSError("HTTP 403. The issuer key is pinned to a different machine")
                if code == "server_key_role_refused":
                    raise OSError("HTTP 403. The issuer key cannot send machine heartbeats")
                raise OSError(
                    "HTTP 403. Check that ETUDE_SERVER_URL is the origin the server prints "
                    "and that this machine's clock is correct"
                )
            raise OSError(f"HTTP {response.status} while sending a machine heartbeat")
        if response.status == 426:
            raise EvidenceRefused(
                f"Etude Server refused {route} (HTTP 426, {CLIENT_UPGRADE_REQUIRED}). "
                "Upgrade etude-sdk on this machine.",
                permanent=True,
            )
        code = response.read(128).decode("ascii", errors="replace")
        if response.status == 409 and code == "server_block_prerequisites_pending":
            raise EvidencePending(code)
        if response.status == 409 and code == "superseded_attempt":
            raise SupersededAttempt
        if response.status == 403 and code == "server_key_role_refused":
            raise EvidenceRefused(
                f"Etude Server refused {route} (HTTP 403, {code}). "
                "ETUDE_SERVER_KEY cannot push runs. Use a member or admin key."
            )
        if response.status in (403, 409, 413, 422):
            suffix = f", {code}" if re.fullmatch(r"[a-z][a-z0-9_]*", code) else ""
            raise EvidenceRefused(f"Etude Server refused {route} (HTTP {response.status}{suffix})")
        if response.status == 503 and code == "server_keys_unavailable":
            raise OSError(
                "Etude Server could not load issuer keys (HTTP 503). Check the server logs."
            )
        raise OSError(f"Etude Server returned HTTP {response.status}")


@contextmanager
def _response(
    method: ControlMethod,
    origin: str,
    token: str,
    route: str,
    body: bytes,
    headers: dict[str, str],
) -> Iterator[HTTPResponse]:
    url = urlsplit(origin)
    assert url.hostname is not None
    # A single exchange never follows a redirect carrying the grant.
    client: HTTPConnection
    if url.scheme == "https":
        context = ssl.create_default_context()
        context.minimum_version = ssl.TLSVersion.TLSv1_3
        context.set_alpn_protocols(["http/1.1"])
        client = HTTPSConnection(url.hostname, url.port, timeout=remaining(), context=context)
    else:
        client = HTTPConnection(url.hostname, url.port, timeout=remaining())
    try:
        client.request(
            method,
            route,
            body,
            {**headers, "Authorization": "Bearer " + token, CLIENT_VERSION_HEADER: sdk_version()},
        )
        with client.getresponse() as response:
            yield response
    except HTTPException as error:
        # Protocol errors may quote arbitrary bytes from the peer.
        raise OSError(f"Invalid HTTP response from Etude Server: {type(error).__name__}") from None
    except (ConnectionError, socket.gaierror) as error:
        # Still an OSError, so callers that ride out an outage keep doing so.
        reason = error.strerror or type(error).__name__
        raise ConnectionError(f"cannot reach Etude Server at ETUDE_SERVER_URL: {reason}") from None
    finally:
        client.close()
