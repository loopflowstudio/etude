"""Etude Server push protocol: attempt grants, evidence bodies and HTTP delivery.

An issuer (a controller, or a CLI run) holds an Ed25519 `SigningKey` in
`ETUDE_SERVER_KEY` and signs one `ServerGrant` per attempt. The server enrolls
only public keys (`etude server key add`), each with an owner and the storage
roots the server can read on its behalf.
"""

from __future__ import annotations

import base64
import binascii
import os
import re
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime
from functools import cached_property
from hashlib import sha256
from http.client import HTTPConnection, HTTPException, HTTPSConnection
from pathlib import Path
from tempfile import NamedTemporaryFile
from typing import TYPE_CHECKING, Annotated, Literal, Self, TextIO
from urllib.parse import quote, unquote, urlsplit

from pydantic import AfterValidator, AwareDatetime, ConfigDict, Field, model_validator

from etude.block_file import NAME
from etude.cache import Content
from etude.carriage import within
from etude.deadline import call, limit_time, remaining
from etude.errors import EtudeError, LauncherError
from etude.identity import SAFE_NAME
from etude.records import Cause, Outcome, RunUid, Tally
from etude.spec import Record, Until

if TYPE_CHECKING:
    from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

MAX_OBSERVATION_BYTES = 8 * 1024 * 1024
MAX_FILE_BYTES = 32 * 1024 * 1024
# A block request carries its index as JSON text, which escaping can enlarge.
MAX_BLOCK_REQUEST_BYTES = 2 * MAX_FILE_BYTES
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


# A grant names its attempt's deadline; longer windows are reissued, never trusted.
MAX_GRANT_SECONDS = 30 * 24 * 3600
# Issuer and server clocks may disagree by this much about when a grant was issued.
_CLOCK_SKEW_SECONDS = 300
_PRIVATE_KEY_PREFIX = "etudekey_"
_PUBLIC_KEY_PREFIX = "etudepub_"


def encode_key(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode()


def decode_key(text: str) -> bytes:
    if not re.fullmatch(r"[A-Za-z0-9_-]*", text):
        raise ValueError("expected unpadded base64url")
    try:
        return base64.urlsafe_b64decode(text + "=" * (-len(text) % 4))
    except binascii.Error:
        raise ValueError("expected unpadded base64url") from None


def _decode_key_half(text: str, prefix: str) -> bytes:
    if text.startswith(prefix):
        data = decode_key(text[len(prefix) :])
        if len(data) == 32:
            return data
    raise ValueError(f"expected the {prefix} key from etude server key generate")


def decode_public_key(text: str) -> bytes:
    if text.startswith(_PRIVATE_KEY_PREFIX):
        raise ValueError("received an etudekey_ private key. Enroll the etudepub_ public key.")
    return _decode_key_half(text, _PUBLIC_KEY_PREFIX)


def key_id(public: bytes) -> str:
    """The key's fingerprint, so issuer and server agree on it without configuration."""
    return sha256(public).hexdigest()[:16]


def verify_signature(public: bytes, signature: bytes, message: bytes) -> bool:
    # The worker imports this module for its grant target but never signs or
    # verifies; cryptography loads only where grants are signed or checked.
    from cryptography.exceptions import InvalidSignature  # noqa: PLC0415
    from cryptography.hazmat.primitives.asymmetric.ed25519 import (  # noqa: PLC0415
        Ed25519PublicKey,
    )

    try:
        Ed25519PublicKey.from_public_bytes(public).verify(signature, message)
    except (InvalidSignature, ValueError):
        return False
    return True


@dataclass(frozen=True)
class SigningKey:
    """An issuer's Ed25519 private key. Only its public half is enrolled on the server."""

    seed: bytes = field(repr=False)

    def __post_init__(self) -> None:
        if len(self.seed) != 32:
            raise ValueError("an Ed25519 private key is 32 bytes")

    @classmethod
    def generate(cls) -> SigningKey:
        return cls(os.urandom(32))

    @classmethod
    def parse(cls, text: str) -> SigningKey:
        if text.startswith(_PUBLIC_KEY_PREFIX):
            raise ValueError("received an etudepub_ public key. Use the etudekey_ private key.")
        return cls(_decode_key_half(text, _PRIVATE_KEY_PREFIX))

    def text(self) -> str:
        """The private key as `ETUDE_SERVER_KEY` holds it."""
        return _PRIVATE_KEY_PREFIX + encode_key(self.seed)

    def public_text(self) -> str:
        """The public key as `etude server key add` takes it."""
        return _PUBLIC_KEY_PREFIX + encode_key(self.public)

    @cached_property
    def _private(self) -> Ed25519PrivateKey:
        # Issuers only; see verify_signature.
        from cryptography.hazmat.primitives.asymmetric.ed25519 import (  # noqa: PLC0415
            Ed25519PrivateKey,
        )

        return Ed25519PrivateKey.from_private_bytes(self.seed)

    @cached_property
    def public(self) -> bytes:
        return self._private.public_key().public_bytes_raw()

    @property
    def kid(self) -> str:
        return key_id(self.public)

    def sign(self, message: bytes) -> bytes:
        return self._private.sign(message)


class ServerGrant(Record):
    """The claims an issuer signs for one attempt; `origin` is the server it is meant for."""

    model_config = ConfigDict(extra="forbid", strict=True)

    v: Literal[1] = 1
    kid: str
    origin: ServerOrigin
    iat: int = Field(default_factory=lambda: int(time.time()))
    exp: int
    run: str
    run_uid: RunUid
    attempt: str
    attempt_number: int | None = Field(
        default=None, ge=1, le=2**63 - 1, exclude_if=lambda number: number is None
    )
    storage_root: StorageRoot | None = None
    # Authorize numbered controller exits and prevent unnumbered repairs from
    # starting a new attempt on an existing run.
    repair: bool = Field(default=False, exclude_if=lambda value: not value)

    @property
    def experiment(self) -> str:
        """Experiment inferred from the address before its run record arrives."""
        return self.run.partition("/")[0].partition("@")[0]

    def sign(self, key: SigningKey) -> str:
        if key.kid != self.kid:
            raise ValueError("the grant names a different signing key")
        payload = encode_key(self.model_dump_json().encode())
        return payload + "." + encode_key(key.sign(payload.encode()))

    @classmethod
    def verify(
        cls, token: str, public: Callable[[str], bytes | None], audience: str | None
    ) -> ServerGrant:
        """Check the signature, lifetime and audience. Unpinned servers accept only loopback.

        `public` returns an enrolled key or None; its own failures propagate.
        Ingest checks revocation and ownership. Object reads also check storage scope.
        """
        try:
            payload, signature = token.split(".")
            grant = cls.model_validate_json(decode_key(payload))
            if not {"v", "iat"} <= grant.model_fields_set:
                raise ValueError
            key = public(grant.kid)
            if key is None or not verify_signature(key, decode_key(signature), payload.encode()):
                raise ValueError
        except ValueError:
            raise EtudeError("invalid_server_grant", 401) from None
        now = time.time()
        if (
            grant.exp <= now
            or grant.iat > now + _CLOCK_SKEW_SECONDS
            or grant.exp - grant.iat > MAX_GRANT_SECONDS
            or (grant.origin != audience if audience else not loopback(grant.origin))
        ):
            raise EtudeError("server_grant_refused", 403)
        if (
            grant.storage_root
            and grant.storage_root.startswith("file://")
            and not loopback(grant.origin)
        ):
            raise EtudeError("server_file_root_refused", 403)
        return grant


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
    key: SigningKey

    @classmethod
    def configured(cls) -> Self | None:
        origin = configured_origin()
        text = os.environ.get("ETUDE_SERVER_KEY")
        if origin and text:
            try:
                return cls(origin, SigningKey.parse(text))
            except ValueError as error:
                raise LauncherError(f"ETUDE_SERVER_KEY: {error}") from None
        if origin or text:
            raise LauncherError("set ETUDE_SERVER_URL and ETUDE_SERVER_KEY together")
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
        repair: bool = False,
    ) -> ServerGrantTarget:
        now = int(time.time())
        grant = ServerGrant(
            kid=self.key.kid,
            origin=self.origin,
            iat=now,
            run=run,
            run_uid=run_uid,
            attempt=attempt,
            attempt_number=attempt_number,
            exp=min(expires, now + MAX_GRANT_SECONDS),
            storage_root=storage_root,
            repair=repair,
        )
        return ServerGrantTarget(
            origin=self.origin,
            token=grant.sign(self.key),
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


class AttemptExit(AttemptStatus):
    """Execution known to the controller, with an optional retained console tail."""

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
    storage_root: StorageRoot | None = None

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


class EvidenceRefused(ValueError):
    """The server refused this file version and may accept a rewrite."""


def post_file(
    target: ServerGrantTarget,
    key: str,
    body: bytes,
    modified: datetime,
    *,
    seconds: float | None = 5,
) -> None:
    post_evidence(
        target,
        "/api/files",
        body,
        {
            "Content-Type": "application/octet-stream",
            "X-Etude-Key": key,
            "X-Etude-Sha256": sha256(body).hexdigest(),
            "X-Etude-Modified-At": modified.isoformat(),
        },
        seconds=seconds,
    )


def post_block(
    target: ServerGrantTarget,
    key: str,
    body: bytes,
    modified: datetime,
    objects: tuple[BlockObject, ...],
    *,
    requires_tournament: bool,
    seconds: float | None = 5,
) -> None:
    seal = SealedBlock(
        key=key,
        sha256=sha256(body).hexdigest(),
        modified_at=modified,
        body=body.decode(errors="replace"),
        objects=objects,
        requires_tournament=requires_tournament,
    )
    post_evidence(
        target,
        "/api/blocks",
        seal.model_dump_json().encode(),
        {"Content-Type": "application/json"},
        seconds=seconds,
    )


def post_exit(target: ServerGrantTarget, exited: AttemptExit, *, seconds: float | None) -> None:
    """Send one controller exit on the attempt's repair grant."""
    post_evidence(
        target,
        "/api/attempts/exit",
        exited.model_dump_json().encode(),
        {"Content-Type": "application/json"},
        seconds=seconds,
    )


def post_evidence(
    target: ServerGrantTarget,
    route: str,
    body: bytes,
    headers: dict[str, str],
    *,
    seconds: float | None = 5,
) -> None:
    # Even a peer that slowly drips bytes cannot hold up final delivery.
    with limit_time(seconds):
        call(lambda: _exchange(target, route, body, headers))


def _exchange(target: ServerGrantTarget, route: str, body: bytes, headers: dict[str, str]) -> None:
    url = urlsplit(target.origin)
    assert url.hostname is not None
    connection = HTTPSConnection if url.scheme == "https" else HTTPConnection
    # A single exchange never follows a redirect carrying the grant.
    client = connection(url.hostname, url.port, timeout=remaining())
    try:
        client.request("POST", route, body, {**headers, "Authorization": "Bearer " + target.token})
        with client.getresponse() as response:
            if response.status == 200:
                return
            code = response.read(128).decode("ascii", errors="replace")
            if response.status == 409 and code in (
                "server_block_objects_undelivered",
                "server_block_prerequisites_pending",
            ):
                raise EvidencePending(code)
            if response.status == 503 and code == "server_block_storage_unavailable":
                raise EvidencePending(code)
            if response.status == 409 and code == "superseded_attempt":
                raise SupersededAttempt
            if response.status in (403, 409, 413, 422):
                suffix = f", {code}" if re.fullmatch(r"[a-z][a-z0-9_]*", code) else ""
                raise EvidenceRefused(
                    f"Etude Server refused {route} (HTTP {response.status}{suffix})"
                )
            if response.status == 401:
                raise HTTPException(
                    "Etude Server rejected this attempt's grant (HTTP 401); "
                    "check that the public key of ETUDE_SERVER_KEY is enrolled and not revoked"
                )
            raise HTTPException(f"Etude Server returned HTTP {response.status}")
    finally:
        client.close()
