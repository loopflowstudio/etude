"""Store scoped issuer keys and one-time machine join tokens.

Servers unwrap issuer keys for verification. Token redemption creates a
machine's key in the same database transaction that marks the token used.
"""

from __future__ import annotations

import hmac
import json
import os
import re
from contextlib import AbstractContextManager
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from hashlib import sha384
from typing import Literal

import psycopg
from cryptography.exceptions import InvalidTag
from cryptography.hazmat.primitives.ciphers.aead import AESGCM
from psycopg import Connection
from psycopg.rows import TupleRow, class_row
from pydantic import ConfigDict, Field, TypeAdapter, ValidationError

from etude.errors import EtudeError, LauncherError
from etude.push import (
    IssuerKey,
    MachineJoinRequest,
    MachineName,
    decode_base64url,
    encode_base64url,
)
from etude.server.postgres import ServerDatabase, connection_string, server_database
from etude.server.schema import check
from etude.spec import Record

_ENCRYPTION_KEY_PREFIX = "etudeenc_"
_ENCRYPTION_KEY_BYTES = 32
_NONCE_BYTES = 12
_JOIN_TOKEN_PREFIX = "etudejoin_"
_JOIN_TOKEN = re.compile(_JOIN_TOKEN_PREFIX + r"[A-Za-z0-9_-]{64}")


type KeyRole = Literal["operator", "machine", "attempt"]


class IssuerKeyScope(Record):
    """The issuer metadata authenticated by the wrapping key."""

    kid: str
    owner: str
    role: KeyRole
    machine_name: MachineName | None

    def _context(self) -> bytes:
        # The operator role keeps the context used before the role column existed.
        if self.role == "operator":
            return json.dumps((self.kid, self.owner)).encode()
        return json.dumps((self.kid, self.owner, self.role, self.machine_name)).encode()


class IssuerKeyInfo(IssuerKeyScope):
    """An issuer key's database metadata, safe to list once the secret is stored."""

    created_at: datetime
    revoked_at: datetime | None


class _WrappedKey(IssuerKeyScope):
    model_config = ConfigDict(hide_input_in_errors=True)

    wrapped_key: bytes = Field(repr=False)


class JoinTokenInfo(Record):
    owner: str
    machine_name: MachineName | None
    pool: str | None
    expires_at: datetime
    used_at: datetime | None
    expired: bool


class _JoinToken(Record):
    token_hash: str
    owner: str
    machine_name: MachineName | None
    used_at: datetime | None


@dataclass(frozen=True)
class Issuer:
    key: IssuerKey
    scope: IssuerKeyScope


@dataclass(frozen=True)
class EncryptionKeyring:
    """Wrap under the first key and try each key in order when unwrapping."""

    _first: AESGCM
    _previous: tuple[AESGCM, ...]

    def wrap(self, key: IssuerKey, scope: IssuerKeyScope) -> bytes:
        nonce = os.urandom(_NONCE_BYTES)
        return nonce + self._first.encrypt(nonce, key.secret, scope._context())

    def unwrap(self, row: _WrappedKey) -> IssuerKey:
        nonce, ciphertext = row.wrapped_key[:_NONCE_BYTES], row.wrapped_key[_NONCE_BYTES:]
        context = row._context()
        for key in (self._first, *self._previous):
            try:
                return IssuerKey(row.kid, key.decrypt(nonce, ciphertext, context))
            except InvalidTag:
                continue
            except ValueError:
                break
        raise LauncherError(
            f"could not unwrap issuer key. Check ETUDE_SERVER_ENCRYPTION_KEY "
            f"and the issuer key record ({row.kid})."
        )


def generate_encryption_key() -> str:
    return _ENCRYPTION_KEY_PREFIX + encode_base64url(os.urandom(_ENCRYPTION_KEY_BYTES))


def configured_encryption_keyring(
    database: AbstractContextManager[ServerDatabase],
) -> EncryptionKeyring:
    """Validate configured keys without connecting. Consult Postgres if they are missing."""
    text = os.environ.get("ETUDE_SERVER_ENCRYPTION_KEY", "")
    if not text:
        raise _missing_encryption_key(database)
    try:
        first, *previous = [_parse_encryption_key(value) for value in text.split(",")]
    except ValueError:
        raise LauncherError(
            "set ETUDE_SERVER_ENCRYPTION_KEY to the 256-bit key from "
            "etude server encryption-key generate, or a comma-separated list of those keys"
        ) from None
    return EncryptionKeyring(first, tuple(previous))


def _missing_encryption_key(database: AbstractContextManager[ServerDatabase]) -> LauncherError:
    try:
        with database as selected, psycopg.connect(connection_string(selected.url)) as db:
            check(db)
            has_keys = db.execute("SELECT 1 FROM issuer_keys LIMIT 1").fetchone() is not None
    except psycopg.OperationalError:
        return LauncherError(
            "set ETUDE_SERVER_ENCRYPTION_KEY to this server's encryption key. "
            "Could not check for existing issuer keys in Postgres"
        )
    if has_keys:
        return LauncherError(
            "set ETUDE_SERVER_ENCRYPTION_KEY to this server's encryption key. "
            "A newly generated key cannot read existing issuer keys"
        )
    return LauncherError(
        "set ETUDE_SERVER_ENCRYPTION_KEY to a key from etude server encryption-key generate"
    )


def _parse_encryption_key(text: str) -> AESGCM:
    if not text.startswith(_ENCRYPTION_KEY_PREFIX):
        raise ValueError("missing encryption key prefix")
    key = decode_base64url(text.removeprefix(_ENCRYPTION_KEY_PREFIX))
    if len(key) != _ENCRYPTION_KEY_BYTES:
        raise ValueError("expected a 256-bit encryption key")
    return AESGCM(key)


def create_key(
    url: str,
    key: IssuerKey,
    *,
    owner: str,
    role: Literal["operator", "machine"] = "operator",
    machine_name: str | None = None,
    keyring: EncryptionKeyring | None = None,
) -> None:
    keyring = keyring or configured_encryption_keyring(server_database(url))
    if not owner:
        raise LauncherError("name the key's owner")
    if role == "machine" and machine_name is None:
        raise LauncherError("--role machine requires --machine NAME")
    if role != "machine" and machine_name is not None:
        raise LauncherError("--machine requires --role machine")
    try:
        scope = IssuerKeyScope(kid=key.kid, owner=owner, role=role, machine_name=machine_name)
    except ValidationError:
        raise LauncherError("use a valid machine name for --machine") from None
    with psycopg.connect(connection_string(url)) as db:
        check(db)
        _insert_issuer(db, Issuer(key, scope), keyring)


def _insert_issuer(db: Connection[TupleRow], issuer: Issuer, keyring: EncryptionKeyring) -> None:
    key, scope = issuer.key, issuer.scope
    db.execute(
        """INSERT INTO issuer_keys(key_id,owner,role,machine_name,wrapped_key)
           VALUES (%s,%s,%s,%s,%s)""",
        (scope.kid, scope.owner, scope.role, scope.machine_name, keyring.wrap(key, scope)),
    )


def _join_token_hash(token: str) -> str:
    if not _JOIN_TOKEN.fullmatch(token):
        raise EtudeError("invalid_join_token", 401)
    return "sha384:" + sha384(token.encode("ascii")).hexdigest()


def create_join_token(
    url: str, *, owner: str, machine_name: str | None, pool: str | None, hours: float
) -> str:
    """Store a token's digest and return its bearer value once."""
    if not owner:
        raise LauncherError("name the token's owner")
    if pool == "":
        raise LauncherError("use a nonempty --pool name")
    try:
        lifetime = timedelta(hours=hours)
        expires_at = datetime.now(UTC) + lifetime
    except (OverflowError, ValueError):
        raise LauncherError("--hours must be a positive, finite token lifetime") from None
    if lifetime <= timedelta():
        raise LauncherError("--hours must be a positive, finite token lifetime")
    if machine_name is not None:
        try:
            TypeAdapter(MachineName).validate_python(machine_name)
        except ValidationError:
            raise LauncherError("use a valid machine name for --machine") from None
    token = _JOIN_TOKEN_PREFIX + encode_base64url(os.urandom(48))
    with psycopg.connect(connection_string(url)) as db:
        check(db)
        db.execute(
            """INSERT INTO join_tokens(token_hash,owner,machine_name,pool,expires_at)
               VALUES (%s,%s,%s,%s,%s)""",
            (_join_token_hash(token), owner, machine_name, pool, expires_at),
        )
    return token


def list_join_tokens(url: str) -> list[JoinTokenInfo]:
    with psycopg.connect(connection_string(url)) as db:
        check(db)
        with db.cursor(row_factory=class_row(JoinTokenInfo)) as cursor:
            return cursor.execute(
                """SELECT owner,machine_name,pool,expires_at,used_at,
                          expires_at <= statement_timestamp() AS expired
                   FROM join_tokens ORDER BY created_at,token_hash"""
            ).fetchall()


def redeem_join_token(
    db: Connection[TupleRow], keyring: EncryptionKeyring, token: str, request: MachineJoinRequest
) -> Issuer:
    """Burn a token and insert its issuer in the caller's transaction."""
    digest = _join_token_hash(token)
    with db.cursor(row_factory=class_row(_JoinToken)) as cursor:
        row = cursor.execute(
            """SELECT token_hash,owner,machine_name,used_at FROM join_tokens
               WHERE token_hash=%s FOR UPDATE""",
            (digest,),
        ).fetchone()
    # The database already selected the candidate by its digest.
    if row is None or not hmac.compare_digest(digest, row.token_hash):
        raise EtudeError("invalid_join_token", 401)
    if row.used_at is not None:
        raise EtudeError("join_token_used", 401)
    # Test expiry against the database clock after acquiring the row lock.
    if (
        db.execute(
            """UPDATE join_tokens SET used_at=clock_timestamp()
           WHERE token_hash=%s AND expires_at>clock_timestamp() RETURNING used_at""",
            (digest,),
        ).fetchone()
        is None
    ):
        raise EtudeError("join_token_expired", 401)
    key = IssuerKey.generate()
    issuer = Issuer(
        key,
        IssuerKeyScope(
            kid=key.kid,
            owner=row.owner,
            role="machine",
            machine_name=row.machine_name or request.name,
        ),
    )
    _insert_issuer(db, issuer, keyring)
    return issuer


def _active_keys(db: Connection[TupleRow], *, lock: bool = False) -> list[_WrappedKey]:
    query = """SELECT key_id AS kid,owner,role,machine_name,wrapped_key
               FROM issuer_keys WHERE revoked_at IS NULL"""
    if lock:
        query += " ORDER BY key_id FOR UPDATE"
    with db.cursor(row_factory=class_row(_WrappedKey)) as cursor:
        return cursor.execute(query).fetchall()


def read_issuers(db: Connection[TupleRow], keyring: EncryptionKeyring) -> dict[str, Issuer]:
    return {
        row.kid: Issuer(
            key=keyring.unwrap(row),
            scope=IssuerKeyScope(
                kid=row.kid, owner=row.owner, role=row.role, machine_name=row.machine_name
            ),
        )
        for row in _active_keys(db)
    }


def rewrap_keys(url: str, *, keyring: EncryptionKeyring | None = None) -> int:
    """Replace every active key's wrapping in one transaction."""
    keyring = keyring or configured_encryption_keyring(server_database(url))
    with psycopg.connect(connection_string(url)) as db:
        check(db)
        rows = _active_keys(db, lock=True)
        with db.cursor() as cursor:
            cursor.executemany(
                "UPDATE issuer_keys SET wrapped_key=%s WHERE key_id=%s",
                [(keyring.wrap(keyring.unwrap(row), row), row.kid) for row in rows],
            )
    return len(rows)


def revoke_key(url: str, kid: str) -> str:
    """Revoke the key and return its owner."""
    with psycopg.connect(connection_string(url)) as db:
        check(db)
        row: tuple[str] | None = db.execute(
            """UPDATE issuer_keys SET revoked_at=coalesce(revoked_at,now()) WHERE key_id=%s
               RETURNING owner""",
            (kid,),
        ).fetchone()
    if row is None:
        raise LauncherError(f"no issuer key {kid}")
    return row[0]


def list_keys(url: str) -> list[IssuerKeyInfo]:
    with psycopg.connect(connection_string(url)) as db:
        check(db)
        return (
            db.cursor(row_factory=class_row(IssuerKeyInfo))
            .execute(
                """SELECT key_id AS kid,owner,role,machine_name,created_at,revoked_at FROM issuer_keys
               ORDER BY owner,created_at"""
            )
            .fetchall()
        )
