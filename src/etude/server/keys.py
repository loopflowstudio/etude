"""Store scoped issuer keys and manage their AES-GCM wrapping and rotation.

The operator creates issuer keys on the server host. Servers unwrap the keys
for verification. A revoked key retains its owner.
"""

from __future__ import annotations

import json
import os
from dataclasses import dataclass
from datetime import datetime
from typing import Literal

import psycopg
from cryptography.exceptions import InvalidTag
from cryptography.hazmat.primitives.ciphers.aead import AESGCM
from psycopg import Connection
from psycopg.rows import TupleRow, class_row
from pydantic import ConfigDict, Field, ValidationError

from etude.errors import LauncherError
from etude.push import IssuerKey, MachineName, decode_base64url, encode_base64url
from etude.server.postgres import connection_string
from etude.server.schema import check
from etude.spec import Record

_ENCRYPTION_KEY_PREFIX = "etudeenc_"
_ENCRYPTION_KEY_BYTES = 32
_NONCE_BYTES = 12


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


def configured_encryption_keyring() -> EncryptionKeyring:
    text = os.environ.get("ETUDE_SERVER_ENCRYPTION_KEY", "")
    try:
        first, *previous = [_parse_encryption_key(value) for value in text.split(",")]
    except ValueError:
        raise LauncherError(
            "set ETUDE_SERVER_ENCRYPTION_KEY to the 256-bit key from "
            "etude server encryption-key generate, or a comma-separated list of those keys"
        ) from None
    return EncryptionKeyring(first, tuple(previous))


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
) -> None:
    keyring = configured_encryption_keyring()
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
        db.execute(
            """INSERT INTO issuer_keys(key_id,owner,role,machine_name,wrapped_key)
               VALUES (%s,%s,%s,%s,%s)""",
            (key.kid, owner, role, machine_name, keyring.wrap(key, scope)),
        )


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


def rewrap_keys(url: str) -> int:
    """Replace every active key's wrapping in one transaction."""
    keyring = configured_encryption_keyring()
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
