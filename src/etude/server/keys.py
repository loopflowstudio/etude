"""Store issuer keys encrypted under the server's encryption key and manage their lifetime.

The operator creates issuer keys on the server host. Servers unwrap the keys
for verification. A revoked key retains its owner and storage policy.
"""

from __future__ import annotations

import json
import os
from datetime import datetime

import psycopg
from cryptography.exceptions import InvalidTag
from cryptography.hazmat.primitives.ciphers.aead import AESGCM

import etude.push as push
from etude.errors import LauncherError
from etude.server.postgres import connection_string
from etude.spec import Record

_ENCRYPTION_KEY_PREFIX = "etudeenc_"
_ENCRYPTION_KEY_BYTES = 32
_NONCE_BYTES = 12


class IssuerKey(Record):
    """An issuer key's database metadata, safe to list once the secret is stored."""

    kid: str
    owner: str
    allowed_roots: tuple[str, ...]
    created_at: datetime
    revoked_at: datetime | None


def generate_encryption_key() -> str:
    return _ENCRYPTION_KEY_PREFIX + push.encode_key(os.urandom(_ENCRYPTION_KEY_BYTES))


def configured_encryption_key() -> AESGCM:
    text = os.environ.get("ETUDE_SERVER_ENCRYPTION_KEY", "")
    if text.startswith(_ENCRYPTION_KEY_PREFIX):
        try:
            key = push.decode_key(text.removeprefix(_ENCRYPTION_KEY_PREFIX))
            if len(key) == _ENCRYPTION_KEY_BYTES:
                return AESGCM(key)
        except ValueError:
            pass
    raise LauncherError(
        "set ETUDE_SERVER_ENCRYPTION_KEY to the 256-bit key from etude server encryption-key generate"
    )


def _key_context(kid: str, owner: str) -> bytes:
    # The tuple keeps boundaries unambiguous even for owners containing punctuation.
    return json.dumps((kid, owner)).encode()


def unwrap_key(encryption_key: AESGCM, kid: str, owner: str, wrapped: bytes) -> push.IssuerKey:
    nonce, ciphertext = wrapped[:_NONCE_BYTES], wrapped[_NONCE_BYTES:]
    try:
        secret = encryption_key.decrypt(nonce, ciphertext, _key_context(kid, owner))
        return push.IssuerKey(kid, secret)
    except (InvalidTag, ValueError):
        raise LauncherError(
            "could not unwrap issuer key. Check ETUDE_SERVER_ENCRYPTION_KEY and the issuer key record."
        ) from None


def create_key(url: str, key: push.IssuerKey, *, owner: str, roots: tuple[str, ...]) -> None:
    encryption_key = configured_encryption_key()
    try:
        for root in roots:
            if root != "*":
                push.validate_storage_root(root)
    except ValueError:
        raise LauncherError("pass storage roots such as s3://bucket/prefix, or *") from None
    if not owner:
        raise LauncherError("name the key's owner")
    nonce = os.urandom(_NONCE_BYTES)
    wrapped = nonce + encryption_key.encrypt(nonce, key.secret, _key_context(key.kid, owner))
    with psycopg.connect(connection_string(url)) as db:
        db.execute(
            """INSERT INTO issuer_keys(key_id,owner,wrapped_key,allowed_roots)
               VALUES (%s,%s,%s,%s)""",
            (key.kid, owner, wrapped, list(roots)),
        )


def revoke_key(url: str, kid: str) -> IssuerKey:
    """Refuse the key's grants from the next request; its runs keep their owner."""
    with psycopg.connect(connection_string(url)) as db:
        row = db.execute(
            """UPDATE issuer_keys SET revoked_at=coalesce(revoked_at,now()) WHERE key_id=%s
               RETURNING key_id,owner,allowed_roots,created_at,revoked_at""",
            (kid,),
        ).fetchone()
    if row is None:
        raise LauncherError(f"no issuer key {kid}")
    return _issuer_key(row)


def list_keys(url: str) -> list[IssuerKey]:
    with psycopg.connect(connection_string(url)) as db:
        rows = db.execute(
            """SELECT key_id,owner,allowed_roots,created_at,revoked_at FROM issuer_keys
               ORDER BY owner,created_at"""
        ).fetchall()
    return [_issuer_key(row) for row in rows]


def _issuer_key(row: tuple[str, str, list[str], datetime, datetime | None]) -> IssuerKey:
    kid, owner, roots, created, revoked = row
    return IssuerKey(
        kid=kid, owner=owner, allowed_roots=tuple(roots), created_at=created, revoked_at=revoked
    )
