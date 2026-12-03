"""Store issuer keys encrypted under the server's KEK and manage their lifetime.

The operator creates a key with both database access and the KEK. Servers unwrap
keys for verification. A revoked key retains its owner and storage policy.
"""

from __future__ import annotations

import json
import os
from datetime import datetime

import psycopg
from cryptography.exceptions import InvalidTag
from cryptography.hazmat.primitives.ciphers.aead import AESGCM

from etude.errors import LauncherError
from etude.push import HMAC_SHA384, SigningKey, decode_key, encode_key, validate_storage_root
from etude.server.postgres import connection_string
from etude.spec import Record

_KEK_BYTES = 32
_NONCE_BYTES = 12


class EnrolledKey(Record):
    kid: str
    owner: str
    allowed_roots: tuple[str, ...]
    created_at: datetime
    revoked_at: datetime | None


def generate_kek() -> str:
    return encode_key(os.urandom(_KEK_BYTES))


def configured_kek() -> AESGCM:
    try:
        key = decode_key(os.environ.get("ETUDE_SERVER_KEK", ""))
        if len(key) == _KEK_BYTES:
            return AESGCM(key)
    except ValueError:
        pass
    raise LauncherError("set ETUDE_SERVER_KEK to the 256-bit key from etude server kek generate")


def _key_context(kid: str, owner: str, algorithm: str) -> bytes:
    # The tuple keeps boundaries unambiguous even for owners containing punctuation.
    return json.dumps((kid, owner, algorithm)).encode()


def unwrap_key(kek: AESGCM, kid: str, owner: str, algorithm: str, wrapped: bytes) -> SigningKey:
    if algorithm != HMAC_SHA384:
        raise ValueError("unsupported server signing key algorithm")
    nonce, ciphertext = wrapped[:_NONCE_BYTES], wrapped[_NONCE_BYTES:]
    try:
        secret = kek.decrypt(nonce, ciphertext, _key_context(kid, owner, algorithm))
        return SigningKey(kid, secret)
    except (InvalidTag, ValueError):
        raise LauncherError(
            "could not unwrap issuer key. Check ETUDE_SERVER_KEK and the enrollment."
        ) from None


def create_key(url: str, key: SigningKey, *, owner: str, roots: tuple[str, ...]) -> None:
    kek = configured_kek()
    try:
        for root in roots:
            if root != "*":
                validate_storage_root(root)
    except ValueError:
        raise LauncherError("pass storage roots such as s3://bucket/prefix, or *") from None
    if not owner:
        raise LauncherError("name the key's owner")
    nonce = os.urandom(_NONCE_BYTES)
    wrapped = nonce + kek.encrypt(nonce, key.secret, _key_context(key.kid, owner, HMAC_SHA384))
    with psycopg.connect(connection_string(url)) as db:
        db.execute(
            """INSERT INTO signing_keys(key_id,owner,algorithm,wrapped_key,allowed_roots)
               VALUES (%s,%s,%s,%s,%s)""",
            (key.kid, owner, HMAC_SHA384, wrapped, list(roots)),
        )


def revoke_key(url: str, kid: str) -> EnrolledKey:
    """Refuse the key's grants from the next request; its runs keep their owner."""
    with psycopg.connect(connection_string(url)) as db:
        row = db.execute(
            """UPDATE signing_keys SET revoked_at=coalesce(revoked_at,now()) WHERE key_id=%s
               RETURNING key_id,owner,allowed_roots,created_at,revoked_at""",
            (kid,),
        ).fetchone()
    if row is None:
        raise LauncherError(f"no enrolled key {kid}")
    return _enrolled(row)


def list_keys(url: str) -> list[EnrolledKey]:
    with psycopg.connect(connection_string(url)) as db:
        rows = db.execute(
            """SELECT key_id,owner,allowed_roots,created_at,revoked_at FROM signing_keys
               ORDER BY owner,created_at"""
        ).fetchall()
    return [_enrolled(row) for row in rows]


def _enrolled(row: tuple[str, str, list[str], datetime, datetime | None]) -> EnrolledKey:
    kid, owner, roots, created, revoked = row
    return EnrolledKey(
        kid=kid, owner=owner, allowed_roots=tuple(roots), created_at=created, revoked_at=revoked
    )
