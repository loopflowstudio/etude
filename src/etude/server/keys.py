"""Enroll, revoke and list the issuers' public keys an Etude Server accepts.

Operators run these with the database's own credentials; the serving process
only reads `signing_keys`. Private keys never reach the server.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime

import psycopg

from etude.errors import LauncherError
from etude.push import decode_public_key, key_id, validate_storage_root
from etude.spec import Record


class EnrolledKey(Record):
    kid: str
    owner: str
    allowed_roots: tuple[str, ...]
    created_at: datetime
    revoked_at: datetime | None


@dataclass(frozen=True)
class KeyEnrollment:
    key: EnrolledKey
    previous_roots: tuple[str, ...] | None = None


def add_key(url: str, public: str, *, owner: str, roots: tuple[str, ...]) -> KeyEnrollment:
    """Enroll a public key or replace the roots of an active key for the same owner."""
    try:
        key = decode_public_key(public)
    except ValueError as error:
        raise LauncherError(str(error)) from None
    try:
        for root in roots:
            if root != "*":
                validate_storage_root(root)
    except ValueError:
        raise LauncherError("pass storage roots such as s3://bucket/prefix, or *") from None
    if not owner:
        raise LauncherError("name the key's owner")
    kid = key_id(key)
    with psycopg.connect(url) as db:
        row = db.execute(
            """INSERT INTO signing_keys(key_id,owner,public_key,allowed_roots)
               VALUES (%s,%s,%s,%s) ON CONFLICT (key_id) DO NOTHING
               RETURNING key_id,owner,allowed_roots,created_at,revoked_at""",
            (kid, owner, key, list(roots)),
        ).fetchone()
        if row is not None:
            return KeyEnrollment(key=_enrolled(row))
        # Lock the previous roots so the reported change also holds for concurrent edits.
        changed = db.execute(
            """WITH previous AS (
                   SELECT key_id,allowed_roots FROM signing_keys
                   WHERE key_id=%s AND owner=%s AND public_key=%s AND revoked_at IS NULL
                   FOR UPDATE
               )
               UPDATE signing_keys AS key SET allowed_roots=%s
               FROM previous WHERE key.key_id=previous.key_id
               RETURNING key.key_id,key.owner,key.allowed_roots,key.created_at,key.revoked_at,
                   previous.allowed_roots""",
            (kid, owner, key, list(roots)),
        ).fetchone()
    if changed is None:
        raise LauncherError(
            f"key {kid} is revoked or enrolled with a different owner or public key"
        )
    return KeyEnrollment(key=_enrolled(changed[:5]), previous_roots=tuple(changed[5]))


def revoke_key(url: str, kid: str) -> EnrolledKey:
    """Refuse the key's grants from the next request; its runs keep their owner."""
    with psycopg.connect(url) as db:
        row = db.execute(
            """UPDATE signing_keys SET revoked_at=coalesce(revoked_at,now()) WHERE key_id=%s
               RETURNING key_id,owner,allowed_roots,created_at,revoked_at""",
            (kid,),
        ).fetchone()
    if row is None:
        raise LauncherError(f"no enrolled key {kid}")
    return _enrolled(row)


def list_keys(url: str) -> list[EnrolledKey]:
    with psycopg.connect(url) as db:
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
