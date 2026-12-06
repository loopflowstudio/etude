"""Store scoped issuer keys and one-time machine join tokens.

Servers unwrap issuer keys for verification. Token redemption creates a
machine's key in the same database transaction that marks the token used.
"""

from __future__ import annotations

import hmac
import json
import os
import re
from collections.abc import Iterator
from contextlib import contextmanager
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
from etude.launch.errors import DispatchRefused, Refused
from etude.push import (
    IssuerKey,
    MachineJoinRequest,
    MachineName,
    decode_base64url,
    encode_base64url,
)
from etude.server.postgres import connection_string, server_database
from etude.server.schema import check
from etude.spec import Record

_ENCRYPTION_KEY_PREFIX = "etudeenc_"
_ENCRYPTION_KEY_BYTES = 32
_NONCE_BYTES = 12
_JOIN_TOKEN_PREFIX = "etudejoin_"
_JOIN_TOKEN = re.compile(_JOIN_TOKEN_PREFIX + r"[A-Za-z0-9_-]{64}")


type KeyRole = Literal["admin", "member", "machine"]


class _IssuerScope(Record):
    """The issuer metadata authenticated by the wrapping key."""

    model_config = ConfigDict(hide_input_in_errors=True)

    owner: str
    role: KeyRole
    machine_name: MachineName | None

    def _context(self, kid: str) -> bytes:
        return json.dumps((kid, self.owner, self.role, self.machine_name)).encode()


class IssuerKeyInfo(_IssuerScope):
    """An issuer key's database metadata, safe to list once the secret is stored."""

    kid: str
    created_at: datetime
    revoked_at: datetime | None


class _WrappedKey(_IssuerScope):
    kid: str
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
    pool: str | None
    used_at: datetime | None
    session: str | None
    expired: bool


class Issuer(_IssuerScope):
    """An active signing key and the scope authenticated with it."""

    key: IssuerKey = Field(repr=False, exclude=True)


@dataclass(frozen=True)
class IssuerKeys:
    active: dict[str, Issuer]
    revoked: frozenset[str]

    def authenticate(self, key: IssuerKey) -> Issuer | None:
        issuer = self.active.get(key.kid)
        if issuer and hmac.compare_digest(issuer.key.secret, key.secret):
            return issuer
        return None


class EncryptionKeyring:
    """Seal under the first key and try each key in order when opening.

    The context is authenticated, not encrypted: a sealed value opens only for
    the record it was sealed for.
    """

    def __init__(self, setting: str) -> None:
        self._keys = tuple(_parse_encryption_key(value) for value in setting.split(","))

    def seal(self, data: bytes, context: bytes) -> bytes:
        nonce = os.urandom(_NONCE_BYTES)
        return nonce + self._keys[0].encrypt(nonce, data, context)

    def open(self, sealed: bytes, context: bytes) -> bytes | None:
        """The plaintext, or None when no configured key opens it."""
        nonce, ciphertext = sealed[:_NONCE_BYTES], sealed[_NONCE_BYTES:]
        for key in self._keys:
            try:
                return key.decrypt(nonce, ciphertext, context)
            except InvalidTag:
                continue
            except ValueError:
                break
        return None

    def wrap(self, issuer: Issuer) -> bytes:
        key = issuer.key
        return self.seal(key.secret, issuer._context(key.kid))

    def unwrap(self, row: _WrappedKey) -> Issuer:
        secret = self.open(row.wrapped_key, row._context(row.kid))
        if secret is None:
            raise LauncherError(
                f"could not unwrap issuer key. Check ETUDE_SERVER_ENCRYPTION_KEY "
                f"and the issuer key record ({row.kid})."
            )
        return Issuer(
            key=IssuerKey(row.kid, secret),
            owner=row.owner,
            role=row.role,
            machine_name=row.machine_name,
        )


def generate_encryption_key() -> str:
    return _ENCRYPTION_KEY_PREFIX + encode_base64url(os.urandom(_ENCRYPTION_KEY_BYTES))


def configured_encryption_keyring(url: str | None) -> EncryptionKeyring:
    """Validate configured keys without connecting. Consult Postgres if they are missing."""
    text = os.environ.get("ETUDE_SERVER_ENCRYPTION_KEY", "")
    if not text:
        raise _missing_encryption_key(url)
    try:
        return EncryptionKeyring(text)
    except ValueError:
        raise LauncherError(
            "set ETUDE_SERVER_ENCRYPTION_KEY to the 256-bit key from "
            "etude server encryption-key generate, or a comma-separated list of those keys"
        ) from None


def _missing_encryption_key(url: str | None) -> LauncherError:
    try:
        with _connect(url) as db:
            has_state = has_encrypted_state(db)
    except psycopg.OperationalError:
        return LauncherError(
            "set ETUDE_SERVER_ENCRYPTION_KEY to this server's encryption key. "
            "Could not check for existing encrypted state in Postgres"
        )
    if has_state:
        return LauncherError(
            "set ETUDE_SERVER_ENCRYPTION_KEY to this server's encryption key. "
            "A newly generated key cannot read existing issuer keys or open outboxes"
        )
    return LauncherError(
        "set ETUDE_SERVER_ENCRYPTION_KEY to a key from etude server encryption-key generate"
    )


def has_encrypted_state(db: Connection[TupleRow]) -> bool:
    """A replacement wrapping key is safe only without issuers or open outboxes."""
    return (
        db.execute(
            """SELECT 1 WHERE EXISTS (SELECT FROM issuer_keys) OR EXISTS (
               SELECT FROM sessions WHERE outbox IS NOT NULL AND ended_at IS NULL
               AND refused_at IS NULL
           )"""
        ).fetchone()
        is not None
    )


def _parse_encryption_key(text: str) -> AESGCM:
    if not text.startswith(_ENCRYPTION_KEY_PREFIX):
        raise ValueError("missing encryption key prefix")
    key = decode_base64url(text.removeprefix(_ENCRYPTION_KEY_PREFIX))
    if len(key) != _ENCRYPTION_KEY_BYTES:
        raise ValueError("expected a 256-bit encryption key")
    return AESGCM(key)


@contextmanager
def _connect(url: str | None) -> Iterator[Connection[TupleRow]]:
    """Hold the selected Postgres database for one key or token transaction."""
    with server_database(url) as database, psycopg.connect(connection_string(database.url)) as db:
        check(db)
        yield db


def create_key(
    url: str | None,
    key: IssuerKey,
    *,
    owner: str,
    role: KeyRole = "member",
    machine_name: str | None = None,
) -> None:
    keyring = configured_encryption_keyring(url)
    if not owner:
        raise LauncherError("name the key's owner")
    if role == "machine" and machine_name is None:
        raise LauncherError("--role machine requires --machine NAME")
    if role != "machine" and machine_name is not None:
        raise LauncherError("--machine requires --role machine")
    try:
        issuer = Issuer(key=key, owner=owner, role=role, machine_name=machine_name)
    except ValidationError:
        raise LauncherError("use a valid machine name for --machine") from None
    with _connect(url) as db:
        insert_issuer(db, issuer, keyring)


def insert_issuer(db: Connection[TupleRow], issuer: Issuer, keyring: EncryptionKeyring) -> None:
    """Wrap and insert an issuer in the caller's transaction."""
    db.execute(
        """INSERT INTO issuer_keys(key_id,owner,role,machine_name,wrapped_key)
           VALUES (%s,%s,%s,%s,%s)""",
        (issuer.key.kid, issuer.owner, issuer.role, issuer.machine_name, keyring.wrap(issuer)),
    )


def _join_token_hash(token: str) -> str:
    if not _JOIN_TOKEN.fullmatch(token):
        raise EtudeError("invalid_join_token", 401)
    return "sha384:" + sha384(token.encode("ascii")).hexdigest()


def create_join_token(
    url: str | None, *, owner: str, machine_name: str | None, pool: str | None, hours: float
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
    with _connect(url) as db:
        if (
            pool is not None
            and db.execute("SELECT FROM pools WHERE name=%s", (pool,)).fetchone() is None
        ):
            raise LauncherError(f"no pool named {pool!r}", fix=f"etude pool add {pool}")
        return _insert_join_token(db, owner, machine_name, pool, expires_at)


def _insert_join_token(
    db: Connection[TupleRow],
    owner: str,
    machine_name: str | None,
    pool: str | None,
    expires_at: datetime,
    *,
    session: str | None = None,
) -> str:
    token = _JOIN_TOKEN_PREFIX + encode_base64url(os.urandom(48))
    db.execute(
        """INSERT INTO join_tokens(token_hash,owner,machine_name,pool,expires_at,session)
           VALUES (%s,%s,%s,%s,%s,%s)""",
        (_join_token_hash(token), owner, machine_name, pool, expires_at, session),
    )
    return token


def create_rental_join_token(
    db: Connection[TupleRow], session: str, expires_at: datetime
) -> str | None:
    """Offer admission, or return None if this rental already joined."""
    with db.transaction():
        row = db.execute(
            """WITH locked AS MATERIALIZED (
                   SELECT s.machine, s.admitted_at, LEAST(%s,s.startup_deadline,r.deadline) cutoff
                   FROM sessions s JOIN rentals r USING (machine)
                   WHERE s.id=%s AND s.ended_at IS NULL AND s.refused_at IS NULL
                   FOR NO KEY UPDATE OF s
               ) SELECT machine, admitted_at IS NOT NULL,
                        CASE WHEN cutoff>clock_timestamp() THEN cutoff END FROM locked""",
            (expires_at, session),
        ).fetchone()
        if row is not None and row[1]:
            return None
        if row is None or row[2] is None:
            raise Refused(f"rental session {session!r} is closed or past its startup deadline")
        return _insert_join_token(db, "provisioner", row[0], None, row[2], session=session)


def retire_rental_join(db: Connection[TupleRow], session: str, machine: str) -> None:
    """Revoke admission and heartbeat authority while closing a rental session."""
    if (
        db.execute("SELECT FROM machines WHERE name=%s AND kind='rented'", (machine,)).fetchone()
        is not None
    ):
        _burn_rental_tokens(db, session)
        _revoke_machine_keys(db, machine)


def _burn_rental_tokens(db: Connection[TupleRow], session: str) -> None:
    db.execute(
        """UPDATE join_tokens SET used_at=statement_timestamp()
           WHERE session=%s AND session IS NOT NULL AND used_at IS NULL""",
        (session,),
    )


def _revoke_machine_keys(db: Connection[TupleRow], machine: str) -> None:
    db.execute(
        """UPDATE issuer_keys SET revoked_at=statement_timestamp()
           WHERE role='machine' AND machine_name=%s AND revoked_at IS NULL""",
        (machine,),
    )


def list_join_tokens(url: str | None) -> list[JoinTokenInfo]:
    with _connect(url) as db:
        with db.cursor(row_factory=class_row(JoinTokenInfo)) as cursor:
            return cursor.execute(
                """SELECT owner,machine_name,pool,expires_at,used_at,
                          expires_at <= statement_timestamp() AS expired
                   FROM join_tokens ORDER BY created_at,token_hash"""
            ).fetchall()


def read_join_token(db: Connection[TupleRow], token: str) -> _JoinToken:
    """Authenticate an unused join token without binding a machine or burning it."""
    digest = _join_token_hash(token)
    with db.cursor(row_factory=class_row(_JoinToken)) as cursor:
        row = cursor.execute(
            """SELECT token_hash,owner,machine_name,pool,used_at,session,
                      expires_at<=clock_timestamp() AS expired FROM join_tokens
               WHERE token_hash=%s""",
            (digest,),
        ).fetchone()
    # The database already selected the candidate by its digest.
    if row is None or not hmac.compare_digest(digest, row.token_hash):
        raise EtudeError("invalid_join_token", 401)
    if row.used_at is not None:
        raise EtudeError("join_token_used", 401)
    if row.expired:
        raise EtudeError("join_token_expired", 401)
    return row


def redeem_join_token(
    db: Connection[TupleRow], keyring: EncryptionKeyring, token: str, request: MachineJoinRequest
) -> Issuer:
    """Burn a token and insert its issuer in the caller's transaction."""
    row = read_join_token(db, token)
    if request.ephemeral != (row.session is not None):
        raise EtudeError("join_token_scope_refused", 403)
    machine = row.machine_name or request.name
    if row.session is not None:
        _bind_rental(db, row.session, machine)
    spent = db.execute(
        """UPDATE join_tokens SET used_at=clock_timestamp()
           WHERE token_hash=%s AND used_at IS NULL AND expires_at>clock_timestamp()
           RETURNING expires_at>clock_timestamp()""",
        (row.token_hash,),
    ).fetchone()
    if spent is None:
        state = db.execute(
            "SELECT used_at FROM join_tokens WHERE token_hash=%s", (row.token_hash,)
        ).fetchone()
        code = (
            "join_token_used"
            if state is not None and state[0] is not None
            else "join_token_expired"
        )
        raise EtudeError(code, 401)
    if not spent[0]:
        raise EtudeError("join_token_expired", 401)
    if row.session is None:
        _bind_owned(db, machine, row.pool, pinned=row.machine_name is not None)
    else:
        # Lium and Colab can lose a boot acknowledgement after the host has
        # claimed startup, but before it finishes installing and joins. Leave
        # earlier offers usable until one wins under the session lock.
        _burn_rental_tokens(db, row.session)
    if row.session is None and row.machine_name is not None:
        _revoke_machine_keys(db, machine)
    issuer = Issuer(key=IssuerKey.generate(), owner=row.owner, role="machine", machine_name=machine)
    insert_issuer(db, issuer, keyring)
    return issuer


def _bind_rental(db: Connection[TupleRow], session: str, machine: str) -> None:
    # Heartbeats take the machine lock before touching the session. The session
    # write fences both redemption and issuance, even across provisioner retries.
    bound = db.execute(
        """UPDATE machines SET joined_at=statement_timestamp(), seen_at=statement_timestamp()
           WHERE name=%s AND kind='rented'""",
        (machine,),
    )
    if (
        bound.rowcount != 1
        or db.execute(
            """UPDATE sessions s SET admitted_at=clock_timestamp() FROM rentals r
               WHERE s.id=%s AND s.machine=%s AND r.machine=s.machine
                 AND s.admitted_at IS NULL AND s.ended_at IS NULL AND s.refused_at IS NULL
                 AND s.report ->> 'ended_at' IS NULL
                 AND LEAST(r.deadline,s.startup_deadline)>clock_timestamp()
               RETURNING s.id""",
            (session, machine),
        ).fetchone()
        is None
    ):
        raise EtudeError("join_token_expired", 401)


def _bind_owned(db: Connection[TupleRow], machine: str, pool: str | None, *, pinned: bool) -> None:
    # Only a token naming the machine may take over its existing identity.
    # The upsert serializes pinned replacements with heartbeats and other joins.
    try:
        with db.transaction():
            bound = db.execute(
                """INSERT INTO machines(name,kind,pool) VALUES (%s,'joined',%s)
                   ON CONFLICT(name) DO UPDATE SET pool=excluded.pool
                   WHERE machines.kind='joined' AND %s""",
                (machine, pool, pinned),
            )
    except psycopg.errors.ForeignKeyViolation:
        raise EtudeError("pool_not_found", 409) from None
    if bound.rowcount != 1:
        raise EtudeError("machine_name_in_use", 409)
    if not pinned:
        # A machine key can exist before that host has sent its first heartbeat.
        if (
            db.execute(
                """SELECT FROM issuer_keys WHERE role='machine' AND machine_name=%s
               AND revoked_at IS NULL LIMIT 1""",
                (machine,),
            ).fetchone()
            is not None
        ):
            raise EtudeError("machine_name_in_use", 409)


def read_issuers(db: Connection[TupleRow], keyring: EncryptionKeyring) -> IssuerKeys:
    """Read active keys and revoked identifiers from one snapshot."""
    active = {}
    revoked = set()
    for kid, owner, role, machine, wrapped in db.execute(
        """SELECT key_id AS kid,owner,role,machine_name,
                  CASE WHEN revoked_at IS NULL THEN wrapped_key END
           FROM issuer_keys"""
    ):
        if wrapped is None:
            revoked.add(kid)
        else:
            active[kid] = keyring.unwrap(
                _WrappedKey(
                    kid=kid, owner=owner, role=role, machine_name=machine, wrapped_key=wrapped
                )
            )
    return IssuerKeys(active=active, revoked=frozenset(revoked))


def run_issuer(db: Connection[TupleRow], keyring: EncryptionKeyring, uid: str) -> IssuerKey:
    """Unwrap the run owner's newest active user key for worker grants."""
    with db.cursor(row_factory=class_row(_WrappedKey)) as cursor:
        row = cursor.execute(
            """SELECT k.key_id AS kid,k.owner,k.role,k.machine_name,k.wrapped_key
               FROM runs r JOIN issuer_keys k ON k.owner=r.owner
               WHERE r.uid=%s AND k.role IN ('admin', 'member') AND k.revoked_at IS NULL
               ORDER BY k.created_at DESC,k.key_id LIMIT 1""",
            (uid,),
        ).fetchone()
    if row is None:
        raise DispatchRefused("run owner has no active admin or member key")
    return keyring.unwrap(row).key


def outbox_context(session: str, machine: str) -> bytes:
    """Bind a sealed dispatch to both the session and its recipient."""
    return json.dumps((session, machine)).encode()


def rewrap_keys(url: str | None) -> int:
    """Rewrap active issuers and open dispatch outboxes in one transaction."""
    keyring = configured_encryption_keyring(url)
    with _connect(url) as db:
        outboxes = db.execute(
            """SELECT id,machine,outbox FROM sessions
               WHERE outbox IS NOT NULL AND ended_at IS NULL AND refused_at IS NULL
               ORDER BY seq FOR UPDATE"""
        ).fetchall()
        for session, machine, sealed in outboxes:
            context = outbox_context(session, machine)
            data = keyring.open(sealed, context)
            if data is None:
                raise LauncherError(
                    f"could not open the outbox of session {session!r}. "
                    "Check ETUDE_SERVER_ENCRYPTION_KEY."
                )
            db.execute(
                "UPDATE sessions SET outbox=%s WHERE id=%s",
                (keyring.seal(data, context), session),
            )
        with db.cursor(row_factory=class_row(_WrappedKey)) as locked:
            rows = locked.execute(
                """SELECT key_id AS kid,owner,role,machine_name,wrapped_key
                   FROM issuer_keys WHERE revoked_at IS NULL ORDER BY key_id FOR UPDATE"""
            ).fetchall()
        with db.cursor() as cursor:
            cursor.executemany(
                "UPDATE issuer_keys SET wrapped_key=%s WHERE key_id=%s",
                [(keyring.wrap(keyring.unwrap(row)), row.kid) for row in rows],
            )
    return len(rows)


def revoke_key(url: str | None, kid: str) -> str:
    """Revoke the key and return its owner."""
    with _connect(url) as db:
        row: tuple[str] | None = db.execute(
            """UPDATE issuer_keys SET revoked_at=coalesce(revoked_at,now()) WHERE key_id=%s
               RETURNING owner""",
            (kid,),
        ).fetchone()
    if row is None:
        raise LauncherError(f"no issuer key {kid}")
    return row[0]


def list_keys(url: str | None) -> list[IssuerKeyInfo]:
    with _connect(url) as db:
        with db.cursor(row_factory=class_row(IssuerKeyInfo)) as cursor:
            return cursor.execute(
                """SELECT key_id AS kid,owner,role,machine_name,created_at,revoked_at FROM issuer_keys
               ORDER BY owner,created_at"""
            ).fetchall()
