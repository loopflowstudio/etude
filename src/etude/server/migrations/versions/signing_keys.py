"""Enroll issuers' Ed25519 public keys and bind each run to the owner that created it."""

from alembic import op

revision = "signing_keys"
down_revision = "observation_store"


def upgrade() -> None:
    op.execute("""
        CREATE TABLE signing_keys (
            -- The public key's fingerprint, as `etude.push.key_id` derives it.
            key_id text PRIMARY KEY,
            -- Who the runs belong to. An owner can have more than one key.
            owner text NOT NULL,
            public_key bytea NOT NULL UNIQUE,
            -- Storage-root prefixes its grants may name, with literal bucket keys;
            -- '*' allows any root.
            allowed_roots text[] NOT NULL,
            created_at timestamptz NOT NULL DEFAULT now(),
            revoked_at timestamptz
        )
    """)
    op.execute("ALTER TABLE runs ADD COLUMN owner text NOT NULL")
