"""Scope issuer keys and store digests for one-time machine admission."""

from alembic import op

revision = "role_scoped_keys_and_join_tokens"
down_revision = "machines"


def upgrade() -> None:
    op.execute("""
        ALTER TABLE issuer_keys
            ADD COLUMN role text NOT NULL DEFAULT 'operator'
                CHECK (role IN ('operator', 'machine', 'attempt')),
            ADD COLUMN machine_name text,
            ADD CONSTRAINT issuer_keys_machine_scope CHECK (
                (role = 'machine' AND machine_name IS NOT NULL AND machine_name <> '')
                OR (role <> 'machine' AND machine_name IS NULL)
            )
    """)
    op.execute("""
        CREATE TABLE join_tokens (
            token_hash text PRIMARY KEY CHECK (token_hash ~ '^sha384:[0-9a-f]{96}$'),
            owner text NOT NULL,
            machine_name text CHECK (machine_name IS NULL OR machine_name <> ''),
            pool text CHECK (pool IS NULL OR pool <> ''),
            expires_at timestamptz NOT NULL,
            used_at timestamptz,
            created_at timestamptz NOT NULL DEFAULT now()
        )
    """)
