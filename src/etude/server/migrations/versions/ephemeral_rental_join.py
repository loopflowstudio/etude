"""Bind rental join tokens to the sessions for which they were issued."""

from alembic import op

revision = "ephemeral_rental_join"
down_revision = "owned_machine_dispatch"


def upgrade() -> None:
    op.execute("""
        ALTER TABLE join_tokens
            ADD COLUMN session text REFERENCES sessions(id),
            ADD CONSTRAINT join_tokens_rental_scope CHECK (
                session IS NULL OR (machine_name IS NOT NULL AND pool IS NULL)
            );
        CREATE UNIQUE INDEX unused_rental_join_token ON join_tokens(session)
            WHERE session IS NOT NULL AND used_at IS NULL;
        CREATE INDEX active_issuer_keys_by_machine ON issuer_keys(machine_name)
            WHERE role='machine' AND revoked_at IS NULL;
    """)
