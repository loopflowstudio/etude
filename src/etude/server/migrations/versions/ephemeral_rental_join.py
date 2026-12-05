"""Scope rental join tokens and record outbox delivery."""

from alembic import op

revision = "ephemeral_rental_join"
down_revision = "owned_machine_dispatch"


def upgrade() -> None:
    op.execute("""
        ALTER TABLE sessions ADD COLUMN admitted_at timestamptz,
            ADD COLUMN outbox_sha256 text,
            ADD COLUMN outbox_sent_at timestamptz;
        CREATE FUNCTION digest_session_outbox() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
            NEW.outbox_sha256 := encode(sha256(NEW.outbox), 'hex');
            RETURN NEW;
        END;
        $$;
        CREATE TRIGGER digest_session_outbox BEFORE INSERT OR UPDATE OF outbox ON sessions
            FOR EACH ROW EXECUTE FUNCTION digest_session_outbox();
        UPDATE sessions SET outbox_sha256=encode(sha256(outbox), 'hex')
            WHERE outbox IS NOT NULL AND ended_at IS NULL AND refused_at IS NULL;
        ALTER TABLE join_tokens
            ADD COLUMN session text REFERENCES sessions(id),
            ADD CONSTRAINT join_tokens_rental_scope CHECK (
                session IS NULL OR (machine_name IS NOT NULL AND pool IS NULL)
            );
        CREATE INDEX unused_rental_join_tokens ON join_tokens(session)
            WHERE session IS NOT NULL AND used_at IS NULL;
        CREATE INDEX active_issuer_keys_by_machine ON issuer_keys(machine_name)
            WHERE role='machine' AND revoked_at IS NULL;
    """)
