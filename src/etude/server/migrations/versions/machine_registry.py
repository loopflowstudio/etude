"""Keep the latest announcement from each machine that joins the server."""

from alembic import op

revision = "machine_registry"
down_revision = "observation_store"


def upgrade() -> None:
    op.execute("""
        CREATE TABLE machines (
            machine_id text PRIMARY KEY,
            name text NOT NULL,
            provider text NOT NULL DEFAULT 'self-hosted',
            pool text,
            labels text[] NOT NULL DEFAULT ARRAY[]::text[],
            hardware jsonb NOT NULL DEFAULT '{}'::jsonb,
            ephemeral boolean NOT NULL DEFAULT false,
            hourly_rate numeric(10, 4),
            state text NOT NULL DEFAULT 'online' CHECK (state IN ('online', 'draining', 'offline')),
            active_runs jsonb NOT NULL DEFAULT '[]'::jsonb,
            registered_at timestamptz NOT NULL DEFAULT now(),
            last_heartbeat_at timestamptz NOT NULL DEFAULT now(),
            ended_at timestamptz
        )
    """)
    op.execute("CREATE INDEX machines_name ON machines(name)")
