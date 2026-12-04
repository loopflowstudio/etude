"""Keep the latest announcement from each machine that joins the server."""

from alembic import op

revision = "machine_registry"
down_revision = "initial_server_experiments"


def upgrade() -> None:
    # Liveness and runs are derived on read: seen_at and ended_at give online,
    # stale and offline; runs.machine = name gives busy.
    op.execute("""
        CREATE TABLE machines (
            name text PRIMARY KEY,
            labels text[] NOT NULL DEFAULT ARRAY[]::text[],
            hardware jsonb NOT NULL DEFAULT '{}'::jsonb,
            joined_at timestamptz NOT NULL DEFAULT now(),
            seen_at timestamptz NOT NULL DEFAULT now(),
            ended_at timestamptz
        )
    """)
