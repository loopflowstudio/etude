"""Store optional outbound utilization telemetry on joined machine heartbeats."""

from alembic import op

revision = "machine_telemetry"
down_revision = "ephemeral_rental_join"


def upgrade() -> None:
    op.execute("ALTER TABLE machines ADD COLUMN telemetry jsonb")
