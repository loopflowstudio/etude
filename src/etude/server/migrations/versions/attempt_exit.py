"""Retain controller exits independently of worker observations."""

from alembic import op

revision = "attempt_exit"
down_revision = "signing_keys"


def upgrade() -> None:
    op.execute("ALTER TABLE attempts ADD COLUMN controller_exit jsonb")


def downgrade() -> None:
    op.execute("ALTER TABLE attempts DROP COLUMN controller_exit")
