"""Expire cached evaluation cards that used one panel per job."""

from alembic import op

revision = "unified_card_charts"
down_revision = "initial_server_experiments"


def upgrade() -> None:
    # Keep the last report HTML available while its card is rebuilt from evidence.
    op.execute(
        "UPDATE reports SET card_chart=NULL, evidence='{}'::jsonb WHERE card_chart IS NOT NULL"
    )
