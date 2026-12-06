"""Add structured editorial metadata and revisit triggers to cached reports."""

from alembic import op

revision = "report_metadata_and_revisit"
down_revision = "resource_vector_scheduling"


def upgrade() -> None:
    op.execute(
        """
        ALTER TABLE reports
            ADD COLUMN title text,
            ADD COLUMN summary text,
            ADD COLUMN verdict text,
            ADD COLUMN tags text[] NOT NULL DEFAULT ARRAY[]::text[],
            ADD COLUMN revisit text[] NOT NULL DEFAULT ARRAY[]::text[],
            ADD COLUMN has_narrative boolean NOT NULL DEFAULT false,
            ADD COLUMN colab_url text
        """
    )
    op.execute(
        """
        CREATE INDEX reports_verdict_idx ON reports(verdict)
        WHERE verdict IS NOT NULL
        """
    )
