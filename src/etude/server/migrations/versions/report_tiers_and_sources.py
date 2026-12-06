"""Add report tiers (milestone, digest, experiment) and synthesis source lineage."""

from alembic import op

revision = "report_tiers_and_sources"
down_revision = "report_metadata_and_revisit"


def upgrade() -> None:
    op.execute(
        """
        ALTER TABLE reports
            ADD COLUMN tier text NOT NULL DEFAULT 'experiment',
            ADD COLUMN sources text[] NOT NULL DEFAULT ARRAY[]::text[]
        """
    )
    op.execute("CREATE INDEX reports_tier_idx ON reports(tier)")
    op.execute("CREATE INDEX reports_sources_idx ON reports USING gin(sources)")
