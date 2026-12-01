"""Store continuation and pace alongside the published run projection."""

from alembic import op

revision = "run_progress"
down_revision = "hosted_view"


def upgrade() -> None:
    op.execute("""
        ALTER TABLE runs
          ADD COLUMN source_key jsonb,
          ADD COLUMN continuation jsonb,
          ADD COLUMN pace jsonb
    """)
    op.execute("""
        CREATE INDEX run_sources ON runs(experiment,source_key)
        INCLUDE(address) WHERE source_key IS NOT NULL
    """)
    # Startup projects retained evidence through the same reader as new pushes.
    op.execute("""
        UPDATE runs SET projection_rev=projection_rev+1
        WHERE published_rev>0 AND kind IS DISTINCT FROM 'evaluation'
    """)
    # Rebuild reports with the new member discovery, retaining old HTML on failure.
    op.execute("UPDATE reports SET evidence='null'::jsonb")
