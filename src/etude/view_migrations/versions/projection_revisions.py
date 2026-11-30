"""Track chart revisions separately from report evidence revisions."""

from alembic import op

revision = "projection_revisions"
down_revision = "hosted_view"


def upgrade() -> None:
    op.execute("ALTER TABLE runs ADD COLUMN projection_rev bigint NOT NULL DEFAULT 0")
    op.execute("UPDATE runs SET projection_rev=accepted_rev WHERE accepted_rev>0")
    op.execute("DROP INDEX pending_projections")
    op.execute("CREATE INDEX experiment_panels ON runs(experiment,panel_definition)")
