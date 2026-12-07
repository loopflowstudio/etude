"""Fence offer writes against changes to an on-demand's settings."""

from alembic import op

revision = "ondemand_revision"
down_revision = "report_tiers_and_sources"


def upgrade() -> None:
    op.execute("""
        ALTER TABLE ondemands ADD COLUMN revision bigint NOT NULL DEFAULT 0;

        CREATE FUNCTION advance_ondemand_revision() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
            NEW.revision := OLD.revision + 1;
            RETURN NEW;
        END;
        $$;

        CREATE TRIGGER revise_ondemand BEFORE UPDATE OF body ON ondemands
            FOR EACH ROW WHEN (OLD.body IS DISTINCT FROM NEW.body)
            EXECUTE FUNCTION advance_ondemand_revision();
    """)
