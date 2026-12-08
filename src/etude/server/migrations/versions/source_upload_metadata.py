"""Keep source identity after the inline staging bytes are pruned."""

from alembic import op

revision = "source_upload_metadata"
down_revision = "report_tiers_and_sources"


def upgrade() -> None:
    op.execute(
        """
        ALTER TABLE launcher_runs ADD COLUMN source_archive_size_bytes integer
            CHECK (source_archive_size_bytes BETWEEN 1 AND 67108864);
        ALTER TABLE source_uploads ADD COLUMN size_bytes integer
            CHECK (size_bytes BETWEEN 1 AND 67108864);

        -- Old Web writers can resume onto a different inline archive without
        -- updating the size. Its staged bytes already own the correct length.
        CREATE FUNCTION reconcile_source_archive_size() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
            NEW.source_archive_size_bytes := COALESCE(
                (SELECT size_bytes FROM source_archives WHERE sha256=NEW.source_archive_sha256),
                CASE WHEN NEW.source_archive_sha256 IS NOT NULL
                     THEN NEW.source_archive_size_bytes END
            );
            RETURN NEW;
        END;
        $$;
        CREATE TRIGGER reconcile_source_archive_size
            BEFORE UPDATE OF source_archive_sha256 ON launcher_runs FOR EACH ROW
            WHEN (OLD.source_archive_sha256 IS DISTINCT FROM NEW.source_archive_sha256
                  AND OLD.source_archive_size_bytes IS NOT NULL
                  AND OLD.source_archive_size_bytes IS NOT DISTINCT FROM NEW.source_archive_size_bytes)
            EXECUTE FUNCTION reconcile_source_archive_size();
        """
    )
