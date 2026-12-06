"""Let staged bytes expire independently of their digests and upload receipts."""

from alembic import op

revision = "retention_gc"
down_revision = "admin_member_roles_and_cleanup"


def upgrade() -> None:
    op.execute("""
        CREATE INDEX launcher_runs_by_source_archive ON launcher_runs(source_archive_sha256)
            WHERE source_archive_sha256 IS NOT NULL;
        CREATE INDEX transfers_by_observed_at ON transfers(observed_at, id);
        ALTER TABLE launcher_runs DROP CONSTRAINT launcher_runs_source_archive_sha256_fkey;
        ALTER TABLE source_uploads DROP CONSTRAINT source_uploads_sha256_fkey;
    """)
