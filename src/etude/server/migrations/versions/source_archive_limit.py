"""Admit source archives up to the 64 MiB launch request limit."""

from alembic import op

revision = "source_archive_limit"
down_revision = "machine_telemetry"


def upgrade() -> None:
    op.execute("""
        ALTER TABLE source_archives DROP CONSTRAINT source_archives_size_bytes_check;
        ALTER TABLE source_archives
            ADD CONSTRAINT source_archives_size_bytes_check
            CHECK (size_bytes BETWEEN 1 AND 67108864);
    """)
