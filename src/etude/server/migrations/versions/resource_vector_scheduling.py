"""Store supply capacity and freeze each attempt's resource reservation."""

from alembic import op

revision = "resource_vector_scheduling"
down_revision = "admin_member_roles_and_cleanup"


def upgrade() -> None:
    op.execute("""
        ALTER TABLE pools ADD COLUMN capacity jsonb, ALTER COLUMN slots SET DEFAULT 1;
        UPDATE ondemands SET body=body - 'slots' WHERE body ? 'slots';
        ALTER TABLE launcher_attempts ADD COLUMN resources jsonb,
            ADD COLUMN cost_weight numeric NOT NULL DEFAULT 1 CHECK (cost_weight > 0);
    """)
