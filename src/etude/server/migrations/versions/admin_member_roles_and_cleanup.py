"""Scope issuer keys and retire the old two-phase launch schema."""

from alembic import op

revision = "admin_member_roles_and_cleanup"
down_revision = "ephemeral_rental_join"


def upgrade() -> None:
    op.execute("""
        DROP INDEX active_operator_keys_by_owner;
        ALTER TABLE issuer_keys DROP CONSTRAINT issuer_keys_role_check;
        UPDATE issuer_keys
            SET role = CASE role WHEN 'operator' THEN 'admin' WHEN 'attempt' THEN 'member'
                                ELSE role END,
                revoked_at = coalesce(revoked_at, now())
            WHERE revoked_at IS NULL OR role IN ('operator', 'attempt');
        ALTER TABLE issuer_keys
            ALTER COLUMN role SET DEFAULT 'member',
            ADD CONSTRAINT issuer_keys_role_check CHECK (role IN ('admin', 'member', 'machine'));
        CREATE INDEX active_user_keys_by_owner ON issuer_keys(owner, created_at DESC, key_id)
            WHERE role IN ('admin', 'member') AND revoked_at IS NULL;

        DROP TABLE launcher_experiment_declarations, launch_sessions;
        DROP INDEX pending_launches;
        UPDATE launches SET body = CASE
            WHEN body ->> 'state' IN ('preparing', 'admitting')
                THEN jsonb_set(body - 'expires_at', '{state}', '"failed"')
            ELSE body - 'expires_at'
        END
        WHERE body ? 'expires_at' OR body ->> 'state' IN ('preparing', 'admitting');
    """)
