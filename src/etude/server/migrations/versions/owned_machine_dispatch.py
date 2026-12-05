"""Hand joined machines their sessions through Postgres and keep what each host reports."""

from alembic import op

revision = "owned_machine_dispatch"
down_revision = "control_plane"


def upgrade() -> None:
    # `outbox` is the session's `etude.launch.schemas.Outbox`, sealed under
    # ETUDE_SERVER_ENCRYPTION_KEY because it carries attempt grants. Only the
    # provisioner writes it; Web unseals it for the machine's heartbeat reply.
    # `report` is the host's last `SessionReport`; `reported_at` starts when
    # the outbox is written, so a host that never answers reads as gone.
    # A pool's `storage` holds its runs' folders, so they can move between its
    # machines; its machines then speak the bucket journal as rentals do.
    op.execute("""
        ALTER TABLE machines ADD COLUMN off boolean NOT NULL DEFAULT false;
        ALTER TABLE pools ADD COLUMN storage text REFERENCES storages(name);
        ALTER TABLE sessions
            ADD COLUMN outbox bytea,
            ADD COLUMN report jsonb,
            ADD COLUMN reported_at timestamptz;
        CREATE TABLE rental_requests (
            id text PRIMARY KEY,
            ondemand text NOT NULL REFERENCES ondemands(name),
            hours double precision NOT NULL CHECK (hours > 0),
            max_usd numeric CHECK (max_usd >= 0),
            requested_at timestamptz NOT NULL,
            taken_at timestamptz,
            machine text REFERENCES machines(name),
            refusal text,
            settled_at timestamptz,
            CHECK (machine IS NULL OR refusal IS NULL),
            CHECK ((settled_at IS NULL) = (machine IS NULL AND refusal IS NULL))
        );
        CREATE INDEX rental_requests_unsettled ON rental_requests(requested_at)
            WHERE settled_at IS NULL;
    """)
