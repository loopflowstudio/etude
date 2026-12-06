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
    # Pin the console's source for each started session, even if its pool later changes storage.
    # A machine enters a pool only by joining, so a `local` or `ssh` row (only
    # development fixtures made them) becomes a joined machine that has not yet
    # sent a heartbeat.
    op.execute("""
        UPDATE machines SET kind = 'joined' WHERE kind IN ('local', 'ssh');
        ALTER TABLE machines
            DROP CONSTRAINT machines_kind_check,
            ADD CONSTRAINT machines_kind_check CHECK (kind IN ('joined', 'rented')),
            ADD COLUMN off boolean NOT NULL DEFAULT false;
        ALTER TABLE pools ADD COLUMN storage text REFERENCES storages(name);
        ALTER TABLE sessions
            ADD COLUMN outbox bytea,
            ADD COLUMN report jsonb,
            ADD COLUMN reported_at timestamptz,
            ADD COLUMN pushed_console boolean NOT NULL DEFAULT false,
            ADD COLUMN storage text REFERENCES storages(name);
        -- Before joined dispatch only rentals had a bucket journal.
        UPDATE sessions s SET storage=coalesce(m.storage,o.storage,p.storage)
        FROM machines m
        LEFT JOIN ondemands o ON o.name=m.ondemand
        LEFT JOIN providers p ON p.name=m.provider
        WHERE s.machine=m.name AND m.kind='rented';
        CREATE INDEX sessions_by_storage ON sessions(storage) WHERE storage IS NOT NULL;
        ALTER TABLE attempts ADD COLUMN observed_at timestamptz;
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
        CREATE INDEX diagnostics_by_launch ON diagnostics ((body ->> 'launch'));
        CREATE INDEX diagnostics_by_session ON diagnostics ((body ->> 'session'));
        CREATE INDEX transfers_by_run ON transfers ((body ->> 'run'))
            WHERE body ->> 'run' IS NOT NULL;
        CREATE INDEX shared_transfers_by_session ON transfers ((body ->> 'session'))
            WHERE body ->> 'run' IS NULL;
        CREATE INDEX transfers_by_machine ON transfers ((nullif(body ->> 'machine','')))
            WHERE nullif(body ->> 'machine','') IS NOT NULL;
        CREATE INDEX unattributed_transfers_by_session ON transfers ((body ->> 'session'))
            WHERE nullif(body ->> 'machine','') IS NULL;
    """)
