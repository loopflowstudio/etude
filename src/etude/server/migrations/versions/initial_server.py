"""Create the Etude Server schema for signing keys, evidence and projections."""

from alembic import op

revision = "initial_server"
down_revision = None


def upgrade() -> None:
    op.execute("""
        CREATE TABLE signing_keys (
            -- The public key's fingerprint, as `etude.push.key_id` derives it.
            key_id text PRIMARY KEY,
            -- Who the runs belong to. An owner can have more than one key.
            owner text NOT NULL,
            public_key bytea NOT NULL UNIQUE,
            -- Storage-root prefixes the server may read for the key's evaluation objects;
            -- '*' allows any root.
            allowed_roots text[] NOT NULL,
            created_at timestamptz NOT NULL DEFAULT now(),
            revoked_at timestamptz
        )
    """)
    op.execute("""
        CREATE TABLE runs (
            uid text PRIMARY KEY,
            owner text NOT NULL,
            address text NOT NULL,
            experiment text NOT NULL,
            kind text,
            -- Non-NULL once the run declaration has arrived.
            job text,
            latest_attempt_number bigint NOT NULL DEFAULT 0,
            -- The first storage root named when the latest attempt registers or accepts a file.
            storage_root text,
            accepted_rev bigint NOT NULL DEFAULT 0,
            projection_rev bigint NOT NULL DEFAULT 0,
            published_rev bigint NOT NULL DEFAULT 0,
            first_push_at timestamptz NOT NULL DEFAULT now(),
            last_push_at timestamptz NOT NULL DEFAULT now(),
            last_progress_at timestamptz,
            projection_error text,
            -- Why the latest attempt's last evaluation block could not be read from storage.
            block_error text,
            file_state text,
            attempt_state text,
            state text GENERATED ALWAYS AS (
                CASE
                    WHEN coalesce(attempt_state, 'running') IN ('running','finished')
                      AND file_state <> 'running' THEN file_state
                    ELSE coalesce(attempt_state, 'running')
                END
            ) STORED,
            machine text,
            -- The latest attempt's AttemptProgress; cleared when a newer attempt starts.
            attempt_progress jsonb,
            -- Sealed {clock: value}; NULL for evaluations and before the first block.
            reached jsonb,
            continuation jsonb,
            pace jsonb,
            headline text,
            latest text,
            panel_order integer,
            run_clock text,
            panel_definition text
        )
    """)
    op.execute("CREATE INDEX experiment_runs ON runs(experiment,address,first_push_at,uid)")
    op.execute("CREATE INDEX run_addresses ON runs(address)")
    op.execute("""
        CREATE INDEX open_experiments ON runs(last_push_at,experiment)
        WHERE state IN ('running','setting_up')
    """)
    op.execute("""
        CREATE TABLE run_files (
            run_uid text NOT NULL REFERENCES runs(uid) ON DELETE CASCADE,
            key text NOT NULL, sha256 text NOT NULL, body bytea NOT NULL,
            modified_at timestamptz NOT NULL,
            writer text, seq_first bigint, seq_last bigint, level bigint,
            PRIMARY KEY (run_uid, key)
        )
    """)
    op.execute("""
        CREATE INDEX run_writer_blocks ON run_files(run_uid, writer, seq_first, seq_last)
        WHERE writer IS NOT NULL
    """)
    op.execute("""
        CREATE TABLE run_objects (
            run_uid text NOT NULL REFERENCES runs(uid) ON DELETE CASCADE,
            key text NOT NULL, storage_root text NOT NULL, sha256 text NOT NULL,
            size_bytes bigint NOT NULL,
            modified_at timestamptz NOT NULL,
            PRIMARY KEY (run_uid, key)
        )
    """)
    op.execute("""
        CREATE TABLE run_charts (
            run_uid text PRIMARY KEY REFERENCES runs(uid) ON DELETE CASCADE,
            overview text NOT NULL, payload text NOT NULL, checkpoints text
        )
    """)
    op.execute("""
        CREATE TABLE attempts (
            run_uid text NOT NULL REFERENCES runs(uid) ON DELETE CASCADE,
            -- Controller allocation or ordering assigned on first local push.
            number bigint NOT NULL,
            attempt_id text NOT NULL,
            producer_seq bigint NOT NULL DEFAULT 0,
            console_position bigint NOT NULL DEFAULT -1,
            finished boolean NOT NULL DEFAULT false,
            summary text,
            observation jsonb,
            controller_exit jsonb,
            PRIMARY KEY (run_uid, number),
            UNIQUE (run_uid, attempt_id)
        )
    """)
    op.execute("""
        CREATE TABLE reports (
            experiment text PRIMARY KEY,
            html text NOT NULL,
            built_at timestamptz NOT NULL,
            declaration text NOT NULL,
            headline text,
            card_chart text,
            runs_label text NOT NULL,
            dependencies text[] NOT NULL,
            evidence jsonb NOT NULL
        )
    """)
