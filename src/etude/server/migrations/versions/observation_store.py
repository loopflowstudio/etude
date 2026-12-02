"""Retain pushed evidence, attempt observations, chart projections and reports."""

from alembic import op

revision = "observation_store"
down_revision = None


def upgrade() -> None:
    op.execute("""
        CREATE TABLE runs (
            uid text PRIMARY KEY,
            address text NOT NULL,
            experiment text NOT NULL,
            kind text,
            job text,
            latest_attempt_number bigint NOT NULL DEFAULT 0,
            -- The latest attempt's signed bucket root; NULL when its pool has no shared storage.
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
            outcome_attempt bigint,
            file_state text,
            attempt_state text,
            state text GENERATED ALWAYS AS (
                CASE
                    WHEN coalesce(attempt_state, 'running') IN ('running','finished')
                      AND outcome_attempt = latest_attempt_number AND file_state <> 'running' THEN file_state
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
    op.execute("""
        CREATE INDEX pending_projections ON runs(experiment,uid)
        WHERE published_rev < projection_rev OR projection_error IS NOT NULL
    """)
    op.execute("CREATE INDEX experiment_runs ON runs(experiment,address,first_push_at,uid)")
    op.execute("CREATE INDEX run_addresses ON runs(address)")
    op.execute("CREATE INDEX experiment_panels ON runs(experiment,panel_definition)")
    op.execute("""
        CREATE INDEX open_experiments ON runs(last_push_at,experiment)
        WHERE state IN ('running','setting_up')
    """)
    op.execute("""
        CREATE TABLE run_files (
            run_uid text NOT NULL REFERENCES runs(uid) ON DELETE CASCADE,
            key text NOT NULL, sha256 text NOT NULL, body bytea,
            attempt_number bigint NOT NULL, modified_at timestamptz NOT NULL,
            writer text, seq_first bigint, seq_last bigint, level bigint,
            checkpoint_ordinal bigint, checkpoint_attempt bigint,
            PRIMARY KEY (run_uid, key),
            CHECK (body IS NOT NULL OR writer IS NOT NULL)
        )
    """)
    op.execute("""
        CREATE INDEX run_writer_blocks ON run_files(run_uid, writer, seq_first, seq_last)
        WHERE writer IS NOT NULL
    """)
    op.execute("""
        CREATE INDEX run_checkpoint_ordinals ON run_files(run_uid,checkpoint_ordinal,checkpoint_attempt)
        WHERE checkpoint_ordinal IS NOT NULL
    """)
    op.execute("""
        CREATE TABLE run_objects (
            run_uid text NOT NULL REFERENCES runs(uid) ON DELETE CASCADE,
            key text NOT NULL, storage_root text NOT NULL, sha256 text NOT NULL,
            size_bytes bigint NOT NULL, attempt_number bigint NOT NULL,
            modified_at timestamptz NOT NULL,
            PRIMARY KEY (run_uid, key)
        )
    """)
    # Project the current checkpoint ordinal and any metric locator in the same snapshot.
    op.execute("""
        CREATE VIEW projected_run_files AS
        SELECT f.*,o.storage_root,o.size_bytes FROM run_files f
        LEFT JOIN run_objects o ON f.body IS NULL AND o.run_uid=f.run_uid AND o.key=f.key
        WHERE f.checkpoint_ordinal IS NULL OR NOT EXISTS (
            SELECT 1 FROM run_files c WHERE c.run_uid=f.run_uid
                AND c.checkpoint_ordinal=f.checkpoint_ordinal
                AND c.checkpoint_attempt>f.checkpoint_attempt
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
            -- Allocation number signed by the producer.
            number bigint NOT NULL,
            attempt_id text NOT NULL,
            producer_seq bigint NOT NULL DEFAULT 0,
            console_position bigint NOT NULL DEFAULT -1,
            finished boolean NOT NULL DEFAULT false,
            summary text,
            observation text,
            delivery jsonb,
            PRIMARY KEY (run_uid, number),
            UNIQUE (run_uid, attempt_id)
        )
    """)
    op.execute("""
        CREATE INDEX unresolved_delivery ON attempts(run_uid)
        WHERE delivery->'missing' <> '[]'::jsonb
    """)
    # Both a closing observation and a later receipt resolve against admitted
    # seals. An eval seal requires its exact key; metric compaction can cover a gap.
    op.execute("""
        CREATE FUNCTION resolve_delivery(uid text, prior jsonb, incoming jsonb)
        RETURNS jsonb LANGUAGE sql STABLE AS $$
            SELECT CASE WHEN prior IS NULL AND incoming IS NULL THEN NULL ELSE
                jsonb_build_object(
                    'selected', coalesce((prior->>'selected')::boolean, false)
                             OR coalesce((incoming->>'selected')::boolean, false),
                    'missing', coalesce(jsonb_agg(gap ORDER BY gap->>'key'), '[]'::jsonb)
                )
            END
            FROM (
                SELECT DISTINCT ON (gap->>'key') gap
                FROM jsonb_array_elements(
                    coalesce(prior->'missing', '[]'::jsonb)
                    || coalesce(incoming->'missing', '[]'::jsonb)
                ) AS entries(gap)
                WHERE CASE WHEN gap->>'writer' IS NULL THEN NOT EXISTS (
                    SELECT 1 FROM run_files WHERE run_uid=uid AND key=gap->>'key'
                ) ELSE NOT EXISTS (
                    SELECT 1 FROM run_files WHERE run_uid=uid AND writer=gap->>'writer'
                        AND seq_first<=(gap->>'first')::bigint
                        AND seq_last>=(gap->>'last')::bigint
                ) END
                ORDER BY gap->>'key', (gap->>'refused')::boolean DESC
            ) AS missing
        $$
    """)
    op.execute("""
        CREATE TABLE reports (
            experiment text PRIMARY KEY,
            html text NOT NULL,
            built_at timestamptz NOT NULL,
            declaration text NOT NULL,
            headline text,
            runs_label text NOT NULL,
            dependencies text[] NOT NULL,
            evidence jsonb NOT NULL
        )
    """)
