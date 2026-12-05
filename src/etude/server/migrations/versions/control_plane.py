"""Retain launcher configuration, allocation authority and spend in Postgres."""

from alembic import op

revision = "control_plane"
down_revision = "role_scoped_keys_and_join_tokens"


def upgrade() -> None:
    op.execute("""
        CREATE INDEX active_operator_keys_by_owner
            ON issuer_keys(owner, created_at DESC, key_id)
            WHERE role='operator' AND revoked_at IS NULL;
        CREATE TABLE storages (
            name text PRIMARY KEY,
            provider text NOT NULL CHECK (provider IN ('s3', 'r2')),
            bucket text NOT NULL,
            prefix text NOT NULL,
            region text,
            created_at timestamptz NOT NULL DEFAULT now(),
            updated_at timestamptz NOT NULL DEFAULT now(),
            CHECK ((provider = 's3' AND region IS NOT NULL AND region <> '')
                OR (provider = 'r2' AND region IS NULL))
        );
        CREATE TABLE providers (
            name text PRIMARY KEY,
            kind text NOT NULL,
            registry text NOT NULL,
            storage text NOT NULL REFERENCES storages(name),
            usd_per_unit numeric,
            created_at timestamptz NOT NULL DEFAULT now(),
            updated_at timestamptz NOT NULL DEFAULT now()
        );
        CREATE TABLE pools (
            name text PRIMARY KEY,
            off boolean NOT NULL DEFAULT false,
            startup_seconds double precision,
            delivery_seconds double precision,
            log_seconds double precision,
            slots integer NOT NULL CHECK (slots > 0),
            created_at timestamptz NOT NULL DEFAULT now(),
            updated_at timestamptz NOT NULL DEFAULT now()
        );
        CREATE TABLE ondemands (
            name text PRIMARY KEY,
            body jsonb NOT NULL,
            provider text GENERATED ALWAYS AS (body #>> '{template,provider}') STORED
                NOT NULL REFERENCES providers(name),
            storage text GENERATED ALWAYS AS (body ->> 'storage') STORED
                REFERENCES storages(name),
            offer jsonb,
            offer_observed_at timestamptz,
            created_at timestamptz NOT NULL DEFAULT now(),
            updated_at timestamptz NOT NULL DEFAULT now(),
            CHECK ((offer IS NULL) = (offer_observed_at IS NULL))
        );
        CREATE INDEX ondemands_by_provider ON ondemands(provider);
        CREATE TABLE limits (
            experiment text PRIMARY KEY,
            max_usd numeric NOT NULL CHECK (max_usd >= 0),
            set_at timestamptz NOT NULL,
            updated_by text
        );
        CREATE TABLE launcher_settings (name text PRIMARY KEY, value text NOT NULL);
        CREATE TABLE locks (
            supply text PRIMARY KEY,
            owner text NOT NULL,
            expires_at timestamptz NOT NULL
        );
        CREATE TABLE source_archives (
            sha256 text PRIMARY KEY CHECK (sha256 ~ '^[0-9a-f]{64}$'),
            body bytea NOT NULL,
            size_bytes integer GENERATED ALWAYS AS (octet_length(body)) STORED,
            created_at timestamptz NOT NULL DEFAULT now(),
            CHECK (size_bytes BETWEEN 1 AND 33554432)
        );
        -- The same archive may be staged into more than one storage.
        CREATE TABLE source_uploads (
            sha256 text REFERENCES source_archives(sha256) ON DELETE CASCADE,
            storage text REFERENCES storages(name),
            key text NOT NULL,
            uploaded_at timestamptz NOT NULL,
            PRIMARY KEY (sha256, storage, key)
        );
        CREATE INDEX source_uploads_by_storage ON source_uploads(storage);
        CREATE TABLE launches (
            id text PRIMARY KEY,
            body jsonb NOT NULL
        );
        CREATE TABLE launch_runs (
            launch text REFERENCES launches(id) ON DELETE CASCADE,
            run text NOT NULL,
            PRIMARY KEY (launch, run)
        );
        CREATE INDEX launch_runs_by_run ON launch_runs(run, launch);
        CREATE INDEX pending_launches ON launches(id)
            WHERE body ->> 'state' IN ('preparing', 'admitting');
        ALTER TABLE machines
            ADD COLUMN kind text NOT NULL DEFAULT 'joined'
                CHECK (kind IN ('joined', 'local', 'ssh', 'rented')),
            ADD COLUMN pool text REFERENCES pools(name) ON DELETE SET NULL,
            ADD COLUMN ondemand text REFERENCES ondemands(name),
            ADD COLUMN cost_usd numeric NOT NULL DEFAULT 0,
            ADD COLUMN expires_at timestamptz,
            ADD COLUMN provider text REFERENCES providers(name),
            ADD COLUMN address text,
            ADD COLUMN storage text REFERENCES storages(name),
            ADD COLUMN image jsonb;
        CREATE INDEX machines_by_pool ON machines(pool) WHERE pool IS NOT NULL;
        CREATE INDEX machines_by_ondemand ON machines(ondemand) WHERE ondemand IS NOT NULL;
        CREATE TABLE launcher_runs (
            seq bigint GENERATED ALWAYS AS IDENTITY UNIQUE,
            id text PRIMARY KEY,
            run_uid text UNIQUE NOT NULL REFERENCES runs(uid) ON DELETE CASCADE,
            job text,
            spec jsonb NOT NULL,
            seed bigint,
            pool text REFERENCES pools(name),
            rent text REFERENCES ondemands(name),
            created_at timestamptz NOT NULL,
            cancel_requested_at timestamptz,
            version bigint NOT NULL DEFAULT 1,
            autorun boolean NOT NULL,
            queued boolean NOT NULL,
            resume_after bigint NOT NULL DEFAULT 0,
            params jsonb NOT NULL,
            source jsonb,
            smoke jsonb NOT NULL,
            source_archive_sha256 text REFERENCES source_archives(sha256),
            CHECK (pool IS NOT NULL OR rent IS NOT NULL)
        );
        CREATE INDEX launcher_runs_by_pool ON launcher_runs(pool) WHERE pool IS NOT NULL;
        CREATE INDEX launcher_runs_by_rent ON launcher_runs(rent) WHERE rent IS NOT NULL;
        CREATE TABLE sessions (
            seq bigint GENERATED ALWAYS AS IDENTITY UNIQUE,
            id text PRIMARY KEY,
            machine text NOT NULL REFERENCES machines(name),
            planned_at timestamptz NOT NULL,
            claimed_at timestamptz,
            startup_deadline timestamptz,
            provider_id text,
            started_at timestamptz,
            refused_at timestamptz,
            refusal text,
            ended_at timestamptz,
            version bigint NOT NULL DEFAULT 1,
            autorun boolean NOT NULL,
            hardware jsonb,
            finish_requested_at timestamptz,
            terminate_requested_at timestamptz
        );
        CREATE INDEX sessions_by_machine ON sessions(machine);
        CREATE UNIQUE INDEX open_sessions_by_machine ON sessions(machine)
            WHERE ended_at IS NULL AND refused_at IS NULL;
        CREATE INDEX session_refusals ON sessions(machine, refused_at DESC)
            WHERE refusal IS NOT NULL;
        CREATE TABLE launch_sessions (
            launch text REFERENCES launches(id) ON DELETE CASCADE,
            session text REFERENCES sessions(id),
            acquired boolean NOT NULL,
            PRIMARY KEY (launch, session)
        );
        CREATE INDEX launch_sessions_by_session ON launch_sessions(session) WHERE acquired;
        CREATE TABLE rentals (
            machine text PRIMARY KEY REFERENCES machines(name),
            usd_per_hour numeric NOT NULL,
            cap_usd numeric NOT NULL,
            deadline timestamptz NOT NULL,
            kept boolean NOT NULL,
            billed_usd numeric NOT NULL,
            billed_through timestamptz,
            unit text NOT NULL,
            units_per_hour numeric,
            usd_per_unit numeric NOT NULL
        );
        CREATE TABLE launcher_attempts (
            id text PRIMARY KEY,
            run text NOT NULL REFERENCES launcher_runs(id),
            session text NOT NULL REFERENCES sessions(id),
            machine text NOT NULL REFERENCES machines(name),
            number bigint NOT NULL CHECK (number > 0),
            position integer NOT NULL,
            limit_seconds integer NOT NULL,
            limit_kind text NOT NULL,
            started_at timestamptz,
            finished_at timestamptz,
            outcome text,
            cause text,
            clocks jsonb NOT NULL DEFAULT '{}',
            outputs jsonb NOT NULL DEFAULT '[]',
            exit_code integer,
            version bigint NOT NULL DEFAULT 1,
            planned_at timestamptz,
            added boolean NOT NULL,
            prepared jsonb,
            tally jsonb,
            writers jsonb NOT NULL DEFAULT '[]',
            UNIQUE (run, number),
            UNIQUE (session, position)
        );
        CREATE UNIQUE INDEX open_attempt_by_run ON launcher_attempts(run) WHERE outcome IS NULL;
        CREATE INDEX open_attempts_by_session ON launcher_attempts(session) WHERE outcome IS NULL;
        CREATE INDEX open_attempts_by_machine ON launcher_attempts(machine) WHERE outcome IS NULL;
        CREATE TABLE billing_hours (
            rental_machine text REFERENCES rentals(machine) ON DELETE CASCADE,
            hour_start timestamptz,
            ondemand_name text NOT NULL REFERENCES ondemands(name),
            provider_kind text NOT NULL,
            experiment text NOT NULL,
            run text NOT NULL,
            usd numeric NOT NULL,
            unit text NOT NULL,
            units numeric,
            estimated boolean NOT NULL,
            source text NOT NULL CHECK (source IN ('rate', 'provider_bill')),
            updated_at timestamptz NOT NULL,
            PRIMARY KEY (rental_machine, hour_start, run)
        );
        CREATE INDEX billing_hours_experiment ON billing_hours(experiment, run);
        CREATE TABLE diagnostics (
            id text PRIMARY KEY,
            last_seen_at timestamptz NOT NULL,
            body jsonb NOT NULL
        );
        CREATE INDEX diagnostics_recent ON diagnostics(last_seen_at DESC, id DESC);
        CREATE INDEX diagnostics_by_supply
            ON diagnostics ((body ->> 'supply'), last_seen_at DESC, id DESC);
        CREATE TABLE log_streams (id text PRIMARY KEY, body jsonb NOT NULL);
        CREATE TABLE transfers (
            id text PRIMARY KEY,
            observed_at timestamptz NOT NULL,
            body jsonb NOT NULL
        );
        CREATE INDEX successful_deliveries ON transfers
            ((body ->> 'attempt'), observed_at DESC)
            WHERE (body ->> 'completed') = 'true'
              AND (body ->> 'status')::integer BETWEEN 200 AND 299
              AND (body ->> 'operation') IN ('PUT', 'POST');
        CREATE TABLE launcher_experiment_declarations (
            experiment text PRIMARY KEY,
            declared_at timestamptz NOT NULL,
            body text NOT NULL,
            pushed_at timestamptz
        );
    """)
