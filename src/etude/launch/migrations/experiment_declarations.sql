-- after: ondemand_startup_allowance
CREATE TABLE experiment_declarations (
    experiment TEXT PRIMARY KEY NOT NULL,
    declared_at TEXT NOT NULL,
    body TEXT NOT NULL,
    pushed_at TEXT
);

CREATE INDEX pending_experiment_declarations ON experiment_declarations(experiment)
    WHERE pushed_at IS NULL;
