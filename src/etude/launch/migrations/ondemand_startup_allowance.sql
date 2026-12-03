-- after: experiment_limits
-- expands: baseline
-- export: ondemands
-- The baseline on-demand record already stores startup_seconds beside setup_seconds.
UPDATE ondemands
SET body = json_remove(body, '$.setup_seconds')
WHERE json_type(body, '$.setup_seconds') IS NOT NULL;
