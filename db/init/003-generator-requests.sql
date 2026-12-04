BEGIN;

SELECT pg_advisory_xact_lock(802202602);

ALTER TABLE cdr_generation_runs
    ADD COLUMN IF NOT EXISTS request_id text,
    ADD COLUMN IF NOT EXISTS request_config jsonb;

CREATE UNIQUE INDEX IF NOT EXISTS cdr_generation_runs_request_id_idx
    ON cdr_generation_runs (request_id);

COMMIT;
