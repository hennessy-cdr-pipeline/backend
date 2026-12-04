BEGIN;

-- Serialize the migration when several Compose runs start concurrently.
SELECT pg_advisory_xact_lock(802202602);

CREATE TABLE IF NOT EXISTS cdr_run_stages (
    run_id bigint NOT NULL REFERENCES cdr_generation_runs (id) ON DELETE CASCADE,
    stage text NOT NULL CHECK (stage IN ('generation', 'mediation')),
    status text NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'running', 'succeeded', 'failed', 'canceled')),
    attempt integer NOT NULL DEFAULT 0 CHECK (attempt >= 0),
    records_count bigint NOT NULL DEFAULT 0 CHECK (records_count >= 0),
    files_count bigint NOT NULL DEFAULT 0 CHECK (files_count >= 0),
    last_error text NOT NULL DEFAULT '',
    updated_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (run_id, stage)
);

INSERT INTO cdr_run_stages (run_id, stage, status, attempt, records_count, files_count)
SELECT r.id, 'generation', 'succeeded', 1, counts.records, counts.files
FROM cdr_generation_runs r
CROSS JOIN LATERAL (
    SELECT count(*) AS records, count(DISTINCT source_file) AS files
    FROM cdr_generated_records c WHERE c.run_id = r.id
) counts
WHERE NOT EXISTS (
    SELECT 1 FROM cdr_run_stages s WHERE s.run_id = r.id AND s.stage = 'generation'
)
ON CONFLICT (run_id, stage) DO NOTHING;

INSERT INTO cdr_run_stages (run_id, stage)
SELECT id, 'mediation' FROM cdr_generation_runs
WHERE NOT EXISTS (
    SELECT 1 FROM cdr_run_stages s WHERE s.run_id = cdr_generation_runs.id AND s.stage = 'mediation'
)
ON CONFLICT (run_id, stage) DO NOTHING;

COMMIT;
