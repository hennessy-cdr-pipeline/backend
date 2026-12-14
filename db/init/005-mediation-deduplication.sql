BEGIN;

SELECT pg_advisory_xact_lock(802202602);

-- Keep the source header for restoring rejected CSVs after a partial run.
ALTER TABLE cdr_ingestion ADD COLUMN IF NOT EXISTS csv_header text[];
ALTER TABLE cdr_raw ADD COLUMN IF NOT EXISTS duplicate_record_id text;

ALTER TABLE cdr_clean ADD COLUMN IF NOT EXISTS run_id bigint;
UPDATE cdr_clean c SET run_id = i.run_id
FROM cdr_ingestion i WHERE i.id = c.file_id AND c.run_id IS NULL;
ALTER TABLE cdr_clean ALTER COLUMN run_id SET NOT NULL;

CREATE UNIQUE INDEX IF NOT EXISTS cdr_clean_run_record_idx ON cdr_clean (run_id, record_id);
CREATE UNIQUE INDEX IF NOT EXISTS cdr_ingestion_run_file_id_idx ON cdr_ingestion (run_id, id);

DO $$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_constraint WHERE conrelid = 'cdr_clean'::regclass
                   AND conname = 'cdr_clean_run_file_fk') THEN
        ALTER TABLE cdr_clean ADD CONSTRAINT cdr_clean_run_file_fk
            FOREIGN KEY (run_id, file_id) REFERENCES cdr_ingestion (run_id, id) ON DELETE CASCADE;
    END IF;
END $$;

COMMIT;
