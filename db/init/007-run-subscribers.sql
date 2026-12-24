BEGIN;
SELECT pg_advisory_xact_lock(802202602);

CREATE TABLE IF NOT EXISTS cdr_run_subscribers (
    run_id bigint NOT NULL REFERENCES cdr_generation_runs(id) ON DELETE CASCADE,
    msisdn text NOT NULL,
    imsi text NOT NULL,
    mcc text NOT NULL CHECK (mcc ~ '^[0-9]{3}$'),
    mnc text NOT NULL CHECK (mnc ~ '^[0-9]{2,3}$'),
    PRIMARY KEY (run_id, msisdn)
);

-- Pre-migration runs have no subscriber file in PostgreSQL. Only known
-- numbers can be recovered. The model's home network is 250/01.
-- Compose replays this migration. Once catalog versions exist, missing
-- per-run rows are intentional and must never be recreated from CDRs.
DO $$
BEGIN
    IF to_regprocedure('cdr_subscribers_for_run(bigint)') IS NULL THEN
        INSERT INTO cdr_run_subscribers (run_id, msisdn, imsi, mcc, mnc)
        SELECT c.run_id, c.served_msisdn, min(c.served_imsi), '250', '01'
        FROM cdr_clean c
        JOIN cdr_run_stages m ON m.run_id=c.run_id AND m.stage='mediation' AND m.status='succeeded'
        WHERE NOT EXISTS (SELECT FROM cdr_run_subscribers s WHERE s.run_id=c.run_id)
        GROUP BY c.run_id, c.served_msisdn;
    END IF;
END $$;

CREATE INDEX IF NOT EXISTS cdr_raw_duplicate_file_idx
    ON cdr_raw (file_id, duplicate_record_id) WHERE duplicate_record_id IS NOT NULL;
COMMIT;
