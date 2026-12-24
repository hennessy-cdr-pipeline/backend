BEGIN;
SELECT pg_advisory_xact_lock(802202602);

-- A committed marker distinguishes a fresh database from an intentionally
-- empty catalog. The marker is written with the seed or a successful delete.
CREATE TABLE IF NOT EXISTS cdr_catalog_initialized (
    initialized boolean PRIMARY KEY CHECK (initialized)
);

-- A single ordering for catalog entries and the runs that use them. Existing
-- entries predate the first versioned run. Registration dates can be backdated.
CREATE SEQUENCE IF NOT EXISTS cdr_catalog_version_seq CACHE 1;
ALTER TABLE cdr_subscribers ADD COLUMN IF NOT EXISTS added_version bigint NOT NULL DEFAULT 0;
ALTER TABLE cdr_subscribers ALTER COLUMN added_version SET DEFAULT nextval('cdr_catalog_version_seq');
ALTER TABLE cdr_generation_runs ADD COLUMN IF NOT EXISTS catalog_version bigint;
CREATE INDEX IF NOT EXISTS cdr_runs_catalog_version_idx ON cdr_generation_runs (catalog_version)
    WHERE catalog_version IS NOT NULL;

-- Only subscribers removed after being used need a historical record.
-- Reusing the same MSISDN or IMSI starts a new, disjoint interval.
CREATE TABLE IF NOT EXISTS cdr_subscriber_history (
    msisdn text NOT NULL,
    imsi text NOT NULL,
    mcc text NOT NULL,
    mnc text NOT NULL,
    registration_date date NOT NULL,
    profile text NOT NULL,
    added_version bigint NOT NULL,
    removed_version bigint NOT NULL CHECK (removed_version > added_version),
    PRIMARY KEY (msisdn, added_version)
);

-- STABLE reads a single statement snapshot. No materialized list or session
-- is held across services. Unversioned imports use their own CSV directory.
CREATE OR REPLACE FUNCTION cdr_subscribers_for_run(p_run_id bigint)
RETURNS TABLE (msisdn text, imsi text, mcc text, mnc text, registration_date date, profile text)
LANGUAGE sql STABLE AS $$
    SELECT s.msisdn, s.imsi, s.mcc, s.mnc, s.registration_date, s.profile
    FROM cdr_generation_runs r
    JOIN cdr_subscribers s ON s.added_version <= r.catalog_version
    WHERE r.id = p_run_id
    UNION ALL
    SELECT h.msisdn, h.imsi, h.mcc, h.mnc, h.registration_date, h.profile
    FROM cdr_generation_runs r
    JOIN cdr_subscriber_history h
      ON h.added_version <= r.catalog_version AND r.catalog_version < h.removed_version
    WHERE r.id = p_run_id
    UNION ALL
    SELECT s.msisdn, s.imsi, s.mcc, s.mnc, s.registration_date, s.profile
    FROM cdr_generation_runs r
    JOIN cdr_run_subscribers s ON s.run_id = r.id
    WHERE r.id = p_run_id AND r.catalog_version IS NULL
$$;
COMMIT;
