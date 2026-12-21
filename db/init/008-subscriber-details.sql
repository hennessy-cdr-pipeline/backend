BEGIN;
SELECT pg_advisory_xact_lock(802202602);

-- Older runs and short input directories do not contain these values.
ALTER TABLE cdr_run_subscribers
    ADD COLUMN IF NOT EXISTS registration_date date,
    ADD COLUMN IF NOT EXISTS profile text
        CHECK (profile IN ('private', 'business', 'light_user', 'roamer', 'heavy_user'));

COMMIT;
