BEGIN;
SELECT pg_advisory_xact_lock(802202602);

-- The live directory is independent of historical cdr_run_subscribers.
CREATE TABLE IF NOT EXISTS cdr_subscribers (
    msisdn text PRIMARY KEY CHECK (msisdn ~ '^7[0-9]{10}$'),
    imsi text NOT NULL UNIQUE CHECK (imsi ~ '^[0-9]{1,15}$'),
    mcc text NOT NULL DEFAULT '250' CHECK (mcc ~ '^[0-9]{3}$'),
    mnc text NOT NULL DEFAULT '01' CHECK (mnc ~ '^[0-9]{2,3}$'),
    registration_date date NOT NULL DEFAULT ((now() AT TIME ZONE 'Europe/Moscow')::date),
    profile text NOT NULL DEFAULT 'private'
        CHECK (profile IN ('private','business','light_user','roamer','heavy_user'))
);

-- Use keyset pagination even if many CDRs have the same timestamp.
CREATE INDEX IF NOT EXISTS cdr_clean_event_page_idx
    ON cdr_clean (run_id, start_time, record_id);
COMMIT;
