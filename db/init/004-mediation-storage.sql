BEGIN;

SELECT pg_advisory_xact_lock(802202602);

CREATE TABLE IF NOT EXISTS cdr_ingestion (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    run_id bigint NOT NULL REFERENCES cdr_generation_runs (id) ON DELETE CASCADE,
    file_name text NOT NULL,
    sha256 text NOT NULL CHECK (sha256 ~ '^[0-9a-f]{64}$'),
    received_at timestamptz NOT NULL,
    accepted bigint NOT NULL CHECK (accepted >= 0),
    rejected bigint NOT NULL CHECK (rejected >= 0),
    duplicates bigint NOT NULL CHECK (duplicates >= 0),
    UNIQUE (run_id, file_name)
);

-- Preserve the exact CSV record including quoting, embedded newlines and invalid bytes.
CREATE TABLE IF NOT EXISTS cdr_raw (
    file_id bigint NOT NULL REFERENCES cdr_ingestion (id) ON DELETE CASCADE,
    row_number bigint NOT NULL CHECK (row_number >= 2),
    raw_record bytea NOT NULL,
    is_duplicate boolean NOT NULL,
    PRIMARY KEY (file_id, row_number)
);

CREATE TABLE IF NOT EXISTS cdr_clean (
    file_id bigint NOT NULL,
    row_number bigint NOT NULL,
    record_id text NOT NULL,
    record_type text NOT NULL,
    served_imsi text NOT NULL,
    served_msisdn text NOT NULL,
    calling_number text NOT NULL,
    called_number text NOT NULL,
    start_time timestamptz NOT NULL,
    duration_sec bigint NOT NULL CHECK (duration_sec >= 0),
    cause_for_term text NOT NULL,
    mcc text NOT NULL,
    mnc text NOT NULL,
    lac text NOT NULL,
    cell_id text NOT NULL,
    recording_entity text NOT NULL,
    charging_id text NOT NULL,
    sequence_number bigint NOT NULL CHECK (sequence_number >= 1),
    partial_type text NOT NULL,
    ingest_time timestamptz NOT NULL,
    source_file text NOT NULL,
    roaming_flag boolean NOT NULL,
    partner_plmn text NOT NULL,
    PRIMARY KEY (file_id, row_number),
    FOREIGN KEY (file_id, row_number) REFERENCES cdr_raw ON DELETE CASCADE
);

CREATE INDEX IF NOT EXISTS cdr_clean_subscriber_time_idx
    ON cdr_clean (served_msisdn, start_time);

CREATE TABLE IF NOT EXISTS cdr_rejected (
    file_id bigint NOT NULL,
    row_number bigint NOT NULL,
    rejection_reason text NOT NULL CHECK (rejection_reason <> ''),
    PRIMARY KEY (file_id, row_number),
    FOREIGN KEY (file_id, row_number) REFERENCES cdr_raw ON DELETE CASCADE
);

COMMIT;
