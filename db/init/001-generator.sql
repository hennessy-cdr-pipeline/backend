CREATE TABLE cdr_generation_runs (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    seed bigint NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE cdr_generated_records (
    run_id bigint NOT NULL REFERENCES cdr_generation_runs (id) ON DELETE CASCADE,
    row_number bigint NOT NULL,
    record_id text NOT NULL,
    record_type text NOT NULL,
    served_imsi text NOT NULL,
    served_msisdn text NOT NULL,
    calling_number text NOT NULL,
    called_number text NOT NULL,
    start_time timestamptz NOT NULL,
    duration_sec integer NOT NULL,
    cause_for_term text NOT NULL,
    mcc text NOT NULL,
    mnc text NOT NULL,
    lac text NOT NULL,
    cell_id text NOT NULL,
    recording_entity text NOT NULL,
    charging_id text NOT NULL,
    sequence_number integer NOT NULL,
    partial_type text NOT NULL,
    ingest_time timestamptz NOT NULL,
    source_file text NOT NULL,
    roaming_flag boolean NOT NULL,
    partner_plmn text NOT NULL,
    PRIMARY KEY (run_id, row_number)
);
