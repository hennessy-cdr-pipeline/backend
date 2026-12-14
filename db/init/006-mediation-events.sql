BEGIN;

SELECT pg_advisory_xact_lock(802202602);

CREATE INDEX IF NOT EXISTS cdr_clean_partial_order_idx
    ON cdr_clean (run_id, charging_id, sequence_number, file_id, row_number)
    WHERE partial_type <> 'NONE' AND record_type IN ('MOC', 'MTC');

-- Keep the physical CDRs for audit and recovery. Period and subscriber filters
-- belong on this view, after assembling the call across files and UTC dates.
CREATE OR REPLACE VIEW cdr_events AS
WITH records AS NOT MATERIALIZED (
    SELECT c.*, c.ingest_time - c.start_time > interval '6 hours' AS is_late
    FROM cdr_clean c
), numbered AS (
    SELECT run_id, charging_id, record_id, sequence_number, partial_type,
           duration_sec, cause_for_term, is_late,
           row_number() OVER sequence_order AS part_no,
           lag(sequence_number) OVER sequence_order AS previous_sequence,
           count(*) OVER chain AS part_count,
           max(sequence_number) OVER chain AS last_sequence
    FROM records
    WHERE partial_type <> 'NONE' AND record_type IN ('MOC', 'MTC')
    WINDOW chain AS (PARTITION BY run_id, charging_id),
           sequence_order AS (chain ORDER BY sequence_number, file_id, row_number)
), chains AS (
    SELECT run_id, charging_id,
           max(record_id) FILTER (WHERE part_no = 1) AS first_id,
           count(*) AS source_count,
           count(*) FILTER (WHERE is_late) AS late_count,
           -- Distinct record IDs can still claim the same sequence position.
           -- Count the first such position once and flag the malformed chain.
           count(DISTINCT sequence_number) AS distinct_parts,
           CAST(sum(duration_sec) FILTER (
               WHERE previous_sequence IS NULL OR previous_sequence <> sequence_number
           ) AS bigint) AS seconds,
           max(cause_for_term) FILTER (
               WHERE sequence_number = last_sequence AND partial_type = 'LAST'
                 AND (previous_sequence IS NULL OR previous_sequence <> sequence_number)
           ) AS last_cause,
           count(*) < 2 OR count(*) FILTER (
               WHERE sequence_number <> part_no
                  OR partial_type <> CASE
                      WHEN part_no = 1 THEN 'FIRST'
                      WHEN part_no = part_count THEN 'LAST'
                      ELSE 'INTERMEDIATE'
                  END
           ) > 0 AS incomplete
    FROM numbered
    GROUP BY run_id, charging_id
), events AS (
    SELECT c.run_id, c.record_id, c.charging_id, c.record_type,
           c.served_msisdn, c.served_imsi, c.calling_number, c.called_number,
           c.start_time, c.mcc, c.mnc, c.roaming_flag, c.partner_plmn,
           coalesce(p.seconds, c.duration_sec) AS duration_sec,
           CASE WHEN p.first_id IS NULL THEN c.cause_for_term
                ELSE coalesce(p.last_cause, 'PARTIAL_RECORD') END AS cause_for_term,
           coalesce(p.source_count, 1) AS source_record_count,
           CASE WHEN p.distinct_parts > 1 THEN p.distinct_parts ELSE 0 END AS partial_records_merged,
           coalesce(p.incomplete, false) AS partials_incomplete,
           coalesce(p.late_count, CASE WHEN c.is_late THEN 1 ELSE 0 END) AS late_records_included
    FROM records c
    JOIN cdr_run_stages m ON m.run_id = c.run_id
        AND m.stage = 'mediation' AND m.status = 'succeeded'
    LEFT JOIN chains p ON p.run_id = c.run_id AND p.charging_id = c.charging_id
        AND p.first_id = c.record_id
    WHERE c.partial_type = 'NONE' OR c.record_type NOT IN ('MOC', 'MTC')
       OR p.first_id IS NOT NULL
)
-- Append new columns so CREATE OR REPLACE also upgrades existing views.
SELECT run_id, record_id, charging_id, record_type, served_msisdn, served_imsi,
       calling_number, called_number, start_time, mcc, mnc, roaming_flag, partner_plmn,
       duration_sec, cause_for_term, source_record_count, partial_records_merged, partials_incomplete,
       CASE WHEN record_type IN ('MOC', 'MTC') AND NOT partials_incomplete
                 AND cause_for_term = 'UNSUCCESSFUL_ATTEMPT'
            THEN 1 ELSE 0 END AS failed_attempts,
       CASE WHEN record_type IN ('MOC', 'MTC')
                 AND (partials_incomplete OR cause_for_term <> 'UNSUCCESSFUL_ATTEMPT')
            THEN duration_sec ELSE 0 END AS voice_duration_sec,
       late_records_included
FROM events;

COMMIT;
