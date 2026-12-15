-- Map a duplicate of any fragment to the same leading record as cdr_events.
-- Count duplicates before joining so they never multiply event durations.
WITH duplicate_events AS (
    SELECT CASE WHEN c.partial_type <> 'NONE' AND c.record_type IN ('MOC','MTC')
           THEN (SELECT first_part.record_id FROM cdr_clean first_part
                 WHERE first_part.run_id = c.run_id AND first_part.charging_id = c.charging_id
                   AND first_part.partial_type <> 'NONE' AND first_part.record_type IN ('MOC','MTC')
                 ORDER BY first_part.sequence_number, first_part.file_id, first_part.row_number LIMIT 1)
           ELSE c.record_id END AS event_id, count(*) AS skipped
    FROM cdr_raw d
    JOIN cdr_ingestion i ON i.id = d.file_id
    JOIN cdr_clean c ON c.run_id = i.run_id AND c.record_id = d.duplicate_record_id
    WHERE i.run_id = $1 AND d.duplicate_record_id IS NOT NULL
    GROUP BY 1
), selected AS (
    SELECT e.*, d.skipped, overlay(e.partner_plmn placing '-' from 4 for 0) AS partner
    FROM cdr_events e
    LEFT JOIN duplicate_events d ON d.event_id = e.record_id
    WHERE e.run_id = $1 AND e.served_msisdn = $2
      AND ($3::timestamptz IS NULL OR e.start_time >= $3)
      AND ($4::timestamptz IS NULL OR e.start_time < $4)
      AND ($5::text = '' OR $5 = CASE WHEN e.record_type IN ('MOC','MTC') THEN 'voice' ELSE 'sms' END)
      AND ($6::text = '' OR $6 = CASE WHEN e.record_type IN ('MTC','SMS_MT') THEN 'incoming' ELSE 'outgoing' END)
      AND ($7::boolean IS NULL OR e.roaming_flag = $7)
), totals AS (
    SELECT count(*) FILTER (WHERE record_type='MTC'),
           coalesce(sum(voice_duration_sec) FILTER (WHERE record_type='MTC'),0),
           count(*) FILTER (WHERE record_type='MOC'),
           coalesce(sum(voice_duration_sec) FILTER (WHERE record_type='MOC'),0),
           coalesce(sum(failed_attempts),0),
           count(*) FILTER (WHERE record_type='SMS_MT'),
           count(*) FILTER (WHERE record_type='SMS_MO'),
           count(*) FILTER (WHERE roaming_flag),
           coalesce(sum(voice_duration_sec) FILTER (WHERE roaming_flag),0),
           coalesce(array_agg(DISTINCT partner ORDER BY partner) FILTER (WHERE roaming_flag), ARRAY[]::text[]),
           coalesce(sum(source_record_count),0), coalesce(sum(skipped),0),
           coalesce(sum(partial_records_merged),0), coalesce(bool_or(partials_incomplete), false),
           coalesce(sum(late_records_included),0)
    FROM selected
)
SELECT (SELECT count(*)=2 FROM cdr_run_stages
        WHERE run_id=r.id AND stage IN ('generation','mediation') AND status='succeeded'),
       coalesce(s.mcc,''), coalesce(s.mnc,''), totals.*
FROM cdr_generation_runs r
LEFT JOIN cdr_run_subscribers s ON s.run_id=r.id AND s.msisdn=$2
CROSS JOIN totals
WHERE r.id=$1
