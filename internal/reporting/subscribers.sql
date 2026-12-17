
WITH report_run AS (
    SELECT r.id, count(s.stage) = 2 AS ready
    FROM cdr_generation_runs r
    LEFT JOIN cdr_run_stages s ON s.run_id = r.id
        AND s.stage IN ('generation', 'mediation')
        AND s.status = 'succeeded'
    WHERE $1::bigint = 0 OR r.id = $1
    GROUP BY r.id
    HAVING $1 <> 0 OR count(s.stage) = 2
    ORDER BY r.id DESC
    LIMIT 1
),

duplicate_events AS (
    SELECT CASE
        WHEN c.partial_type <> 'NONE'
            AND c.record_type IN ('MOC', 'MTC')
        THEN (
            SELECT first_part.record_id
            FROM cdr_clean first_part
            WHERE first_part.run_id = c.run_id
                AND first_part.charging_id = c.charging_id
                AND first_part.partial_type <> 'NONE'
                AND first_part.record_type IN ('MOC', 'MTC')
            ORDER BY first_part.sequence_number,
                     first_part.file_id,
                     first_part.row_number
            LIMIT 1
        )
        ELSE c.record_id
    END AS event_id,
    count(*) AS skipped
    FROM cdr_raw d
    JOIN cdr_ingestion i ON i.id = d.file_id
    JOIN cdr_clean c ON c.run_id = i.run_id
        AND c.record_id = d.duplicate_record_id
    WHERE i.run_id = (SELECT id FROM report_run)
        AND d.duplicate_record_id IS NOT NULL
    GROUP BY 1
),

selected AS (
    SELECT e.*, d.skipped,
        overlay(
            e.partner_plmn placing '-' from 4 for 0
        ) AS partner
    FROM cdr_events e
    LEFT JOIN duplicate_events d
        ON d.event_id = e.record_id
    WHERE e.run_id = (SELECT id FROM report_run)
        AND e.start_time >= $2::timestamptz
        AND e.start_time < $3::timestamptz
        AND (
            $4::text = ''
            OR $4 = CASE
                WHEN e.record_type IN ('MOC', 'MTC')
                THEN 'voice'
                ELSE 'sms'
            END
        )
        AND (
            $5::text = ''
            OR $5 = CASE
                WHEN e.record_type IN ('MTC', 'SMS_MT')
                THEN 'incoming'
                ELSE 'outgoing'
            END
        )
        AND (
            $6::boolean IS NULL
            OR e.roaming_flag = $6
        )
)

SELECT
    r.ready,
    coalesce(s.msisdn, ''),
    coalesce(s.mcc, ''),
    coalesce(s.mnc, ''),

    -- Incoming voice
    count(*) FILTER (WHERE e.record_type = 'MTC'),
    coalesce(sum(e.voice_duration_sec)
        FILTER (WHERE e.record_type = 'MTC'), 0),

    -- Outgoing voice
    count(*) FILTER (WHERE e.record_type = 'MOC'),
    coalesce(sum(e.voice_duration_sec)
        FILTER (WHERE e.record_type = 'MOC'), 0),

    -- Failed attempts
    coalesce(sum(e.failed_attempts), 0),

    -- SMS
    count(*) FILTER (WHERE e.record_type = 'SMS_MT'),
    count(*) FILTER (WHERE e.record_type = 'SMS_MO'),

    -- Roaming
    count(*) FILTER (WHERE e.roaming_flag),
    coalesce(sum(e.voice_duration_sec)
        FILTER (WHERE e.roaming_flag), 0),

    coalesce(
        array_agg(DISTINCT e.partner ORDER BY e.partner)
            FILTER (WHERE e.roaming_flag),
        ARRAY[]::text[]
    ),

    -- Audit
    coalesce(sum(e.source_record_count), 0),
    coalesce(sum(e.skipped), 0),
    coalesce(sum(e.partial_records_merged), 0),
    coalesce(bool_or(e.partials_incomplete), false),
    coalesce(sum(e.late_records_included), 0)

FROM report_run r

LEFT JOIN cdr_run_subscribers s
    ON s.run_id = r.id

LEFT JOIN selected e
    ON e.served_msisdn = s.msisdn

GROUP BY r.ready, s.msisdn, s.mcc, s.mnc

ORDER BY s.msisdn;
