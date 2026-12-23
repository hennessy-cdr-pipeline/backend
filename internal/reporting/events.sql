-- Page logical events, not physical CDR parts. Apply the cursor after assembly.
SELECT record_id, served_msisdn,
       CASE WHEN record_type IN ('MOC','MTC') THEN 'voice' ELSE 'sms' END,
       CASE WHEN record_type IN ('MTC','SMS_MT') THEN 'incoming' ELSE 'outgoing' END,
       start_time, voice_duration_sec, roaming_flag, cause_for_term
FROM cdr_events
WHERE run_id = $1
  AND ($2::text = '' OR served_msisdn = $2)
  AND ($3::timestamptz IS NULL OR start_time >= $3)
  AND ($4::timestamptz IS NULL OR start_time < $4)
  AND ($5::text = '' OR (record_type IN ('MOC','MTC')) = ($5 = 'voice'))
  AND ($6::text = '' OR (record_type IN ('MTC','SMS_MT')) = ($6 = 'incoming'))
  AND ($7::boolean IS NULL OR roaming_flag = $7)
  AND ($8::timestamptz IS NULL OR (start_time,record_id) > ($8,$9))
ORDER BY start_time, record_id
LIMIT $10
