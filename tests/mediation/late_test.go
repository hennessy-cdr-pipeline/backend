package mediation_test

import "testing"

func TestLateRecordsPostgres(t *testing.T) {
	f := setupEvents(t)
	// Default start is 04:00 +03:00, i.e. 01:00 UTC.
	late := cdr("record_id", "late", "ingest_time", "2026-01-01T07:00:01Z")
	part := func(seq int, kind, cause, ingest string) string {
		return callPartAt("cross-month", seq, kind, 10, cause, ingest)
	}
	id := f.create(44, []string{
		cdr("record_id", "early", "ingest_time", "2026-01-01T06:59:59Z"),
		cdr("record_id", "exact", "ingest_time", "2026-01-01T07:00:00Z"),
		late,
		part(3, "LAST", "NORMAL_RELEASE", "2026-02-01T06:00:11Z"),
		cdr("record_id", "rejected", "duration_sec", "-1", "ingest_time", "2026-01-01T08:00:00Z"),
	}, []string{
		late,
		cdr("record_id", "sms", "record_type", "SMS_MO", "duration_sec", "0", "ingest_time", "2026-01-01T07:00:00.000001Z"),
		part(1, "FIRST", "PARTIAL_RECORD", "2026-02-01T05:59:51Z"),
		// Exactly 6h from this part, more than 6h from FIRST.
		part(2, "INTERMEDIATE", "PARTIAL_RECORD", "2026-02-01T06:00:10Z"),
		cdr("record_id", "incomplete", "charging_id", "missing", "partial_type", "FIRST", "cause_for_term", "PARTIAL_RECORD", "ingest_time", "2026-01-01T08:00:00Z"),
	})
	for attempt := 1; attempt <= 2; attempt++ {
		if err := f.importer.Scan(f.ctx, f.url); err != nil {
			t.Fatal(err)
		}
		want := map[string]int{"early": 0, "exact": 0, "late": 1, "sms": 1, "cross-month-1": 2, "incomplete": 1}
		rows, err := f.conn.Query(f.ctx, `SELECT record_id,late_records_included FROM cdr_events WHERE run_id=$1`, id)
		if err != nil {
			t.Fatal(err)
		}
		for rows.Next() {
			var record string
			var count int
			if err := rows.Scan(&record, &count); err != nil {
				rows.Close()
				t.Fatal(err)
			}
			if expected, ok := want[record]; !ok || count != expected {
				t.Errorf("scan %d: unexpected %s=%d, remaining expectations %v", attempt, record, count, want)
			}
			delete(want, record)
		}
		if err := rows.Err(); err != nil {
			t.Fatal(err)
		}
		if len(want) != 0 {
			t.Fatalf("missing events: %v", want)
		}
		var events, sources, included, seconds int
		err = f.conn.QueryRow(f.ctx, `SELECT count(*),sum(source_record_count),sum(late_records_included),sum(voice_duration_sec)
 FROM cdr_events WHERE run_id=$1 AND served_msisdn='79161234567'
 AND start_time >= '2026-01-01T00:00:00Z' AND start_time < '2026-02-01T00:00:00Z'`, id).Scan(&events, &sources, &included, &seconds)
		if err != nil || events != 6 || sources != 8 || included != 5 || seconds != 198 {
			t.Fatalf("scan %d: events=%d sources=%d late=%d seconds=%d err=%v", attempt, events, sources, included, seconds, err)
		}
	}
}
