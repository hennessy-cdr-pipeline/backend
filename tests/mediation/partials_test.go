package mediation_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/hennessy-cdr-pipeline/backend/internal/mediation"
	"github.com/hennessy-cdr-pipeline/backend/internal/postgres"
	"github.com/jackc/pgx/v5"
)

func callPart(charge string, seq int, kind string, seconds int, cause string) string {
	return callPartAt(charge, seq, kind, seconds, cause, "2026-02-01T00:01:00Z")
}

func callPartAt(charge string, seq int, kind string, seconds int, cause, ingest string) string {
	start := "2026-02-01T00:00:10Z"
	if seq == 1 {
		start = "2026-01-31T23:59:50Z"
	}
	return cdr("record_id", fmt.Sprintf("%s-%d", charge, seq), "charging_id", charge,
		"sequence_number", strconv.Itoa(seq), "partial_type", kind, "duration_sec", strconv.Itoa(seconds),
		"cause_for_term", cause, "start_time", start, "ingest_time", ingest)
}

type eventFixture struct {
	ctx      context.Context
	url      string
	conn     *pgx.Conn
	importer mediation.Importer
	create   func(seed int64, a, b []string) int64
}

func setupEvents(t *testing.T) eventFixture {
	t.Helper()
	url := os.Getenv("CDR_TEST_DATABASE_URL")
	if url == "" {
		t.Skip("CDR_TEST_DATABASE_URL is unset")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	t.Cleanup(cancel)
	db, err := postgres.Open(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close(context.Background()) })
	conn, err := pgx.Connect(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close(context.Background()) })
	w := newImporter(t)
	create := func(seed int64, a, b []string) int64 {
		t.Helper()
		id, err := db.CreateRun(ctx, seed)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			cleanup, stop := context.WithTimeout(context.Background(), 5*time.Second)
			defer stop()
			if _, err := conn.Exec(cleanup, "DELETE FROM cdr_generation_runs WHERE id=$1", id); err != nil {
				t.Error(err)
			}
		})
		_, counts := writeCSVRun(t, w, id, a, b)
		attempt, err := db.StartStage(ctx, id, postgres.Generation)
		if err != nil {
			t.Fatal(err)
		}
		if err := db.FinishStage(ctx, id, postgres.Generation, attempt, counts); err != nil {
			t.Fatal(err)
		}
		return id
	}
	return eventFixture{ctx, url, conn, w, create}
}

func TestMediationEventsPostgres(t *testing.T) {
	f := setupEvents(t)
	ctx, url, conn, w, create := f.ctx, f.url, f.conn, f.importer, f.create
	const partial = "PARTIAL_RECORD"
	const normal = "NORMAL_RELEASE"
	const failed = "UNSUCCESSFUL_ATTEMPT"
	last := callPart("full", 3, "LAST", 7, normal)
	id := create(42, []string{
		last, callPart("pair", 2, "LAST", 4, "ABNORMAL_RELEASE"),
		callPart("gap", 3, "LAST", 5, failed),
		callPart("missing-first", 2, "INTERMEDIATE", 4, partial),
		callPart("missing-last", 1, "FIRST", 8, partial),
		callPart("failed", 2, "LAST", 3, failed),
		callPart("repeat", 1, "FIRST", 3, partial),
		callPart("order", 1, "FIRST", 2, partial),
		cdr("record_id", "plain", "charging_id", "full"),
		cdr("record_id", "sms", "record_type", "SMS_MO", "charging_id", "full", "duration_sec", "0"),
	}, []string{
		last, callPart("full", 2, "INTERMEDIATE", 10, partial), callPart("full", 1, "FIRST", 10, partial),
		callPart("pair", 1, "FIRST", 2, partial),
		callPart("gap", 1, "FIRST", 11, partial),
		callPart("missing-first", 3, "LAST", 6, normal),
		callPart("failed", 1, "FIRST", 5, partial),
		cdr("record_id", "another-id", "charging_id", "repeat", "partial_type", "FIRST", "cause_for_term", partial, "duration_sec", "99"),
		callPart("repeat", 2, "LAST", 4, normal),
		cdr("record_id", "another-last", "charging_id", "repeat", "sequence_number", "2", "partial_type", "LAST", "cause_for_term", failed),
		callPart("order", 2, "FIRST", 2, partial), callPart("order", 3, "LAST", 3, normal),
		callPart("only-last", 3, "LAST", 6, failed),
	})
	// Commit the file containing LAST, then fail before FIRST is available.
	path := filepath.Join(w.Input, fmt.Sprintf("run-%d", id), "b.csv")
	if err := os.Rename(path, path+".hold"); err != nil {
		t.Fatal(err)
	}
	if err := w.Scan(ctx, url); err == nil {
		t.Fatal("missing second file should fail")
	}
	var visible int
	if err := conn.QueryRow(ctx, "SELECT count(*) FROM cdr_events WHERE run_id=$1", id).Scan(&visible); err != nil || visible != 0 {
		t.Fatalf("unfinished run visible: %d, %v", visible, err)
	}
	if err := os.Rename(path+".hold", path); err != nil {
		t.Fatal(err)
	}
	control := postgres.MediationControl{DatabaseURL: url}
	if err := control.Retry(ctx, id); err != nil {
		t.Fatal(err)
	}
	other := create(43, []string{callPart("full", 1, "FIRST", 1, partial)}, []string{callPart("full", 2, "LAST", 2, normal)})
	for range 2 {
		if err := w.Scan(ctx, url); err != nil {
			t.Fatal(err)
		}
	}
	type event struct {
		ID, Cause                                     string
		Seconds, VoiceSeconds, Failed, Source, Merged int
		Incomplete                                    bool
	}
	rows, err := conn.Query(ctx, `SELECT record_id,cause_for_term,duration_sec,voice_duration_sec,
 failed_attempts,source_record_count,partial_records_merged,partials_incomplete
 FROM cdr_events WHERE run_id=$1`, id)
	if err != nil {
		t.Fatal(err)
	}
	events, err := pgx.CollectRows(rows, pgx.RowToStructByPos[event])
	if err != nil {
		t.Fatal(err)
	}
	want := []event{
		{"full-1", normal, 27, 27, 0, 3, 3, false},
		{"pair-1", "ABNORMAL_RELEASE", 6, 6, 0, 2, 2, false},
		{"gap-1", failed, 16, 16, 0, 2, 2, true},
		{"missing-first-2", normal, 10, 10, 0, 2, 2, true},
		{"missing-last-1", partial, 8, 8, 0, 1, 0, true},
		{"failed-1", failed, 8, 0, 1, 2, 2, false},
		{"repeat-1", normal, 7, 7, 0, 4, 2, true},
		{"order-1", normal, 7, 7, 0, 3, 3, true},
		{"only-last-3", failed, 6, 6, 0, 1, 0, true},
		{"plain", normal, 42, 42, 0, 1, 0, false},
		{"sms", normal, 0, 0, 0, 1, 0, false},
	}
	if len(events) != len(want) {
		t.Fatalf("got %d events, want %d: %+v", len(events), len(want), events)
	}
	byID := map[string]event{}
	for _, event := range events {
		byID[event.ID] = event
	}
	for _, expected := range want {
		if got := byID[expected.ID]; got != expected {
			t.Errorf("want %+v, got %+v", expected, got)
		}
	}
	// The UDR flag is scoped to the selection, including an empty period.
	for _, tc := range []struct {
		run                                     int64
		from, to                                string
		events, seconds, failed, source, merged int
		incomplete                              bool
	}{
		{id, "2026-01-31", "2026-02-01", 7, 71, 1, 17, 14, true},
		{id, "2026-02-01", "2026-02-02", 2, 16, 0, 3, 2, true},
		{other, "2026-01-31", "2026-02-01", 1, 3, 0, 2, 2, false},
		{other, "2026-02-01", "2026-02-02", 0, 0, 0, 0, 0, false},
	} {
		var events, seconds, failed, source, merged int
		var incomplete bool
		err := conn.QueryRow(ctx, `SELECT count(*), coalesce(sum(voice_duration_sec),0),
            coalesce(sum(failed_attempts),0), coalesce(sum(source_record_count),0),
            coalesce(sum(partial_records_merged),0), coalesce(bool_or(partials_incomplete),false)
            FROM cdr_events WHERE run_id=$1 AND served_msisdn='79161234567'
            AND record_type='MOC' AND start_time >= $2::text::timestamptz AND start_time < $3::text::timestamptz`,
			tc.run, tc.from+"T00:00:00Z", tc.to+"T00:00:00Z").Scan(&events, &seconds, &failed, &source, &merged, &incomplete)
		if err != nil || events != tc.events || seconds != tc.seconds || failed != tc.failed || source != tc.source || merged != tc.merged || incomplete != tc.incomplete {
			t.Errorf("want %+v, got %d events, %ds, %d failed, %d source, %d merged, incomplete=%t: %v", tc, events, seconds, failed, source, merged, incomplete, err)
		}
	}
}
