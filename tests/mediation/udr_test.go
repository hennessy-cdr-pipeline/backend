package mediation_test

import (
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"reflect"
	"testing"

	"github.com/hennessy-cdr-pipeline/backend/internal/reporting"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Exercise the actual CSV importer, event view and HTTP response together.
func TestSubscriberUDRPostgres(t *testing.T) {
	f := setupEvents(t)
	pool, err := pgxpool.New(f.ctx, f.url)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	h := reporting.Handler(pool)
	get := func(path string, status int) string {
		t.Helper()
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest("GET", path, nil))
		if w.Code != status || w.Header().Get("Content-Type") != "application/json" || !json.Valid(w.Body.Bytes()) {
			t.Fatalf("%s: got %d %s, expected %d JSON", path, w.Code, w.Body.String(), status)
		}
		return w.Body.String()
	}
	get("/health", 200)
	const endpoint = "/api/v1/udr/79161234567?"
	const window = "from=2026-02-01T02:59:50%2B03:00&to=2026-02-01T00:00:00Z"
	pendingRun := func(a, b []string) string {
		t.Helper()
		id := f.create(42, a, b)
		param := fmt.Sprintf("run_id=%d", id)
		get(endpoint+param, 409)
		return param
	}
	mediate := func() {
		t.Helper()
		if err := f.importer.Scan(f.ctx, f.url); err != nil {
			t.Fatal(err)
		}
	}

	first := cdr("record_id", "a", "charging_id", "call", "partial_type", "FIRST", "duration_sec", "10", "cause_for_term", "PARTIAL_RECORD",
		"start_time", "2026-01-31T23:59:50Z", "ingest_time", "2026-02-01T05:59:50Z", "roaming_flag", "true", "partner_plmn", "26201")
	last := cdr("record_id", "b", "charging_id", "call", "partial_type", "LAST", "sequence_number", "2", "duration_sec", "20",
		"start_time", "2026-02-01T00:00:00Z", "ingest_time", "2026-02-01T06:00:01Z")
	failed := cdr("record_id", "c", "charging_id", "call", "record_type", "MTC", "called_number", "79161234567",
		"start_time", "2026-01-31T23:59:51Z", "duration_sec", "7", "cause_for_term", "UNSUCCESSFUL_ATTEMPT")
	sms := cdr("record_id", "d", "record_type", "SMS_MT", "called_number", "79161234567", "duration_sec", "0",
		"start_time", "2026-01-31T23:59:52Z", "roaming_flag", "true", "partner_plmn", "234-10")
	outside := cdr("record_id", "e", "record_type", "SMS_MO", "duration_sec", "0", "start_time", "2026-02-01T00:00:00Z")
	run := pendingRun([]string{last, failed, sms}, []string{first, last, last, outside, outside})
	mediate()
	raw := get(endpoint+run+"&"+window, 200)
	want := `{"msisdn":"79161234567","period":{"from":"2026-01-31T23:59:50Z","to":"2026-02-01T00:00:00Z"},
	"home_plmn":{"mcc":"250","mnc":"01"},
	"voice":{"incoming":{"events":1,"duration_sec":0},"outgoing":{"events":1,"duration_sec":30},"failed_attempts":1},
	"sms":{"incoming":1,"outgoing":0},"roaming":{"events":2,"duration_sec":30,"partner_plmns":["234-10","262-01"]},
	"source_record_count":4,"duplicates_skipped":2,"partial_records_merged":2,"partials_incomplete":false,"late_records_included":1}`
	var gotJSON, wantJSON any
	if json.Unmarshal([]byte(raw), &gotJSON) != nil || json.Unmarshal([]byte(want), &wantJSON) != nil || !reflect.DeepEqual(gotJSON, wantJSON) {
		t.Fatalf("got %s, want %s", raw, want)
	}
	other := pendingRun([]string{first}, []string{outside})
	if got := get(endpoint+window, 200); got != raw {
		t.Fatalf("pending mediation changed the default report: %s", got)
	}
	mediate()
	for _, filter := range []string{"", "month=2026-02", window} {
		got := get(endpoint+filter, 200)
		explicit := endpoint + other
		if filter != "" {
			explicit += "&" + filter
		}
		want := get(explicit, 200)
		if got != want {
			t.Fatalf("default report for %q: got %s, want %s", filter, got, want)
		}
	}
	if after := get(endpoint+run+"&"+window, 200); after != raw {
		t.Fatalf("another run changed the report: %s", after)
	}
	report := func(path string) reporting.UDR {
		t.Helper()
		var u reporting.UDR
		if err := json.Unmarshal([]byte(get(path, 200)), &u); err != nil {
			t.Fatal(err)
		}
		return u
	}
	if u := report(endpoint + other + "&" + window); !u.PartialsIncomplete || u.Voice.Outgoing.DurationSec != 10 || u.DuplicatesSkipped != 0 || u.Voice.FailedAttempts != 0 {
		t.Fatalf("other run: %+v", u)
	}
	if u := report(endpoint + run + "&month=2026-02"); u.SMS.Outgoing != 1 || u.SourceRecordCount != 1 || u.DuplicatesSkipped != 1 || u.LateRecordsIncluded != 0 {
		t.Fatalf("February: %+v", u)
	}
	if u := report(endpoint + run + "&type=sms&direction=incoming&roaming=true"); u.SourceRecordCount != 1 || u.SMS.Incoming != 1 || u.Roaming.Events != 1 || u.DuplicatesSkipped != 0 {
		t.Fatalf("filtered: %+v", u)
	}
	if u := report(endpoint + run); u.SourceRecordCount != 5 || u.DuplicatesSkipped != 3 || u.Period.From != nil || u.Period.To != nil {
		t.Fatalf("all time: %+v", u)
	}
	for _, path := range []string{"/api/v1/udr/79161234569?" + run, endpoint + run + "&month=2026-03", endpoint + run + "&from=2026-01-31T23:59:50.000000001Z&to=2026-01-31T23:59:51Z"} {
		if u := report(path); u.SourceRecordCount != 0 || u.Roaming.PartnerPLMNs == nil || u.PartialsIncomplete || u.DuplicatesSkipped != 0 {
			t.Fatalf("empty report: %+v", u)
		}
	}
	get("/api/v1/udr/79000000000?"+run, 404)
	get(endpoint+"run_id=9223372036854775807", 404)
}
