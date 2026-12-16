package reporting_test

import (
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"reflect"
	"testing"

	"github.com/hennessy-cdr-pipeline/backend/internal/reporting"
)

// Exercise the actual CSV importer, event view and HTTP response together.
func TestSubscriberUDRPostgres(t *testing.T) {
	f := setupReports(t)
	h := reporting.Handler(f.pool)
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
	pendingRun := func(files ...string) string {
		t.Helper()
		id := f.createRun(t, files...)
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

	run := pendingRun("events.csv", "replay.csv")
	get(endpoint, 409)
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
	other := pendingRun("partial.csv")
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
	// The subscriber's PLMN is 250/02. Missing flags still use 250/01 as
	// the baseline, and an explicit false must survive on network 262/01.
	u := report("/api/v1/udr/79161234568?" + run)
	if u.HomePLMN != (reporting.PLMN{MCC: "250", MNC: "02"}) || u.SourceRecordCount != 3 ||
		u.Roaming.Events != 1 || u.Roaming.DurationSec != 15 || !reflect.DeepEqual(u.Roaming.PartnerPLMNs, []string{"250-02"}) {
		t.Fatalf("unexpected roaming in subscriber report: %+v", u)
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
