package reporting_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"reflect"
	"testing"

	"github.com/hennessy-cdr-pipeline/backend/internal/reporting"
)

func TestMonthlyUDRPostgres(t *testing.T) {
	f := setupReports(t)
	h := reporting.Handler(f.pool)
	get := func(path string, status int) []byte {
		t.Helper()
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest("GET", path, nil))
		if w.Code != status || !json.Valid(w.Body.Bytes()) || w.Header().Get("Content-Type") != "application/json" {
			t.Fatalf("%s: got %d %s, want %d JSON", path, w.Code, w.Body.String(), status)
		}
		return w.Body.Bytes()
	}
	const endpoint = "/api/v1/udr"
	id := f.createRun(t, "events.csv", "replay.csv")
	jan := fmt.Sprintf("month=2026-01&run_id=%d", id)
	get(endpoint+"?"+jan, 409)
	get(endpoint+"?month=2026-01", 409)
	get(endpoint+"?month=2026-01&run_id=9223372036854775807", 404)
	if err := f.importer.Scan(f.ctx, f.url); err != nil {
		t.Fatal(err)
	}

	list := func(query string) reporting.UDRList {
		t.Helper()
		var result reporting.UDRList
		if err := json.Unmarshal(get(endpoint+"?"+query, 200), &result); err != nil {
			t.Fatal(err)
		}
		if len(result.Items) != 3 {
			t.Fatalf("got %d subscribers, want 3", len(result.Items))
		}
		for i, u := range result.Items {
			if u.MSISDN != fmt.Sprintf("791612345%02d", 67+i) {
				t.Fatalf("unexpected subscriber or order: %s", u.MSISDN)
			}
			var single reporting.UDR
			if err := json.Unmarshal(get(endpoint+"/"+u.MSISDN+"?"+query, 200), &single); err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(u, single) {
				t.Fatalf("monthly and individual UDR differ: %+v != %+v", u, single)
			}
		}
		return result
	}

	january := list(jan)
	if !bytes.Equal(get(endpoint+"?"+jan, 200), get(endpoint+"?"+jan, 200)) {
		t.Fatal("monthly JSON changed between identical requests")
	}
	// The call starts in January and ends in February.
	if u := january.Items[0]; u.Voice.Outgoing.DurationSec != 30 || u.PartialRecordsMerged != 2 {
		t.Fatalf("cross-month call: %+v", u)
	}
	if empty := january.Items[2]; empty.SourceRecordCount != 0 || empty.Roaming.PartnerPLMNs == nil {
		t.Fatalf("subscriber without events: %+v", empty)
	}
	feb := list(fmt.Sprintf("month=2026-02&run_id=%d", id)).Items[0]
	if feb.SourceRecordCount != 1 || feb.SMS.Outgoing != 1 || feb.DuplicatesSkipped != 1 || feb.Voice.Outgoing.Events != 0 {
		t.Fatalf("February: %+v", feb)
	}
	for _, u := range list(fmt.Sprintf("month=2026-03&run_id=%d", id)).Items {
		if u.SourceRecordCount != 0 || u.Roaming.PartnerPLMNs == nil || u.PartialsIncomplete {
			t.Fatalf("empty month: %+v", u)
		}
	}
	filtered := list(jan + "&type=sms&direction=incoming&roaming=true").Items
	if filtered[0].SourceRecordCount != 1 || filtered[0].SMS.Incoming != 1 ||
		filtered[1].SourceRecordCount != 0 || filtered[2].SourceRecordCount != 0 {
		t.Fatalf("filtered report: %+v", filtered)
	}
	if got := list("month=2026-01"); !reflect.DeepEqual(got, january) {
		t.Fatal("default run differs from explicit run")
	}

	local := list(jan + "&type=voice&direction=outgoing&roaming=false").Items[1]
	if local.Voice.Outgoing.Events != 2 || local.Voice.Outgoing.DurationSec != 12 {
		t.Fatalf("non-roaming calls: %+v", local)
	}

	next := f.createRun(t, "partial.csv")
	if got := list("month=2026-01"); !reflect.DeepEqual(got, january) {
		t.Fatal("pending run changed the default report")
	}
	if err := f.importer.Scan(f.ctx, f.url); err != nil {
		t.Fatal(err)
	}
	latest := list(fmt.Sprintf("month=2026-01&run_id=%d", next))
	if !latest.Items[0].PartialsIncomplete || latest.Items[0].Voice.Outgoing.DurationSec != 10 {
		t.Fatalf("incomplete call: %+v", latest.Items[0])
	}
	if got := list("month=2026-01"); !reflect.DeepEqual(got, latest) {
		t.Fatal("default run did not switch to the latest successful run")
	}
	if got := list(jan); !reflect.DeepEqual(got, january) {
		t.Fatal("explicit earlier run changed")
	}
}
