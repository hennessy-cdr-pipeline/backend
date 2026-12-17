package reporting_test

import (
	"encoding/json"
	"net/http/httptest"
	"testing"

	"github.com/hennessy-cdr-pipeline/backend/internal/reporting"
)

func TestReportRunSelection(t *testing.T) {
	for raw, want := range map[string]int64{"": 0, "month=2026-01": 0, "run_id=17": 17} {
		q, err := reporting.ParseQuery("79161234567", raw)
		if err != nil || q.RunID != want {
			t.Errorf("%q: got run %d, err %v, want %d", raw, q.RunID, err, want)
		}
	}
}

func TestInvalidReportRequests(t *testing.T) {
	h := reporting.Handler(nil)
	for _, q := range []string{"run_id=", "run_id=abc", "run_id=-1", "run_id=0", "run_id=1&run_id=2",
		"run_id=9223372036854775808", "month=bad",
		"run_id=1&month=2026-13", "run_id=1&month=2026-01&to=2026-01-03T00:00:00Z",
		"run_id=1&from=2026-01-01T00:00:00Z", "run_id=1&to=2026-01-01T00:00:00Z",
		"run_id=1&from=2026-01-01T00:00:00&to=2026-02-01T00:00:00Z",
		"run_id=1&from=2026-01-01T01:00:00%2B01:00&to=2026-01-01T00:00:00Z",
		"run_id=1&from=2026-01-02T00:00:00Z&to=2026-01-01T00:00:00Z",
		"run_id=1&type=data", "run_id=1&roaming=1", "run_id=1&direction=both", "run_id=1&unknown=1"} {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest("GET", "/api/v1/udr/79161234567?"+q, nil))
		var body map[string]string
		if w.Code != 400 || json.Unmarshal(w.Body.Bytes(), &body) != nil || body["code"] != "INVALID_REQUEST" {
			t.Errorf("%s: %d %s", q, w.Code, w.Body.String())
		}
	}
}

func TestInvalidMonthlyRequests(t *testing.T) {
	h := reporting.Handler(nil)

	for _, raw := range []string{
		"", "run_id=17",
		"from=2026-01-01T00:00:00Z&to=2026-02-01T00:00:00Z",
		"month=", "month=2026-13", "month=2026-1", "month=0000-01",
		"month=2026-01&month=2026-02",
		"month=2026-01&from=2026-01-01T00:00:00Z",
		"month=2026-01&to=2026-01-01T00:00:00Z",
		"month=2026-01&run_id=0",
		"month=2026-01&run_id=1&run_id=2",
		"month=2026-01&type=data",
		"month=2026-01&direction=both",
		"month=2026-01&roaming=1",
		"month=2026-01&unknown=1",
	} {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest("GET", "/api/v1/udr?"+raw, nil))

		var body map[string]string
		if w.Code != 400 || json.Unmarshal(w.Body.Bytes(), &body) != nil || body["code"] != "INVALID_REQUEST" {
			t.Errorf("%q: got %d %s", raw, w.Code, w.Body.String())
		}
	}
}
