package reporting

import (
	"encoding/json"
	"net/http/httptest"
	"testing"
)

func TestInvalidReportRequests(t *testing.T) {
	h := Handler(nil)
	for _, q := range []string{"", "run_id=-1", "run_id=0", "run_id=1&run_id=2",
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
