package reporting_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/hennessy-cdr-pipeline/backend/internal/reporting"
)

func TestNewRequestValidation(t *testing.T) {
	h := reporting.Handler(nil)
	for _, body := range []string{"", "null", "[]", "{} {}", `{"msisdn":null}`, `{"profile":""}`, `{"msisdn":"89161234567"}`, `{"msisdn":79161234567}`,
		`{"imsi":"a"}`, `{"mcc":"01"}`, `{"mnc":"1"}`, `{"profile":"admin"}`, `{"registration_date":"2026-02-29"}`, `{"name":"new"}`} {
		pipelineRequest(t, h, "POST", "/api/v1/subscribers", body, 400)
	}
	for _, query := range []string{"scope=", "scope=old", "scope=latest&scope=catalog", "run_id=1"} {
		pipelineRequest(t, h, "GET", "/api/v1/subscribers?"+query, "", 400)
	}
	const base = `{"config":{"start_date":"2026-01-01","voice_count":10,"sms_count":5,`
	for _, opt := range []string{
		`"load_profile":null`, `"load_profile":{"monday":null}`, `"load_profile":{"holiday":[]}`,
		`"load_profile":{"monday":[{"from":"08:00","to":"08:00","increase_percent":10}]}`,
		`"load_profile":{"sunday":[{"from":"23:00","to":"01:00","increase_percent":10}]}`,
		`"load_profile":{"monday":[{"from":"8:00","to":"12:00","increase_percent":10}]}`,
		`"load_profile":{"monday":[{"from":"08:00","to":"24:01","increase_percent":10}]}`,
		`"load_profile":{"monday":[{"from":"08:00","to":"11:00"}]}`,
		`"load_profile":{"monday":[{"from":"08:00","to":"11:00","increase_percent":-1}]}`,
		`"load_profile":{"monday":[{"from":"09:00","to":"11:00","increase_percent":10},{"from":"08:00","to":"10:00","increase_percent":0}]}`,
		`"defects":{"duplicates_percent":100.1}`, `"defects":{"late_records_percent":-0.1}`, `"defects":{"failed_attempts_percent":null}`, `"defects":{"other":5}`,
	} {
		pipelineRequest(t, h, "POST", "/api/v1/runs", base+opt+"}}", 400)
	}
	for _, query := range []string{"month=2026-01", "limit=0", "limit=1001", "limit=x", "type=sms&type=voice", "roaming=1", "msisdn=bad", "direction=left", "from=2026-01-01T00:00:00Z", "cursor=", "cursor=xxx", "run_id=1"} {
		pipelineRequest(t, h, "GET", "/api/v1/runs/1/events?"+query, "", 400)
	}
}

func TestCatalogPostgres(t *testing.T) {
	f := setupReports(t)
	h := reporting.Handler(f.pool)
	const path = "/api/v1/subscribers"
	create := func(body string) map[string]string {
		t.Helper()
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest("POST", path, strings.NewReader(body)))
		var item map[string]string
		if w.Code != 201 || json.Unmarshal(w.Body.Bytes(), &item) != nil {
			t.Fatalf("create: %d %s", w.Code, w.Body.String())
		}
		t.Cleanup(func() {
			if _, err := f.pool.Exec(context.Background(), "DELETE FROM cdr_subscribers WHERE msisdn=$1", item["msisdn"]); err != nil {
				t.Error(err)
			}
		})
		address := path + "/" + item["msisdn"] + "?scope=catalog"
		if w.Header().Get("Location") != address || string(pipelineRequest(t, h, "GET", address, "", 200)) != w.Body.String() {
			t.Fatal("catalog lookup differs from creation")
		}
		return item
	}
	before := time.Now().UTC().Add(3 * time.Hour).Format(time.DateOnly)
	first := create("{}")
	after := time.Now().UTC().Add(3 * time.Hour).Format(time.DateOnly)
	if len(first) != 6 || len(first["msisdn"]) != 11 || first["msisdn"][0] != '7' || len(first["imsi"]) != 15 ||
		first["mcc"] != "250" || first["mnc"] != "01" || first["profile"] != "private" ||
		(first["registration_date"] != before && first["registration_date"] != after) {
		t.Fatalf("defaults: %v", first)
	}
	second := create(`{"profile":"business","mcc":"310","mnc":"260","registration_date":"2024-02-29"}`)
	if second["profile"] != "business" || !strings.HasPrefix(second["imsi"], "310260") || len(second["imsi"]) != 15 || second["registration_date"] != "2024-02-29" || first["msisdn"] == second["msisdn"] {
		t.Fatal(second)
	}
	explicit := fmt.Sprintf("7%010d", f.seed%10_000_000_000)
	manual := create(fmt.Sprintf(`{"msisdn":%q,"imsi":"%015d","profile":"light_user"}`, explicit, f.seed%1_000_000_000_000_000))
	if manual["msisdn"] != explicit || manual["imsi"] != fmt.Sprintf("%015d", f.seed%1_000_000_000_000_000) || manual["profile"] != "light_user" {
		t.Fatal(manual)
	}
	for _, key := range []string{"msisdn", "imsi"} {
		pipelineRequest(t, h, "POST", path, fmt.Sprintf(`{"%s":%q}`, key, first[key]), 409)
	}
	pipelineRequest(t, h, "GET", path+"?scope=latest", "", 409)
	if !strings.Contains(string(pipelineRequest(t, h, "GET", path+"?scope=catalog", "", 200)), second["msisdn"]) {
		t.Fatal("catalog missing new number")
	}
	f.createRun(t, "partial.csv")
	f.importer.Subscribers = "../../data/subscribers.csv"
	if err := f.importer.Scan(f.ctx, f.url); err != nil {
		t.Fatal(err)
	}
	pipelineRequest(t, h, "GET", path+"/"+first["msisdn"], "", 404)
}

func TestRunEventsPostgres(t *testing.T) {
	f := setupReports(t)
	h := reporting.Handler(f.pool)
	id := f.createRun(t, "partial.csv", "events.csv", "replay.csv")
	path := fmt.Sprintf("/api/v1/runs/%d/events", id)
	pipelineRequest(t, h, "GET", "/api/v1/runs/9223372036854775807/events", "", 404)
	pipelineRequest(t, h, "GET", path, "", 409)
	if err := f.importer.Scan(f.ctx, f.url); err != nil {
		t.Fatal(err)
	}
	type item struct {
		ID                      string `json:"record_id"`
		Start                   string `json:"start_time"`
		Duration                int    `json:"duration_sec"`
		Cause                   string `json:"cause_for_term"`
		Type, Direction, MSISDN string
		Roaming                 bool
	}
	get := func(query string) ([]item, *string) {
		t.Helper()
		var page struct {
			RunID int64 `json:"run_id"`
			Items []item
			Next  *string `json:"next_cursor"`
		}
		data := pipelineRequest(t, h, "GET", path+query, "", 200)
		if err := json.Unmarshal(data, &page); err != nil || page.RunID != id || page.Items == nil || !strings.Contains(string(data), `"next_cursor":`) {
			t.Fatalf("page: %s (%v)", data, err)
		}
		return page.Items, page.Next
	}
	all, next := get("")
	if len(all) != 7 || next != nil || all[0].ID != "a" || all[0].Duration != 30 || all[0].Start != "2026-01-31T23:59:50Z" {
		t.Fatalf("expected a single merged call and six other events: %+v", all)
	}
	var paged []item
	query := "?limit=2"
	for i := 0; i < len(all); i++ {
		items, cursor := get(query)
		paged = append(paged, items...)
		if cursor == nil {
			break
		}
		query = "?limit=2&cursor=" + *cursor
		if i == 0 {
			pipelineRequest(t, h, "GET", path+query+"&type=sms", "", 400)
			pipelineRequest(t, h, "GET", fmt.Sprintf("/api/v1/runs/%d/events%s", id+1, query), "", 400)
		}
	}
	if !slices.Equal(paged, all) {
		t.Fatalf("pagination lost or repeated rows: %+v", paged)
	}
	items, _ := get("?msisdn=79161234567&direction=incoming&type=voice&roaming=false&from=2026-01-31T23:59:51Z&to=2026-01-31T23:59:52Z")
	if len(items) != 1 || items[0].ID != "c" || items[0].Duration != 0 || items[0].Cause != "UNSUCCESSFUL_ATTEMPT" {
		t.Fatal(items)
	}
	items, _ = get("?type=sms&direction=incoming&roaming=true")
	if len(items) != 1 || items[0].ID != "d" || !items[0].Roaming || items[0].Duration != 0 {
		t.Fatal(items)
	}
	if empty, next := get("?msisdn=100"); len(empty) != 0 || next != nil {
		t.Fatalf("wanted empty page: %v %v", empty, next)
	}
}
