package reporting_test

import (
	"bytes"
	"context"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/hennessy-cdr-pipeline/backend/internal/postgres"
	"github.com/hennessy-cdr-pipeline/backend/internal/reporting"
)

func TestReferenceReporting(t *testing.T) {
	f := setupReports(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
	defer cancel()

	root := t.TempDir()
	cmd := exec.CommandContext(ctx, "go", "run", "./cmd/reference-generator", "-out-dir", root)
	cmd.Dir = filepath.Join("..", "..")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("reference-generator: %v\n%s", err, out)
	}

	f.importer.Subscribers = filepath.Join("..", "..", "data", "subscribers.csv")
	h := reporting.Handler(f.pool)
	for _, dataset := range []string{"clean", "dirty"} {
		t.Run(dataset, func(t *testing.T) {
			want := readReferenceUDRs(t, dataset)
			id, manifest, counts := registerReferenceRun(t, ctx, f, filepath.Join(root, dataset))
			if err := f.importer.Scan(ctx, f.url); err != nil {
				t.Fatal(err)
			}
			checkReferenceUDRs(t, h, id, want, "initial")

			// Scan skips completed runs. Replay the same manifest explicitly.
			if err := f.importer.ProcessRun(ctx, id, manifest, counts, f.db); err != nil {
				t.Fatal(err)
			}
			checkReferenceUDRs(t, h, id, want, "replay")
		})
	}
}

func registerReferenceRun(t *testing.T, ctx context.Context, f *reportFixture, src string) (int64, []byte, postgres.StageResult) {
	t.Helper()
	manifest, err := os.ReadFile(filepath.Join(src, "manifest.json"))
	if err != nil {
		t.Fatal(err)
	}
	var m struct {
		Files []struct{ Records int64 }
	}
	if err := json.Unmarshal(manifest, &m); err != nil {
		t.Fatal(err)
	}
	counts := postgres.StageResult{Status: postgres.Succeeded, FilesCount: int64(len(m.Files))}
	for _, file := range m.Files {
		counts.RecordsCount += file.Records
	}

	id, err := f.db.CreateRun(ctx, f.seed)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if _, err := f.pool.Exec(cleanup, "DELETE FROM cdr_generation_runs WHERE id=$1", id); err != nil {
			t.Error(err)
		}
	})

	dir := filepath.Join(f.importer.Input, fmt.Sprintf("run-%d", id))
	if err := os.Rename(src, dir); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := os.RemoveAll(dir); err != nil {
			t.Error(err)
		}
	})
	attempt, err := f.db.StartStage(ctx, id, postgres.Generation)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.db.FinishStage(ctx, id, postgres.Generation, attempt, counts); err != nil {
		t.Fatal(err)
	}
	return id, manifest, counts
}

func readReferenceUDRs(t *testing.T, dataset string) []map[string]any {
	t.Helper()
	path := filepath.Join("..", "..", "reference", "expected", "udr-"+dataset+".csv")
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	rows, err := csv.NewReader(f).ReadAll()
	if err != nil {
		t.Fatal(err)
	}
	const header = "msisdn,period_from,period_to,home_mcc,home_mnc,moc,moc_seconds,mtc,mtc_seconds,sms_mo,sms_mt,failed_attempts,roaming_events,roaming_seconds,partner_plmns,source_record_count,duplicates_skipped,partial_records_merged,partials_incomplete,late_records_included"
	if len(rows) != 11 || !reflect.DeepEqual(rows[0], strings.Split(header, ",")) {
		t.Fatalf("%s: expected 20 columns and 10 subscribers", path)
	}

	var want []map[string]any
	for i, r := range rows[1:] {
		if r[0] == "" || (i > 0 && rows[i][0] >= r[0]) {
			t.Fatalf("%s: invalid subscriber order at line %d", path, i+2)
		}
		if r[18] != "0" && r[18] != "1" {
			t.Fatalf("%s: invalid partials_incomplete at line %d", path, i+2)
		}
		partners := []any{}
		if r[14] != "" {
			for _, code := range strings.Split(r[14], "|") {
				partners = append(partners, code)
			}
		}
		n := func(i int) json.Number { return json.Number(r[i]) }
		want = append(want, map[string]any{
			"msisdn":    r[0],
			"period":    map[string]any{"from": r[1], "to": r[2]},
			"home_plmn": map[string]any{"mcc": r[3], "mnc": r[4]},
			"voice": map[string]any{
				"outgoing":        map[string]any{"events": n(5), "duration_sec": n(6)},
				"incoming":        map[string]any{"events": n(7), "duration_sec": n(8)},
				"failed_attempts": n(11),
			},
			"sms": map[string]any{"outgoing": n(9), "incoming": n(10)},
			"roaming": map[string]any{
				"events": n(12), "duration_sec": n(13), "partner_plmns": partners,
			},
			"source_record_count":    n(15),
			"duplicates_skipped":     n(16),
			"partial_records_merged": n(17),
			"partials_incomplete":    r[18] == "1",
			"late_records_included":  n(19),
		})
	}
	return want
}

func checkReferenceUDRs(t *testing.T, h http.Handler, id int64, want []map[string]any, phase string) {
	t.Helper()
	get := func(path string) any {
		t.Helper()
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, path, nil))
		if w.Code != http.StatusOK || !json.Valid(w.Body.Bytes()) {
			t.Fatalf("%s %s: HTTP %d: %s", phase, path, w.Code, w.Body.String())
		}
		dec := json.NewDecoder(bytes.NewReader(w.Body.Bytes()))
		dec.UseNumber()
		var result any
		if err := dec.Decode(&result); err != nil {
			t.Fatal(err)
		}
		return result
	}

	const endpoint = "/api/v1/udr"
	query := fmt.Sprintf("?month=2026-04&run_id=%d", id)
	list, ok := get(endpoint + query).(map[string]any)
	items, valid := list["items"].([]any)
	if !ok || !valid || len(items) != len(want) {
		t.Fatalf("%s: expected %d monthly UDRs, got %v", phase, len(want), list)
	}
	for i, expected := range want {
		msisdn := expected["msisdn"].(string)
		if !reflect.DeepEqual(items[i], expected) {
			t.Fatalf("%s monthly %s: got %v, want %v", phase, msisdn, items[i], expected)
		}
		single := get(endpoint + "/" + msisdn + query)
		if !reflect.DeepEqual(single, expected) {
			t.Fatalf("%s individual %s: got %v, want %v", phase, msisdn, single, expected)
		}
	}
	t.Logf("%s: %d monthly and individual UDRs matched", phase, len(want))
}
