package mediation_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/hennessy-cdr-pipeline/backend/internal/mediation"
	"github.com/hennessy-cdr-pipeline/backend/internal/postgres"
	"github.com/jackc/pgx/v5"
)

type recoveryStore struct {
	memoryStore
	receipts []postgres.Receipt
	output   postgres.FileOutput
	loads    int
}

func (s *recoveryStore) Receipts(context.Context, int64) ([]postgres.Receipt, error) {
	return s.receipts, nil
}

func (s *recoveryStore) FileOutput(context.Context, int64) (postgres.FileOutput, error) {
	s.loads++
	return s.output, nil
}

func TestRecoverySkipsCommittedSource(t *testing.T) {
	for _, tc := range []struct {
		name, second string
		duplicate    bool
	}{
		{"same event in another file", strings.Replace(voice, "a.csv", "b.csv", 1), true},
		{"changed duration", strings.Replace(voice, ",42,", ",43,", 1), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := newImporter(t)
			manifest, counts := writeRun(t, w, 7, tc.second)
			var m struct {
				Files []manifestFile `json:"files"`
			}
			if err := json.Unmarshal(manifest, &m); err != nil {
				t.Fatal(err)
			}
			when := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
			receipt := postgres.Receipt{ID: 1, Name: "a.csv", SHA256: m.Files[0].SHA256, ReceivedAt: when, Accepted: 1, Rejected: 1, Duplicates: 1}
			store := &recoveryStore{receipts: []postgres.Receipt{receipt}, output: postgres.FileOutput{
				Clean:    [][]string{{"r1", "MOC", "250011234567890", "79161234567", "79161234567", "79161234568", "2026-01-01T01:00:00Z", "42", "NORMAL_RELEASE", "250", "01", "1", "2", "MSC", "c1", "1", "NONE", "2026-01-01T01:01:00Z", "a.csv", "false", ""}},
				Rejected: []postgres.RejectedRow{{Raw: []byte(bad), Reason: "line 4: got 2 fields, want 21"}},
			}}
			if err := os.Remove(filepath.Join(w.Input, "run-7", "a.csv")); err != nil {
				t.Fatal(err)
			}
			if err := w.ProcessRun(t.Context(), 7, manifest, counts, store); err != nil {
				t.Fatal(err)
			}
			if len(store.files) != 1 || store.files[0].Name != "b.csv" {
				t.Fatalf("expected only b.csv, got %+v", store.files)
			}
			row := store.files[0].Rows[0]
			if row.Clean != nil || (row.DuplicateRecordID == "r1") != tc.duplicate || strings.Contains(row.Rejection, "conflicting record_id") == tc.duplicate {
				t.Fatalf("wrong disposition: %+v", row)
			}
			prefix := "a_" + receipt.SHA256[:12]
			for path, want := range map[string]string{
				"clean/" + prefix + ".csv":             "2026-01-01T01:00:00Z,42",
				"rejected/" + prefix + "_rejected.csv": "line 4: got 2 fields",
				"clean/ingestion.jsonl":                when.Format(time.RFC3339),
			} {
				data, err := os.ReadFile(filepath.Join(w.Output, "run-7", path))
				if err != nil || !strings.Contains(string(data), want) {
					t.Fatalf("restore %s: %s %v", path, data, err)
				}
			}
			b := postgres.Receipt{ID: 2, Name: "b.csv", SHA256: m.Files[1].SHA256, Rejected: 1}
			if tc.duplicate {
				b.Duplicates, b.Rejected = 1, 0
			}
			store.receipts = append(store.receipts, b)
			if err := os.Remove(filepath.Join(w.Input, "run-7", "b.csv")); err != nil {
				t.Fatal(err)
			}
			if err := w.ProcessRun(t.Context(), 7, manifest, counts, store); err != nil {
				t.Fatal(err)
			}
			if len(store.files) != 1 || store.loads != 1 {
				t.Fatal("completed run was processed twice")
			}
			changed := strings.Replace(string(manifest), receipt.SHA256, strings.Repeat("0", 64), 1)
			if err := w.ProcessRun(t.Context(), 7, []byte(changed), counts, store); err == nil || !strings.Contains(err.Error(), "differs from committed") {
				t.Fatalf("changed file: %v", err)
			}
		})
	}
}

func TestRunDeduplicationPostgres(t *testing.T) {
	url := os.Getenv("CDR_TEST_DATABASE_URL")
	if url == "" {
		t.Skip("CDR_TEST_DATABASE_URL is unset")
	}
	ctx := t.Context()
	w := newImporter(t)
	db, err := postgres.Open(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close(context.Background())
	conn, err := pgx.Connect(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(context.Background())
	for _, seed := range []int64{42, 43} {
		id, err := db.CreateRun(ctx, seed)
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if _, err := conn.Exec(ctx, "DELETE FROM cdr_generation_runs WHERE id=$1", id); err != nil {
				t.Error(err)
			}
		}()
		second := strings.Replace(voice, "a.csv", "b.csv", 1)
		want := "2|4|1|42|1|2|2"
		if seed == 43 {
			second = strings.Replace(second, ",42,", ",99,", 1)
			want = "2|4|1|42|2|1|1"
		}
		manifest, counts := writeRun(t, w, id, second)
		dir := filepath.Join(w.Input, fmt.Sprintf("run-%d", id))
		b := filepath.Join(dir, "b.csv")
		if err := os.Remove(b); err != nil {
			t.Fatal(err)
		}
		if err := w.ProcessRun(ctx, id, manifest, counts, db); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("expected interruption on missing b.csv, got %v", err)
		}
		if err := os.Remove(filepath.Join(dir, "a.csv")); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(b, []byte(header+second), 0644); err != nil {
			t.Fatal(err)
		}
		for replay := 0; replay < 2; replay++ {
			if err := w.ProcessRun(ctx, id, manifest, counts, db); err != nil {
				t.Fatal(err)
			}
			var got string
			err := conn.QueryRow(ctx, `WITH files AS (SELECT * FROM cdr_ingestion WHERE run_id=$1)
 SELECT concat_ws('|',count(*),
 (SELECT count(*) FROM cdr_raw JOIN files ON file_id=files.id),
 (SELECT count(*) FROM cdr_clean WHERE run_id=$1),
 (SELECT sum(duration_sec) FROM cdr_clean WHERE run_id=$1),
 (SELECT count(*) FROM cdr_rejected JOIN files ON file_id=files.id),
 sum(duplicates),
 (SELECT count(*) FROM cdr_raw r JOIN files f ON r.file_id=f.id
 JOIN cdr_clean c ON c.run_id=f.run_id AND c.record_id=r.duplicate_record_id
 WHERE r.is_duplicate AND c.served_msisdn='79161234567'))
 FROM files`, id).Scan(&got)
			if err != nil || got != want {
				t.Fatalf("run %d replay %d: got %q want %q err=%v", id, replay, got, want, err)
			}
		}
	}
}

func TestManualReplayDoesNotAppendJournal(t *testing.T) {
	w := newImporter(t)
	writeRun(t, w, 7, voice)
	opts := mediation.Options{SubscribersPath: w.Subscribers, AcceptedDir: filepath.Join(w.Output, "clean"), RejectedDir: filepath.Join(w.Output, "rejected")}
	writeRun(t, w, 8, voice)
	for i := 0; i < 2; i++ {
		r, err := mediation.ProcessFile(filepath.Join(w.Input, "run-7", "a.csv"), opts)
		if err != nil || r.SkippedDuplicate != (i == 1) {
			t.Fatalf("attempt %d: %+v %v", i, r, err)
		}
	}
	other, err := mediation.ProcessFile(filepath.Join(w.Input, "run-8", "a.csv"), opts)
	if err != nil || other.SkippedDuplicate || other.Accepted != 1 || other.Duplicates != 1 {
		t.Fatalf("independent run: %+v %v", other, err)
	}
	data, err := os.ReadFile(filepath.Join(opts.AcceptedDir, "run-7", "ingestion.jsonl"))
	if err != nil || strings.Count(string(data), "\n") != 1 {
		t.Fatalf("journal: %s %v", data, err)
	}
}
