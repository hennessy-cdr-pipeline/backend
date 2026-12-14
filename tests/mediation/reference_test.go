package mediation_test

import (
	"bytes"
	"context"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/hennessy-cdr-pipeline/backend/internal/postgres"
	"github.com/jackc/pgx/v5"
)

type referenceEntry struct {
	File, Checksum                 string
	Accepted, Rejected, Duplicates int
	Time                           time.Time
}

// The reference generator emits valid rows, including unsuccessful attempts.
// Compute per-file duplicate counts from input IDs, independently of mediation.
func referenceJournal(t *testing.T, dir string, manifest []byte) ([]referenceEntry, postgres.StageResult) {
	t.Helper()
	var m struct{ Files []manifestFile }
	if err := json.Unmarshal(manifest, &m); err != nil {
		t.Fatal(err)
	}
	counts := postgres.StageResult{Status: postgres.Succeeded, FilesCount: int64(len(m.Files))}
	seen := make(map[string]bool)
	var want []referenceEntry
	for _, f := range m.Files {
		data, err := os.ReadFile(filepath.Join(dir, f.Name))
		if err != nil {
			t.Fatal(err)
		}
		rows, err := csv.NewReader(bytes.NewReader(data)).ReadAll()
		if err != nil || len(rows) < 2 || len(rows) != f.Records+1 || rows[0][0] != "record_id" {
			t.Fatalf("invalid reference %s: %v", f.Name, err)
		}
		entry := referenceEntry{File: f.Name, Checksum: f.SHA256}
		for _, r := range rows[1:] {
			if seen[r[0]] {
				entry.Duplicates++
			} else {
				entry.Accepted++
				seen[r[0]] = true
			}
		}
		counts.RecordsCount += int64(f.Records)
		want = append(want, entry)
	}
	return want, counts
}

func checkReferenceJournal(t *testing.T, path string, want []referenceEntry) []byte {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	lines := bytes.Split(bytes.TrimSpace(data), []byte("\n"))
	if len(lines) != len(want) {
		t.Fatalf("journal length %d, want %d", len(lines), len(want))
	}
	for i, line := range lines {
		var got referenceEntry
		if err := json.Unmarshal(line, &got); err != nil {
			t.Fatal(err)
		}
		if got.Time.IsZero() {
			t.Fatalf("%s: missing receipt time", got.File)
		}
		expected := want[i]
		expected.Time = got.Time
		if got != expected {
			t.Fatalf("journal: got %+v, want %+v", got, expected)
		}
		want[i].Time = got.Time
	}
	return data
}

func TestReferenceMediation(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
	defer cancel()
	root := t.TempDir()
	cmd := exec.CommandContext(ctx, "go", "run", "./cmd/reference-generator", "-out-dir", root)
	cmd.Dir = filepath.Join("..", "..")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("%v: %s", err, out)
	}
	url := os.Getenv("CDR_TEST_DATABASE_URL")
	var db *postgres.Store
	var conn *pgx.Conn
	if url != "" {
		var err error
		db, err = postgres.Open(ctx, url)
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close(context.Background())
		conn, err = pgx.Connect(ctx, url)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { conn.Close(context.Background()) })
	}
	w := newImporter(t)
	// Keep both datasets in the database until the parent test finishes.
	parent := t
	var summary bytes.Buffer
	summary.WriteString("dataset,files,raw,accepted,rejected,duplicates\n")
	for i, dataset := range []string{"clean", "dirty"} {
		t.Run(dataset, func(t *testing.T) {
			id := int64(i + 1)
			if db != nil {
				var err error
				id, err = db.CreateRun(ctx, 42)
				if err != nil {
					t.Fatal(err)
				}
				parent.Cleanup(func() {
					cleanup, stop := context.WithTimeout(context.Background(), 10*time.Second)
					defer stop()
					if _, err := conn.Exec(cleanup, "DELETE FROM cdr_generation_runs WHERE id=$1", id); err != nil {
						t.Error(err)
					}
				})
			}
			name := fmt.Sprintf("run-%d", id)
			dir := filepath.Join(w.Input, name)
			if err := os.Rename(filepath.Join(root, dataset), dir); err != nil {
				t.Fatal(err)
			}
			manifest, err := os.ReadFile(filepath.Join(dir, "manifest.json"))
			if err != nil {
				t.Fatal(err)
			}
			want, counts := referenceJournal(t, dir, manifest)
			var accepted, dups int
			for _, r := range want {
				accepted += r.Accepted
				dups += r.Duplicates
			}
			if db == nil {
				if err := w.ProcessRun(ctx, id, manifest, counts, &memoryStore{}); err != nil {
					t.Fatal(err)
				}
			} else {
				attempt, err := db.StartStage(ctx, id, postgres.Generation)
				if err != nil {
					t.Fatal(err)
				}
				if err := db.FinishStage(ctx, id, postgres.Generation, attempt, counts); err != nil {
					t.Fatal(err)
				}
				if err := w.Scan(ctx, url); err != nil {
					t.Fatal(err)
				}
			}
			path := filepath.Join(w.Output, name, "clean", "ingestion.jsonl")
			journal := checkReferenceJournal(t, path, want)
			fmt.Fprintf(&summary, "%s,%d,%d,%d,0,%d\n", dataset, len(want), counts.RecordsCount, accepted, dups)
			t.Logf("files=%d raw=%d accepted=%d rejected=0 duplicates=%d", len(want), counts.RecordsCount, accepted, dups)
			t.Run("Postgres", func(t *testing.T) {
				if db == nil {
					t.Skip("CDR_TEST_DATABASE_URL is unset")
				}
				verify := func() []postgres.Receipt {
					t.Helper()
					receipts, err := db.Receipts(ctx, id)
					if err != nil || len(receipts) != len(want) {
						t.Fatalf("receipts=%d: %v", len(receipts), err)
					}
					for i, r := range receipts {
						got := referenceEntry{r.Name, r.SHA256, r.Accepted, r.Rejected, r.Duplicates, r.ReceivedAt.UTC()}
						if got != want[i] {
							t.Fatalf("database: got %+v, want %+v", got, want[i])
						}
					}
					checkReferenceDB(t, ctx, conn, id, dataset, counts, accepted, dups)
					return receipts
				}
				before := verify()
				// Scan skips successful stages. Re-submit the same manifest explicitly.
				if err := w.ProcessRun(ctx, id, manifest, counts, db); err != nil {
					t.Fatal(err)
				}
				data, err := os.ReadFile(path)
				if err != nil || !bytes.Equal(data, journal) {
					t.Fatalf("journal changed after replay: %v", err)
				}
				if !reflect.DeepEqual(before, verify()) {
					t.Fatal("database receipts changed after replay")
				}
				t.Log("10 subscribers matched before and after replay; receipts unchanged")
			})
		})
	}
	want, err := os.ReadFile(filepath.Join("..", "..", "reference", "expected", "ingestion-summary.csv"))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(summary.Bytes(), want) {
		t.Fatalf("ingestion summary mismatch\nwant:\n%s\ngot:\n%s", want, summary.Bytes())
	}
}

func checkReferenceDB(t *testing.T, ctx context.Context, conn *pgx.Conn, id int64, dataset string, counts postgres.StageResult, accepted, dups int) {
	t.Helper()
	var raw, clean, rejected, duplicates int
	err := conn.QueryRow(ctx, `SELECT count(*), count(c.record_id), count(j.row_number),count(*) FILTER(WHERE r.is_duplicate)
 FROM cdr_ingestion i JOIN cdr_raw r ON r.file_id=i.id
 LEFT JOIN cdr_clean c USING(file_id,row_number)
 LEFT JOIN cdr_rejected j USING(file_id,row_number)
 WHERE i.run_id=$1 AND EXISTS (SELECT 1 FROM cdr_run_stages WHERE run_id=$1 AND stage='mediation'
 AND status='succeeded' AND records_count=$2 AND files_count=$3)`, id, counts.RecordsCount, counts.FilesCount).Scan(&raw, &clean, &rejected, &duplicates)
	if err != nil || int64(raw) != counts.RecordsCount || clean != accepted || rejected != 0 || duplicates != dups {
		t.Fatalf("stage/storage: raw=%d clean=%d rejected=%d duplicates=%d err=%v", raw, clean, rejected, duplicates, err)
	}
	want, err := os.ReadFile(filepath.Join("..", "..", "reference", "expected", "mediation-"+dataset+".csv"))
	if err != nil {
		t.Fatal(err)
	}
	var got bytes.Buffer
	_, err = conn.PgConn().CopyTo(ctx, &got, fmt.Sprintf(`COPY (
 SELECT served_msisdn AS msisdn,
 count(*) FILTER(WHERE record_type='MOC') AS moc,
 coalesce(sum(voice_duration_sec) FILTER(WHERE record_type='MOC'),0) AS moc_seconds,
 count(*) FILTER(WHERE record_type='MTC') AS mtc,
 coalesce(sum(voice_duration_sec) FILTER(WHERE record_type='MTC'),0) AS mtc_seconds,
 count(*) FILTER(WHERE record_type='SMS_MO') AS sms_mo,
 count(*) FILTER(WHERE record_type='SMS_MT') AS sms_mt,
 sum(failed_attempts) AS failed_attempts,
 count(*) FILTER(WHERE roaming_flag) AS roaming_events,
 coalesce(sum(voice_duration_sec) FILTER(WHERE roaming_flag),0) AS roaming_seconds,
 sum(source_record_count) AS source_record_count,
 sum(partial_records_merged) AS partial_records_merged,
 bool_or(partials_incomplete)::int AS partials_incomplete,
 sum(late_records_included) AS late_records_included
 FROM cdr_events WHERE run_id=%d GROUP BY served_msisdn ORDER BY served_msisdn
 ) TO STDOUT WITH (FORMAT CSV, HEADER)`, id))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got.Bytes(), want) {
		t.Fatalf("mediation totals differ for %s\nwant:\n%s\ngot:\n%s", dataset, want, got.Bytes())
	}
}
