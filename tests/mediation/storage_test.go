package mediation_test

import (
	"bytes"
	"context"
	"crypto/sha256"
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
	"github.com/jackc/pgx/v5/pgconn"
)

const header = "record_id,record_type,served_imsi,served_msisdn,calling_number,called_number,start_time,duration_sec,cause_for_term,mcc,mnc,lac,cell_id,recording_entity,charging_id,sequence_number,partial_type,ingest_time,source_file,roaming_flag,partner_plmn\r\n"
const voice = "r1,MOC,250011234567890,+79161234567,79161234567,79161234568,2026-01-01T04:00:00+03:00,42,NORMAL_RELEASE,250,01,1,2,MSC,c1,1,NONE,2026-01-01T04:01:00+03:00,a.csv,false,\r\n"
const bad = "broken,\"wrong, field count\"\r\n"

func writeRun(t *testing.T, w mediation.Importer, id int64, second string) ([]byte, postgres.StageResult) {
	t.Helper()
	return writeCSVRun(t, w, id, []string{voice, voice, bad}, []string{second})
}

func writeCSVRun(t *testing.T, w mediation.Importer, id int64, first, second []string) ([]byte, postgres.StageResult) {
	t.Helper()
	dir := filepath.Join(w.Input, fmt.Sprintf("run-%d", id))
	if err := os.MkdirAll(dir, 0755); err != nil {
		t.Fatal(err)
	}
	var files []manifestFile
	var counts postgres.StageResult
	counts.Status = postgres.Succeeded
	for _, f := range []struct {
		name, body string
		count      int
	}{{"a.csv", strings.Join(first, ""), len(first)}, {"b.csv", strings.Join(second, ""), len(second)}} {
		data := []byte(header + f.body)
		if err := os.WriteFile(filepath.Join(dir, f.name), data, 0644); err != nil {
			t.Fatal(err)
		}
		files = append(files, manifestFile{Name: f.name, Records: f.count, SHA256: fmt.Sprintf("%x", sha256.Sum256(data))})
		counts.RecordsCount += int64(f.count)
		counts.FilesCount++
	}
	manifest, err := json.Marshal(map[string]any{"files": files})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "manifest.json"), manifest, 0644); err != nil {
		t.Fatal(err)
	}
	return manifest, counts
}

func TestIngestionRows(t *testing.T) {
	w := newImporter(t)
	manifest, counts := writeRun(t, w, 7, voice)
	store := &memoryStore{}
	if err := w.ProcessRun(t.Context(), 7, manifest, counts, store); err != nil {
		t.Fatal(err)
	}
	if len(store.files) != 2 {
		t.Fatalf("saved %d files", len(store.files))
	}
	f := store.files[0]
	if f.Name != "a.csv" || len(f.Rows) != 3 || f.ReceivedAt.IsZero() || f.SHA256 != fmt.Sprintf("%x", sha256.Sum256([]byte(header+voice+voice+bad))) {
		t.Fatalf("unexpected file %+v", f)
	}
	first, dup, rejected := f.Rows[0], f.Rows[1], f.Rows[2]
	if string(first.Raw) != voice || first.Clean["served_msisdn"] != "79161234567" || first.Clean["start_time"] != "2026-01-01T01:00:00Z" {
		t.Fatalf("normalization: %+v", first)
	}
	if string(dup.Raw) != voice || dup.Clean != nil || dup.Rejection != "" || dup.DuplicateRecordID != "r1" {
		t.Fatalf("duplicate: %+v", dup)
	}
	if string(rejected.Raw) != bad || !strings.Contains(rejected.Rejection, "line 4: got 2 fields") {
		t.Fatalf("reject: %+v", rejected)
	}
	journal, err := os.ReadFile(filepath.Join(w.Output, "run-7", "clean", "ingestion.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	var entry struct {
		Time                           time.Time
		Accepted, Rejected, Duplicates int
	}
	if err := json.Unmarshal(bytes.Split(journal, []byte("\n"))[0], &entry); err != nil {
		t.Fatal(err)
	}
	if !entry.Time.Equal(f.ReceivedAt) || entry.Accepted != 1 || entry.Rejected != 1 || entry.Duplicates != 1 {
		t.Fatalf("journal: %+v", entry)
	}
}

// Inject a real unique-index violation after CSV validation. Invalid input
// bytes must now be rejected per row, not used to trigger database errors.
type duplicateOnCopy struct{ *postgres.Store }

func (s duplicateOnCopy) SaveFile(ctx context.Context, id int64, f *postgres.IngestedFile) error {
	if f.Name == "b.csv" {
		if len(f.Rows) != 1 || f.Rows[0].Clean == nil {
			return fmt.Errorf("expected a valid row in b.csv")
		}
		f.Rows[0].Clean["record_id"] = "r1"
	}
	return s.Store.SaveFile(ctx, id, f)
}

func TestFileRollbackPostgres(t *testing.T) {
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
	id, err := db.CreateRun(ctx, 42)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if _, err := conn.Exec(ctx, "DELETE FROM cdr_generation_runs WHERE id=$1", id); err != nil {
			t.Error(err)
		}
	}()

	manifest, counts := writeRun(t, w, id, strings.Replace(voice, "r1", "r2", 1))
	var pgErr *pgconn.PgError
	if err := w.ProcessRun(ctx, id, manifest, counts, duplicateOnCopy{db}); !errors.As(err, &pgErr) || pgErr.Code != "23505" || pgErr.ConstraintName != "cdr_clean_run_record_idx" {
		t.Fatalf("expected unique violation during COPY, got %v", err)
	}

	var ok bool
	err = conn.QueryRow(ctx, `SELECT count(*)=1 AND bool_and(
     i.file_name='a.csv' AND i.sha256=$2 AND i.received_at IS NOT NULL
     AND i.accepted=1 AND i.rejected=1 AND i.duplicates=1
     AND (SELECT count(*) FROM cdr_raw WHERE file_id=i.id)=3
     AND EXISTS (SELECT FROM cdr_raw WHERE file_id=i.id AND row_number=3 AND is_duplicate AND duplicate_record_id='r1' AND raw_record=$3)
     AND EXISTS (SELECT FROM cdr_clean WHERE file_id=i.id AND row_number=2 AND served_msisdn='79161234567'
         AND start_time='2026-01-01 01:00:00+00' AND duration_sec=42 AND NOT roaming_flag)
     AND EXISTS (SELECT FROM cdr_rejected JOIN cdr_raw USING(file_id,row_number)
         WHERE file_id=i.id AND row_number=4 AND raw_record=$4 AND rejection_reason LIKE 'line 4:%')
     ) FROM cdr_ingestion i WHERE i.run_id=$1`, id, fmt.Sprintf("%x", sha256.Sum256([]byte(header+voice+voice+bad))), []byte(voice), []byte(bad)).Scan(&ok)
	if err != nil || !ok {
		t.Fatalf("expected only the first file with all its rows: ok=%v err=%v", ok, err)
	}
}
