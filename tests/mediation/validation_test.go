package mediation_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/hennessy-cdr-pipeline/backend/internal/mediation"
	"github.com/hennessy-cdr-pipeline/backend/internal/postgres"
	"github.com/jackc/pgx/v5"
)

func cdr(changes ...string) string {
	keys := strings.Split(strings.TrimSpace(header), ",")
	row := strings.Split(strings.TrimSpace(voice), ",")
	for i := 0; i < len(changes); i += 2 {
		found := false
		for j, key := range keys {
			if key == changes[i] {
				row[j] = changes[i+1]
				found = true
				break
			}
		}
		if !found {
			panic("unknown test column " + changes[i])
		}
	}
	return strings.Join(row, ",") + "\r\n"
}

func validationInput(t *testing.T, data string, n int) (mediation.Importer, []byte, postgres.StageResult) {
	t.Helper()
	w := newImporter(t)
	dir := filepath.Join(w.Input, "run-1")
	if err := os.Mkdir(dir, 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "a.csv"), []byte(data), 0644); err != nil {
		t.Fatal(err)
	}
	manifest, err := json.Marshal(map[string]any{"files": []manifestFile{{Name: "a.csv", Records: n, SHA256: fmt.Sprintf("%x", sha256.Sum256([]byte(data)))}}})
	if err != nil {
		t.Fatal(err)
	}
	return w, manifest, postgres.StageResult{RecordsCount: int64(n), FilesCount: 1}
}

func processRows(t *testing.T, data string, n int) (mediation.Importer, []postgres.IngestedRow) {
	t.Helper()
	w, m, counts := validationInput(t, data, n)
	store := &memoryStore{}
	if err := w.ProcessRun(t.Context(), 1, m, counts, store); err != nil {
		t.Fatal(err)
	}
	if len(store.files) != 1 || len(store.files[0].Rows) != n {
		t.Fatalf("expected one file with %d rows", n)
	}
	return w, store.files[0].Rows
}

func TestCSVSchema(t *testing.T) {
	for _, tc := range []struct{ name, input, want string }{
		{"empty", "", "read CSV header"},
		{"missing", strings.Replace(header, "record_type,", "", 1), "missing required CSV column"},
		{"duplicate", strings.Replace(header, "record_type", "record_id", 1), "duplicate CSV column"},
		{"unknown", "other," + header, "unexpected CSV columns"},
		{"blank", "," + header, "invalid CSV column"},
		{"bad encoding", "\xff" + header, "invalid CSV column"},
		{"NUL", "\x00" + header, "invalid CSV column"},
		{"invalid quote", "\"broken\r\n" + voice, "read CSV header"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w, m, counts := validationInput(t, tc.input, 1)
			store := &memoryStore{}
			err := w.ProcessRun(t.Context(), 1, m, counts, store)
			if err == nil || !strings.Contains(err.Error(), tc.want) || len(store.files) != 0 {
				t.Fatalf("got %v, saved %d files", err, len(store.files))
			}
		})
	}
	reordered := "\ufeff" + strings.Replace(header, "record_id,record_type", "\"record_type\",record_id", 1)
	_, rows := processRows(t, reordered+strings.Replace(voice, "r1,MOC", "MOC,r1", 1), 1)
	if rows[0].Clean["record_id"] != "r1" {
		t.Fatalf("BOM or order: %+v", rows[0])
	}
}

func TestCDRValidation(t *testing.T) {
	type invalidRow struct {
		reason string
		fields []string
	}
	cases := []invalidRow{
		{"unsupported record_type", []string{"record_type", "DATA"}},
		{"unsupported cause_for_term", []string{"cause_for_term", "OK"}},
		{"unsupported partial_type", []string{"partial_type", "MIDDLE"}},
		{"sequence_number", []string{"sequence_number", "0"}},
		{"sequence_number", []string{"sequence_number", "2"}},
		{"start_time", []string{"start_time", "2026-02-29T04:00:00Z"}},
		{"ingest_time", []string{"ingest_time", "2026-01-01T04:00:00"}},
		{"start_time", []string{"start_time", "2026-01-01T04:00:00+24:00"}},
		{"duration_sec", []string{"duration_sec", "-1"}},
		{"duration_sec", []string{"duration_sec", "1.5"}},
		{"positive duration", []string{"duration_sec", "0"}},
		{"positive duration", []string{"duration_sec", "0", "record_type", "MTC", "called_number", "79161234567"}},
		{"unknown served_msisdn", []string{"served_msisdn", "70000000000", "calling_number", "70000000000"}},
		{"served_imsi", []string{"served_imsi", "250011234567891"}},
		{"calling_number", []string{"calling_number", "79161234568"}},
		{"called_number", []string{"record_type", "SMS_MT"}},
		{"called_number", []string{"called_number", "7+9161234568"}},
		{"served_msisdn", []string{"served_msisdn", "123"}},
		{"mcc", []string{"mcc", "2X0"}},
		{"mnc", []string{"mnc", "1"}},
		{"roaming_flag", []string{"roaming_flag", "yes"}},
		{"partner_plmn", []string{"roaming_flag", "true"}},
		{"partner_plmn", []string{"roaming_flag", "", "mcc", "262"}},
		{"partner_plmn", []string{"roaming_flag", "true", "partner_plmn", "26-201"}},
	}
	for _, key := range strings.Split(strings.TrimSpace(header), ",") {
		if key != "roaming_flag" && key != "partner_plmn" {
			cases = append(cases, invalidRow{"required field " + key, []string{key, " "}})
		}
	}
	var input strings.Builder
	input.WriteString(header)
	for _, tc := range cases {
		input.WriteString(cdr(tc.fields...))
	}
	input.WriteString(voice)
	_, rows := processRows(t, input.String(), len(cases)+1)
	for i, tc := range cases {
		if !strings.Contains(rows[i].Rejection, tc.reason) {
			t.Errorf("%v: want %q, got %q", tc.fields, tc.reason, rows[i].Rejection)
		}
	}
	if rows[len(cases)].Clean == nil {
		t.Fatal("valid record after rejects was lost")
	}
}

func TestCDRNormalization(t *testing.T) {
	data := header +
		cdr("served_msisdn", "+7 916-123-45-67", "calling_number", "9161234567", "called_number", "+7-916-123-45-68", "roaming_flag", "", "start_time", "2026-01-01T01:00:00.123400+03:00") +
		cdr("record_id", "r2", "record_type", "SMS_MT", "calling_number", "79161234568", "called_number", "79161234567", "duration_sec", "0", "roaming_flag", "", "mcc", "262", "partner_plmn", "262-01") +
		cdr("record_id", "r3", "record_type", "MTC", "called_number", "79161234567", "duration_sec", "0", "cause_for_term", "UNSUCCESSFUL_ATTEMPT") +
		cdr("record_id", "r4", "record_type", "SMS_MO", "duration_sec", "0", "mnc", "123", "partner_plmn", "262123", "roaming_flag", "true", "mcc", "262") +
		cdr("record_id", "r5", "cause_for_term", "PARTIAL_RECORD", "partial_type", "FIRST", "recording_entity", "\"MSC,\nWest\"") +
		cdr("record_id", "r6", "cause_for_term", "ABNORMAL_RELEASE")
	_, rows := processRows(t, data, 6)
	for i, r := range rows {
		if r.Clean == nil {
			t.Fatalf("row %d: %s", i, r.Rejection)
		}
	}
	for key, want := range map[string]string{"served_msisdn": "79161234567", "calling_number": "79161234567", "called_number": "79161234568", "start_time": "2025-12-31T22:00:00.1234Z", "ingest_time": "2026-01-01T01:01:00Z", "roaming_flag": "false"} {
		if got := rows[0].Clean[key]; got != want {
			t.Errorf("%s=%q, want %q", key, got, want)
		}
	}
	if rows[1].Clean["roaming_flag"] != "true" || rows[1].Clean["partner_plmn"] != "26201" || rows[4].Clean["recording_entity"] != "MSC,\nWest" {
		t.Fatal("roaming or quoted field changed")
	}
}

func TestMalformedRowIsolation(t *testing.T) {
	broken := []string{"\"unterminated\r\n", bad, "bad\"quote,field\r\n", cdr("record_id", "nul\x00"), cdr("record_id", "invalid\xff"), "extra," + voice}
	reasons := []string{"malformed CSV", "got 2 fields", "malformed CSV", "NUL", "UTF-8", "got 22 fields"}
	var input strings.Builder
	input.WriteString(header)
	for i, line := range broken {
		input.WriteString(line)
		input.WriteString(cdr("record_id", fmt.Sprint(i)))
	}
	w, rows := processRows(t, input.String(), 2*len(broken))
	for i, line := range broken {
		if string(rows[2*i].Raw) != line || !strings.Contains(rows[2*i].Rejection, reasons[i]) || rows[2*i+1].Clean["record_id"] != fmt.Sprint(i) {
			t.Errorf("failed isolation at %d: %+v", i, rows[2*i:2*i+2])
		}
	}
	paths, err := filepath.Glob(filepath.Join(w.Output, "run-1", "rejected", "*.csv"))
	if err != nil || len(paths) != 1 {
		t.Fatalf("rejected CSV: %v %v", paths, err)
	}
	data, err := os.ReadFile(paths[0])
	if err != nil || !utf8.Valid(data) || bytes.Contains(data, []byte{0}) {
		t.Fatalf("invalid rejection export: %v", err)
	}
	rejected, err := csv.NewReader(bytes.NewReader(data)).ReadAll()
	if err != nil || len(rejected) != len(broken)+1 || len(rejected[0]) != 22 {
		t.Fatalf("inconsistent CSV: %v", err)
	}
	for i, reason := range reasons {
		if !strings.Contains(rejected[i+1][21], reason) {
			t.Errorf("reason %d: %v", i, rejected[i+1])
		}
	}
}

func TestCSVValidationPostgres(t *testing.T) {
	url := os.Getenv("CDR_TEST_DATABASE_URL")
	if url == "" {
		t.Skip("CDR_TEST_DATABASE_URL is unset")
	}
	ctx := t.Context()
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
	w := newImporter(t)
	dir := filepath.Join(w.Input, fmt.Sprintf("run-%d", id))
	if err := os.Mkdir(dir, 0755); err != nil {
		t.Fatal(err)
	}
	invalid := cdr("record_id", "r2\x00")
	publish := func(h string) {
		t.Helper()
		data := []byte(h + invalid + cdr("start_time", "2026-01-01T04:00:00.123400+03:00"))
		if err := os.WriteFile(filepath.Join(dir, "a.csv"), data, 0644); err != nil {
			t.Fatal(err)
		}
		m, err := json.Marshal(map[string]any{"files": []manifestFile{{Name: "a.csv", Records: 2, SHA256: fmt.Sprintf("%x", sha256.Sum256(data))}}})
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "manifest.json"), m, 0644); err != nil {
			t.Fatal(err)
		}
	}
	publish(strings.Replace(header, "record_type,", "", 1))
	attempt, err := db.StartStage(ctx, id, postgres.Generation)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.FinishStage(ctx, id, postgres.Generation, attempt, postgres.StageResult{Status: postgres.Succeeded, FilesCount: 1, RecordsCount: 2}); err != nil {
		t.Fatal(err)
	}
	if err := w.Scan(ctx, url); err == nil {
		t.Fatal("expected invalid header to fail the run")
	}
	stages, err := db.GetStages(ctx, id)
	if err != nil || len(stages) != 2 || stages[1].Status != postgres.Failed || !strings.Contains(stages[1].LastError, "missing required CSV column") {
		t.Fatalf("bad stage: %+v %v", stages, err)
	}
	if files, err := db.Receipts(ctx, id); err != nil || len(files) != 0 {
		t.Fatalf("invalid header was committed: %+v %v", files, err)
	}
	publish(header)
	control := postgres.MediationControl{DatabaseURL: url}
	if err := control.Retry(ctx, id); err != nil {
		t.Fatal(err)
	}
	if err := w.Scan(ctx, url); err != nil {
		t.Fatal(err)
	}
	stages, err = db.GetStages(ctx, id)
	if err != nil || len(stages) != 2 || stages[1].Status != postgres.Succeeded || stages[1].RecordsCount != 2 {
		t.Fatalf("retry: %+v %v", stages, err)
	}
	receipts, err := db.Receipts(ctx, id)
	if err != nil || len(receipts) != 1 {
		t.Fatalf("receipts: %+v %v", receipts, err)
	}
	output, err := db.FileOutput(ctx, receipts[0].ID)
	if err != nil || len(output.Clean) != 1 || output.Clean[0][6] != "2026-01-01T01:00:00.1234Z" {
		t.Fatalf("recovered start_time: %+v %v", output, err)
	}
	var ok bool
	err = conn.QueryRow(ctx, `SELECT i.accepted=1 AND i.rejected=1 AND raw.raw_record=$2
     AND r.rejection_reason LIKE '%NUL%' AND c.record_id='r1'
     FROM cdr_ingestion i JOIN cdr_raw raw ON raw.file_id=i.id AND raw.row_number=2
     JOIN cdr_rejected r ON r.file_id=i.id AND r.row_number=2
     JOIN cdr_clean c ON c.file_id=i.id AND c.row_number=3 WHERE i.run_id=$1`, id, []byte(invalid)).Scan(&ok)
	if err != nil || !ok {
		t.Fatalf("raw, clean and rejected rows: %v %v", ok, err)
	}
}
