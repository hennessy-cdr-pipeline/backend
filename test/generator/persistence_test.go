package generator_test

import (
	"bytes"
	"context"
	"encoding/csv"
	"errors"
	"fmt"
	"iter"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/hennessy-cdr-pipeline/backend/internal/generator"
	"github.com/hennessy-cdr-pipeline/backend/internal/generator/postgres"
	"github.com/jackc/pgx/v5"
)

func TestGeneratorRemovesExportWhenPersistenceFails(t *testing.T) {
	storeErr := errors.New("persistence failed")
	cfg := generator.Config{
		OutputDir:       t.TempDir(),
		SubscribersPath: filepath.Join("..", "..", "data", "subscribers.csv"),
		VoiceCount:      5,
		SMSCount:        5,
		Clean:           true,
		Persist: func(records iter.Seq[generator.CDRRecord]) error {
			if got := len(slices.Collect(records)); got != 10 {
				t.Errorf("persistence received %d records, want 10", got)
			}
			return storeErr
		},
	}
	if err := generator.GenerateCSV(cfg); !errors.Is(err, storeErr) {
		t.Fatalf("expected a persistence error, got %v", err)
	}
	entries, err := os.ReadDir(cfg.OutputDir)
	if err != nil || len(entries) != 0 {
		t.Fatalf("expected failed export to leave an empty directory, got %v, error %v", entries, err)
	}
}

func TestGeneratorPersistsCDRsInPostgres(t *testing.T) {
	databaseURL := os.Getenv("CDR_TEST_DATABASE_URL")
	if databaseURL == "" {
		t.Skip("CDR_TEST_DATABASE_URL is unset")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	conn, err := pgx.Connect(ctx, databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(context.Background())

	const seed = 42
	cfg := generator.Config{
		OutputDir:       t.TempDir(),
		SubscribersPath: filepath.Join("..", "..", "data", "subscribers.csv"),
		Seed:            seed,
		VoiceCount:      1600,
		SMSCount:        1600,
		Period:          &generator.Period{StartDate: "2026-04-01", Days: 30},
	}
	runID, err := postgres.GenerateRun(ctx, databaseURL, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if _, err := conn.Exec(ctx, "DELETE FROM cdr_generation_runs WHERE id = $1", runID); err != nil {
			t.Error(err)
		}
	}()
	var storedSeed int64
	if err := conn.QueryRow(ctx, "SELECT seed FROM cdr_generation_runs WHERE id = $1", runID).Scan(&storedSeed); err != nil || storedSeed != seed {
		t.Fatalf("stored seed %d, want %d, error %v", storedSeed, seed, err)
	}
	var databaseCSV bytes.Buffer
	// Format the two timestamps in UTC and compare all columns with the CSV export.
	query := fmt.Sprintf(`COPY (
    SELECT record_id, record_type, served_imsi, served_msisdn, calling_number, called_number,
           to_char(start_time AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS"Z"'), duration_sec,
           cause_for_term, mcc, mnc, lac, cell_id, recording_entity, charging_id, sequence_number,
           partial_type, to_char(ingest_time AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS"Z"'),
           source_file, roaming_flag::text, partner_plmn
      FROM cdr_generated_records WHERE run_id = %d ORDER BY row_number
) TO STDOUT WITH (FORMAT csv)`, runID)
	if _, err := conn.PgConn().CopyTo(ctx, &databaseCSV, query); err != nil {
		t.Fatal(err)
	}
	rows, err := csv.NewReader(&databaseCSV).ReadAll()
	if err != nil {
		t.Fatal(err)
	}
	manifest, _ := readManifest(t, cfg.OutputDir)
	index := 0
	for _, file := range manifest.Files {
		data, err := os.ReadFile(filepath.Join(cfg.OutputDir, file.Name))
		if err != nil {
			t.Fatal(err)
		}
		csvRows, err := csv.NewReader(bytes.NewReader(data)).ReadAll()
		if err != nil {
			t.Fatal(err)
		}
		for _, row := range csvRows[1:] {
			for _, column := range []int{6, 17} {
				at, err := time.Parse(time.RFC3339, row[column])
				if err != nil {
					t.Fatal(err)
				}
				row[column] = at.UTC().Format(time.RFC3339)
			}
			if index >= len(rows) || !slices.Equal(row, rows[index]) {
				t.Fatalf("PostgreSQL row %d differs from CSV record %s in %s", index+1, row[0], file.Name)
			}
			index++
		}
	}
	if index != len(rows) || index <= cfg.VoiceCount+cfg.SMSCount {
		t.Fatalf("expected matching CSV and database row counts including defects, got %d and %d", index, len(rows))
	}
	store, err := postgres.Open(ctx, databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close(context.Background())
	stages, err := store.GetStages(ctx, runID)
	if err != nil {
		t.Fatal(err)
	}
	if len(stages) != 2 || stages[0].Stage != postgres.Generation || stages[0].Attempt != 1 ||
		stages[0].Status != postgres.Succeeded || stages[0].RecordsCount != int64(index) ||
		stages[0].FilesCount != int64(len(manifest.Files)) || stages[1].Stage != postgres.Mediation ||
		stages[1].Status != postgres.Pending || stages[1].Attempt != 0 {
		t.Fatalf("unexpected stage statuses: %+v", stages)
	}
}
