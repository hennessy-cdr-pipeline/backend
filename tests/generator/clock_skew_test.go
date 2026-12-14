package generator_test

import (
	"encoding/csv"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/hennessy-cdr-pipeline/backend/internal/generator"
)

func TestGeneratorUsesRecordingEntityClockSkew(t *testing.T) {
	cfg := generator.Config{
		OutputPath:      filepath.Join(t.TempDir(), "cdr.csv"),
		SubscribersPath: filepath.Join("..", "..", "data", "subscribers.csv"),
		Seed:            42,
		Clean:           true,
		VoiceCount:      1000,
		SMSCount:        1000,
		Period:          &generator.Period{StartDate: "2028-02-14", Days: 30},
	}
	if err := generator.GenerateCSV(cfg); err != nil {
		t.Fatal(err)
	}
	file, err := os.Open(cfg.OutputPath)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	rows, err := csv.NewReader(file).ReadAll()
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 1+cfg.VoiceCount+cfg.SMSCount {
		t.Fatalf("got %d CSV rows, want %d", len(rows), 1+cfg.VoiceCount+cfg.SMSCount)
	}
	columns := make(map[string]int, len(rows[0]))
	for i, name := range rows[0] {
		columns[name] = i
	}
	for _, name := range []string{"recording_entity", "start_time", "ingest_time", "source_file"} {
		if _, ok := columns[name]; !ok {
			t.Fatalf("CSV header is missing %q", name)
		}
	}
	wantSkew := map[string]time.Duration{
		"MSC-MSK-01": 30 * time.Second,
		"MSC-MSK-02": -45 * time.Second,
	}
	seen := make(map[string]bool)
	crossedHour := false
	for _, row := range rows[1:] {
		entity := row[columns["recording_entity"]]
		want, ok := wantSkew[entity]
		if !ok {
			t.Fatalf("unexpected recording_entity %q", entity)
		}
		seen[entity] = true
		actualStart := simulatedStartFromIngest(t, row[columns["ingest_time"]])
		if actualStart.Second() != 0 {
			t.Fatalf("ingest_time implies an off-minute simulated start %s", actualStart)
		}
		recordedStart, err := time.Parse(time.RFC3339, row[columns["start_time"]])
		if err != nil {
			t.Fatal(err)
		}
		if _, offset := recordedStart.Zone(); offset != 3*60*60 {
			t.Fatalf("start_time %s has an unexpected UTC offset", recordedStart)
		}
		if got := recordedStart.Sub(actualStart); got != want {
			t.Fatalf("%s has clock skew %s, want %s", entity, got, want)
		}
		hour := actualStart.Format("20060102_15")
		if source, wantSource := row[columns["source_file"]], filepath.Base(cfg.OutputPath); source != wantSource {
			t.Fatalf("source_file = %q, want %q", source, wantSource)
		}
		crossedHour = crossedHour || recordedStart.Format("20060102_15") != hour
	}
	if len(seen) != len(wantSkew) || !crossedHour {
		t.Fatalf("sample should cover both recording entities and an hour boundary, got entities %v and crossedHour=%t", seen, crossedHour)
	}
}

func simulatedStartFromIngest(t *testing.T, value string) time.Time {
	t.Helper()
	ingest, err := time.Parse(time.RFC3339, value)
	if err != nil {
		t.Fatalf("invalid ingest_time %q: %v", value, err)
	}
	return ingest.Add(-5 * time.Minute)
}
