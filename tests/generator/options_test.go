package generator_test

import (
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/hennessy-cdr-pipeline/backend/internal/generator"
)

func TestWeeklyProfileAndCleanOverride(t *testing.T) {
	boost, full := 1e9, 100.0
	cfg := generator.Config{
		OutputPath:      filepath.Join(t.TempDir(), "custom.csv"),
		SubscribersPath: filepath.Join("..", "..", "data", "subscribers.csv"),
		Seed:            42, VoiceCount: 500, SMSCount: 500, Clean: true,
		Period: &generator.Period{StartDate: "2026-01-01", Days: 30},
		LoadProfile: &generator.LoadProfile{
			"monday": {{From: "08:15", To: "09:45", IncreasePercent: &boost}},
			"sunday": {{From: "23:00", To: "24:00", IncreasePercent: &boost}},
			"friday": {},
		},
		Defects: &generator.DefectConfig{FailedAttempts: &full, Duplicates: &full, LateRecords: &full, PartialRecords: &full},
	}
	rows := generateDefectTestCSV(t, cfg)
	if len(rows) != 1001 {
		t.Fatalf("clean rows: %d", len(rows)-1)
	}
	ingest := slices.Index(rows[0], "ingest_time")
	cause := slices.Index(rows[0], "cause_for_term")
	monday, sunday := 0, 0
	for _, row := range rows[1:] {
		at := simulatedStartFromIngest(t, row[ingest])
		minute := at.Hour()*60 + at.Minute()
		if at.Weekday() == time.Monday && minute >= 495 && minute < 585 {
			monday++
		}
		if at.Weekday() == time.Sunday && minute >= 1380 {
			sunday++
		}
		if row[cause] != "NORMAL_RELEASE" {
			t.Fatal("clean must override all defects")
		}
	}
	if monday+sunday < 990 || monday < 400 || sunday < 250 {
		t.Fatalf("peak counts monday=%d sunday=%d", monday, sunday)
	}
}

func TestExplicitDefectRates(t *testing.T) {
	zero, full, rate := 0.0, 100.0, 12.5
	cfg := generator.Config{
		OutputPath:      filepath.Join(t.TempDir(), "defects.csv"),
		SubscribersPath: filepath.Join("..", "..", "data", "subscribers.csv"),
		Seed:            42, VoiceCount: 600, SMSCount: 200,
		Defects: &generator.DefectConfig{FailedAttempts: &rate, Duplicates: &rate, LateRecords: &full, PartialRecords: &zero},
	}
	rows := generateDefectTestCSV(t, cfg)
	if len(rows) != 901 {
		t.Fatalf("got %d rows including duplicates", len(rows)-1)
	}
	seen := map[string]bool{}
	failed := 0
	for _, row := range rows[1:] {
		if seen[row[0]] {
			continue
		}
		seen[row[0]] = true
		if row[8] == "UNSUCCESSFUL_ATTEMPT" {
			failed++
		}
		start, err := time.Parse(time.RFC3339, row[6])
		if err != nil {
			t.Fatal(err)
		}
		ingest, err := time.Parse(time.RFC3339, row[17])
		if err != nil || ingest.Sub(start) <= 6*time.Hour || row[16] != "NONE" {
			t.Fatalf("unexpected late record or partial: %v", row)
		}
	}
	if len(seen) != 800 || failed != 100 {
		t.Fatalf("unique=%d failed=%d", len(seen), failed)
	}
	cfg.Defects = &generator.DefectConfig{FailedAttempts: &zero, Duplicates: &zero, LateRecords: &zero, PartialRecords: &full}
	cfg.OutputPath = filepath.Join(t.TempDir(), "partials.csv")
	parts := generateDefectTestCSV(t, cfg)
	if len(parts) <= 801 || (len(parts)-801)%2 != 0 {
		t.Fatalf("expected 3 parts per long call, got %d rows", len(parts)-1)
	}
	for _, row := range parts[1:] {
		if row[8] == "UNSUCCESSFUL_ATTEMPT" {
			t.Fatal("failed_attempts_percent=0 was ignored")
		}
	}
}
