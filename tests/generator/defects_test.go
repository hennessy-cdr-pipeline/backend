package generator_test

import (
	"encoding/csv"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/hennessy-cdr-pipeline/backend/internal/generator"
)

func TestGeneratorEmitsCDRDefects(t *testing.T) {
	dir := t.TempDir()
	cfg := generator.Config{
		OutputPath:      filepath.Join(dir, "clean.csv"),
		SubscribersPath: filepath.Join("..", "..", "data", "subscribers.csv"),
		Seed:            42,
		VoiceCount:      16_000,
		SMSCount:        4_000,
		Period:          &generator.Period{StartDate: "2028-02-14", Days: 30},
		Clean:           true,
	}
	clean := generateDefectTestCSV(t, cfg)
	cfg.OutputPath = filepath.Join(dir, "dirty.csv")
	cfg.Clean = false
	dirty := generateDefectTestCSV(t, cfg)
	if !slices.Equal(clean[0], dirty[0]) {
		t.Fatal("clean and dirty CSV headers differ")
	}
	columns := make(map[string]int, len(clean[0]))
	for i, name := range clean[0] {
		columns[name] = i
	}
	value := func(row []string, column string) string { return row[columns[column]] }
	seconds := func(row []string) int {
		duration, err := strconv.Atoi(value(row, "duration_sec"))
		if err != nil || duration < 0 {
			t.Fatalf("invalid duration_sec %q", value(row, "duration_sec"))
		}
		return duration
	}
	stamp := func(row []string, column string) time.Time {
		at, err := time.Parse(time.RFC3339, value(row, column))
		if err != nil {
			t.Fatalf("invalid %s %q: %v", column, value(row, column), err)
		}
		return at
	}

	events := cfg.VoiceCount + cfg.SMSCount
	if len(clean) != 1+events {
		t.Fatalf("clean CSV has %d events, want %d", len(clean)-1, events)
	}
	unique := make(map[string][]string)
	byChargingID := make(map[string][][]string)
	duplicates := 0
	for _, row := range dirty[1:] {
		id := value(row, "record_id")
		if id == "" {
			t.Fatal("empty record_id")
		}
		if original, ok := unique[id]; ok {
			if !slices.Equal(original, row) {
				t.Fatalf("duplicate record_id %s has different contents", id)
			}
			duplicates++
			continue
		}
		unique[id] = row
		chargingID := value(row, "charging_id")
		byChargingID[chargingID] = append(byChargingID[chargingID], row)
	}
	if len(byChargingID) != events {
		t.Fatalf("dirty CSV has %d logical events, want %d", len(byChargingID), events)
	}

	failed, longCalls, splitCalls, late := 0, 0, 0, 0
	for _, base := range clean[1:] {
		id := value(base, "charging_id")
		if value(base, "cause_for_term") != "NORMAL_RELEASE" || value(base, "partial_type") != "NONE" {
			t.Fatalf("defect in clean event %s", id)
		}
		rows := byChargingID[id]
		slices.SortFunc(rows, func(a, b []string) int {
			return strings.Compare(value(a, "sequence_number"), value(b, "sequence_number"))
		})
		wantDuration := seconds(base)
		isFailed := len(rows) == 1 && value(rows[0], "cause_for_term") == "UNSUCCESSFUL_ATTEMPT"
		if isFailed {
			failed++
			if typ := value(base, "record_type"); typ != "MOC" && typ != "MTC" {
				t.Fatalf("non-voice event %s is marked unsuccessful", id)
			}
			wantDuration = 0
		}
		if wantDuration >= 300 {
			longCalls++
		}
		wantParts := []string{"NONE"}
		if len(rows) == 3 && wantDuration >= 300 {
			wantParts = []string{"FIRST", "INTERMEDIATE", "LAST"}
			splitCalls++
		}
		if len(rows) != len(wantParts) {
			t.Fatalf("unexpected chain length %d for event %s with duration %d", len(rows), id, wantDuration)
		}

		baseStart, baseIngest := stamp(base, "start_time"), stamp(base, "ingest_time")
		elapsed := 0
		for i, row := range rows {
			wantCause := "NORMAL_RELEASE"
			switch {
			case isFailed:
				wantCause = "UNSUCCESSFUL_ATTEMPT"
			case wantParts[i] == "FIRST" || wantParts[i] == "INTERMEDIATE":
				wantCause = "PARTIAL_RECORD"
			}
			if value(row, "partial_type") != wantParts[i] || value(row, "sequence_number") != strconv.Itoa(i+1) || value(row, "cause_for_term") != wantCause {
				t.Fatalf("invalid partial type, sequence or termination for event %s, row %d", id, i+1)
			}
			for _, name := range []string{"record_type", "served_imsi", "served_msisdn", "calling_number", "called_number", "mcc", "mnc", "lac", "cell_id", "recording_entity", "roaming_flag", "partner_plmn"} {
				if value(row, name) != value(base, name) {
					t.Fatalf("event %s changed %s", id, name)
				}
			}
			offset := time.Duration(elapsed) * time.Second
			start, ingest := stamp(row, "start_time"), stamp(row, "ingest_time")
			if !start.Equal(baseStart.Add(offset)) {
				t.Fatalf("event %s has an incorrect start time for part %d", id, i+1)
			}
			wantSource := filepath.Base(cfg.OutputPath)
			if value(row, "source_file") != wantSource {
				t.Fatalf("event %s has an incorrect source file for part %d", id, i+1)
			}
			if delay := ingest.Sub(baseIngest.Add(offset)); delay != 0 {
				if delay < 6*time.Hour || delay > 12*time.Hour || ingest.Sub(start) <= 6*time.Hour {
					t.Fatalf("event %s has invalid late delay %s", id, delay)
				}
				late++
			}
			duration := seconds(row)
			if len(rows) > 1 && duration == 0 {
				t.Fatalf("event %s has an empty partial record", id)
			}
			elapsed += duration
		}
		if elapsed != wantDuration {
			t.Fatalf("event %s has total duration %d, want %d", id, elapsed, wantDuration)
		}
	}
	assertRate := func(name string, count, total int, minPercent, maxPercent float64) {
		t.Helper()
		percent := 100 * float64(count) / float64(total)
		t.Logf("%s: %d/%d (%.2f%%)", name, count, total, percent)
		if total == 0 || percent < minPercent || percent > maxPercent {
			t.Errorf("%s rate %.2f%% is outside [%.2f%%, %.2f%%]", name, percent, minPercent, maxPercent)
		}
	}
	assertRate("unsuccessful attempts", failed, events, 3, 8)
	assertRate("split long calls", splitCalls, longCalls, 1, 2)
	assertRate("duplicate CDRs", duplicates, len(unique), 0.5, 1)
	assertRate("late CDRs", late, len(unique), 1, 2)
	if len(unique) != events+2*splitCalls {
		t.Fatalf("got %d unique records for %d logical events and %d split calls", len(unique), events, splitCalls)
	}
}

func generateDefectTestCSV(t *testing.T, cfg generator.Config) [][]string {
	t.Helper()
	if err := generator.GenerateCSV(cfg); err != nil {
		t.Fatal(err)
	}
	file, err := os.Open(cfg.OutputPath)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	rows, err := csv.NewReader(file).ReadAll()
	if err != nil || len(rows) == 0 {
		t.Fatalf("could not read CSV: %v", err)
	}
	return rows
}
