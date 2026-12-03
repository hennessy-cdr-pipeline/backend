package generator_test

import (
	"bytes"
	"encoding/csv"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/hennessy-cdr-pipeline/backend/internal/generator"
)

func TestGeneratorExportsHourlyCDRFiles(t *testing.T) {
	const eventCount = 3000
	firstDir := t.TempDir()
	secondDir := filepath.Join(t.TempDir(), "new", "cdr")
	for _, dir := range []string{firstDir, secondDir} {
		cmd := exec.Command("go", "run", "./cmd/generator", "-count", strconv.Itoa(eventCount),
			"-start-date", "2028-02-14", "-days", "30", "-seed", "42", "-out-dir", dir)
		cmd.Dir = filepath.Join("..", "..")
		if output, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("generator failed: %v\n%s", err, output)
		}
	}
	first, err := os.ReadDir(firstDir)
	if err != nil {
		t.Fatal(err)
	}
	second, err := os.ReadDir(secondDir)
	if err != nil {
		t.Fatal(err)
	}
	if len(first) < 2 || len(first) != len(second) {
		t.Fatalf("expected multiple files and the same file count, got %d and %d", len(first), len(second))
	}

	skewByEntity := map[string]time.Duration{"MSC-MSK-01": 30 * time.Second, "MSC-MSK-02": -45 * time.Second}
	entities := make(map[string]bool)
	events := make(map[string]bool)
	seenRecords := make(map[string][]string)
	var hasLate, hasDuplicate, hasPartial, crossesHour bool
	for i, entry := range first {
		name := entry.Name()
		if entry.IsDir() || name != second[i].Name() || filepath.Ext(name) != ".csv" {
			t.Fatalf("unexpected output entry %q or mismatched second run", name)
		}
		data, err := os.ReadFile(filepath.Join(firstDir, name))
		if err != nil {
			t.Fatal(err)
		}
		other, err := os.ReadFile(filepath.Join(secondDir, name))
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(data, other) {
			t.Fatalf("different contents for %s with the same seed", name)
		}
		rows, err := csv.NewReader(bytes.NewReader(data)).ReadAll()
		if err != nil || len(rows) < 2 {
			t.Fatalf("expected a header and records in %s, got %d rows, error %v", name, len(rows), err)
		}
		columns := make(map[string]int, len(rows[0]))
		for i, column := range rows[0] {
			columns[column] = i
		}
		for _, column := range []string{"record_id", "charging_id", "recording_entity", "start_time", "ingest_time", "source_file", "partial_type"} {
			if _, ok := columns[column]; !ok {
				t.Fatalf("%s is missing column %s", name, column)
			}
		}
		var previousIngest time.Time
		for _, row := range rows[1:] {
			value := func(column string) string { return row[columns[column]] }
			entity := value("recording_entity")
			skew, ok := skewByEntity[entity]
			if !ok {
				t.Fatalf("unexpected recording entity %q", entity)
			}
			entities[entity] = true
			recorded, err := time.Parse(time.RFC3339, value("start_time"))
			if err != nil {
				t.Fatal(err)
			}
			actual := recorded.Add(-skew)
			wantName := entity + "_" + actual.Format("20060102_15") + "00.csv"
			if name != wantName || value("source_file") != name {
				t.Fatalf("event %s has window %s, actual file %s, source_file %q", value("record_id"), wantName, name, value("source_file"))
			}
			ingest, err := time.Parse(time.RFC3339, value("ingest_time"))
			if err != nil {
				t.Fatal(err)
			}
			if ingest.Before(previousIngest) {
				t.Fatalf("ingest_time decreased in %s from %s to %s", name, previousIngest, ingest)
			}
			previousIngest = ingest
			hasLate = hasLate || ingest.Sub(recorded) > 6*time.Hour
			crossesHour = crossesHour || ingest.Format("20060102_15") != actual.Format("20060102_15")
			hasPartial = hasPartial || value("partial_type") != "NONE"
			id := value("record_id")
			if seen, ok := seenRecords[id]; ok {
				if !slices.Equal(seen, row) {
					t.Fatalf("duplicate %s differs from its original", id)
				}
				hasDuplicate = true
			}
			seenRecords[id] = row
			events[value("charging_id")] = true
		}
	}
	if len(events) != eventCount || len(entities) != len(skewByEntity) || !hasLate || !hasDuplicate || !hasPartial || !crossesHour {
		t.Fatalf("incomplete export coverage: events=%d, entities=%v, late=%t, duplicate=%t, partial=%t, crossesHour=%t",
			len(events), entities, hasLate, hasDuplicate, hasPartial, crossesHour)
	}
}

func TestGeneratorRequiresEmptyWindowOutputDirectory(t *testing.T) {
	dir := t.TempDir()
	cfg := generator.Config{
		OutputDir:       dir,
		SubscribersPath: filepath.Join("..", "..", "data", "subscribers.csv"),
		Seed:            42,
	}
	if err := generator.GenerateCSV(cfg); err != nil {
		t.Fatal(err)
	}
	entries, err := os.ReadDir(dir)
	if err != nil || len(entries) != 0 {
		t.Fatalf("expected empty directory after a run with zero events, got %v, error %v", entries, err)
	}
	path := filepath.Join(dir, "existing.csv")
	original := []byte("existing data\n")
	if err := os.WriteFile(path, original, 0o644); err != nil {
		t.Fatal(err)
	}
	cfg.VoiceCount = 10
	if err := generator.GenerateCSV(cfg); err == nil {
		t.Fatal("generator accepted a nonempty output directory")
	}
	entries, err = os.ReadDir(dir)
	if err != nil || len(entries) != 1 || entries[0].Name() != filepath.Base(path) {
		t.Fatalf("nonempty output directory was modified: %v, error %v", entries, err)
	}
	contents, err := os.ReadFile(path)
	if err != nil || !bytes.Equal(contents, original) {
		t.Fatalf("existing data was modified: %q, error %v", contents, err)
	}
}
