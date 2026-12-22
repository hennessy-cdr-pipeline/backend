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
	const eventCount = 3001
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
	manifest, manifestBytes := readManifest(t, firstDir)
	otherManifestBytes, err := os.ReadFile(filepath.Join(secondDir, "manifest.json"))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(manifestBytes, otherManifestBytes) {
		t.Fatal("manifest.json differs between runs with the same seed")
	}
	settings := manifest.Config
	if manifest.Seed != 42 || settings.StartDate != "2028-02-14" || settings.Days != 30 ||
		settings.VoiceCount != (eventCount+1)/2 || settings.SMSCount != eventCount/2 || settings.Clean || settings.Window != "hour" {
		t.Fatalf("unexpected manifest seed or configuration: seed=%d, config=%+v", manifest.Seed, settings)
	}
	subscribers, err := os.ReadFile(filepath.Join("..", "..", "data", "subscribers.csv"))
	if err != nil {
		t.Fatal(err)
	}
	if want := fileSHA256(subscribers); settings.SubscribersSHA256 != want {
		t.Fatalf("subscriber checksum = %q, want %q", settings.SubscribersSHA256, want)
	}
	removeManifest := func(entry os.DirEntry) bool { return entry.Name() == "manifest.json" }
	first, second = slices.DeleteFunc(first, removeManifest), slices.DeleteFunc(second, removeManifest)
	if len(first) < 2 || len(first) != len(second) {
		t.Fatalf("expected multiple files and the same file count, got %d and %d", len(first), len(second))
	}
	if len(manifest.Files) != len(first) {
		t.Fatalf("manifest lists %d files, found %d CSV files", len(manifest.Files), len(first))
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
		listed := manifest.Files[i]
		if listed.Name != name || listed.Records != len(rows)-1 || listed.SHA256 != fileSHA256(data) {
			t.Fatalf("manifest entry %+v does not match %s with %d records", listed, name, len(rows)-1)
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
		VoiceCount:      10,
	}
	path := filepath.Join(dir, "existing.csv")
	original := []byte("existing data\n")
	if err := os.WriteFile(path, original, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := generator.GenerateCSV(cfg); err == nil {
		t.Fatal("generator accepted a nonempty output directory")
	}
	entries, err := os.ReadDir(dir)
	if err != nil || len(entries) != 1 || entries[0].Name() != filepath.Base(path) {
		t.Fatalf("nonempty output directory was modified: %v, error %v", entries, err)
	}
	contents, err := os.ReadFile(path)
	if err != nil || !bytes.Equal(contents, original) {
		t.Fatalf("existing data was modified: %q, error %v", contents, err)
	}
}
