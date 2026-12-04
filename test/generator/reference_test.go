package generator_test

import (
	"bytes"
	"encoding/csv"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"
)

func TestReferenceDatasets(t *testing.T) {
	reference, replay := t.TempDir(), t.TempDir()
	for _, dir := range []string{reference, replay} {
		cmd := exec.Command("go", "run", "./cmd/reference-generator", "-out-dir", dir)
		cmd.Dir = filepath.Join("..", "..")
		if output, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("reference generation failed: %v\n%s", err, output)
		}
	}
	for _, name := range []string{"clean", "dirty"} {
		t.Run(name, func(t *testing.T) {
			verifyReferenceDataset(t, filepath.Join(reference, name), filepath.Join(replay, name), name == "clean")
		})
	}
}

func verifyReferenceDataset(t *testing.T, reference, replay string, clean bool) {
	t.Helper()
	manifest, manifestBytes := readManifest(t, reference)
	_, replayManifest := readManifest(t, replay)
	if !bytes.Equal(manifestBytes, replayManifest) {
		t.Fatal("reference and replay manifests differ")
	}
	if manifest.Seed != 42 || manifest.Config.StartDate != "2026-04-01" || manifest.Config.Days != 30 || manifest.Config.Clean != clean {
		t.Fatalf("unexpected reference configuration: %+v", manifest)
	}
	for _, dir := range []string{reference, replay} {
		entries, err := os.ReadDir(dir)
		if err != nil || len(entries) != len(manifest.Files)+1 {
			t.Fatalf("expected %d CSV files and one manifest in %s, got %d entries, error %v", len(manifest.Files), dir, len(entries), err)
		}
	}

	subscribers := make(map[string]bool)
	recordIDs := make(map[string]bool)
	failed, partial, duplicates, late, defective := 0, 0, 0, 0, 0
	for _, file := range manifest.Files {
		data, err := os.ReadFile(filepath.Join(reference, file.Name))
		if err != nil {
			t.Fatal(err)
		}
		replayed, err := os.ReadFile(filepath.Join(replay, file.Name))
		if err != nil || !bytes.Equal(data, replayed) {
			t.Fatalf("reference and replay differ for %s, error %v", file.Name, err)
		}
		if fileSHA256(data) != file.SHA256 {
			t.Fatalf("manifest checksum mismatch for %s", file.Name)
		}
		rows, err := csv.NewReader(bytes.NewReader(data)).ReadAll()
		if err != nil || len(rows) != file.Records+1 || len(rows) < 2 {
			t.Fatalf("unexpected CSV contents for %s, got %d rows, error %v", file.Name, len(rows), err)
		}
		cols := make(map[string]int, len(rows[0]))
		for i, field := range rows[0] {
			cols[field] = i
		}
		for _, field := range []string{"served_msisdn", "record_id", "start_time", "ingest_time", "cause_for_term", "partial_type"} {
			if _, ok := cols[field]; !ok {
				t.Fatalf("missing %s in %s", field, file.Name)
			}
		}
		for _, row := range rows[1:] {
			subscribers[row[cols["served_msisdn"]]] = true
			id := row[cols["record_id"]]
			isDuplicate := recordIDs[id]
			recordIDs[id] = true
			start, startErr := time.Parse(time.RFC3339, row[cols["start_time"]])
			ingest, ingestErr := time.Parse(time.RFC3339, row[cols["ingest_time"]])
			if startErr != nil || ingestErr != nil {
				t.Fatalf("invalid timestamps for %s: %v, %v", id, startErr, ingestErr)
			}
			isLate := ingest.Sub(start) > 6*time.Hour
			isFailed := row[cols["cause_for_term"]] == "UNSUCCESSFUL_ATTEMPT"
			isPartial := row[cols["partial_type"]] != "NONE"
			if isFailed {
				failed++
			}
			if isPartial {
				partial++
			}
			if isDuplicate {
				duplicates++
			}
			if isLate {
				late++
			}
			if isFailed || isPartial || isDuplicate || isLate {
				defective++
			}
		}
	}
	if len(subscribers) != 10 {
		t.Errorf("got %d subscribers in CDRs, want 10", len(subscribers))
	}
	if clean && defective != 0 {
		t.Errorf("clean dataset has %d defective rows", defective)
	}
	if !clean && (defective < 200 || failed == 0 || partial == 0 || duplicates == 0 || late == 0) {
		t.Errorf("dirty dataset needs at least 200 defective rows across all classes, got %d", defective)
	}
	t.Logf("%d CSV files, %d defective rows (failed=%d, partial=%d, duplicate=%d, late=%d)", len(manifest.Files), defective, failed, partial, duplicates, late)
}
