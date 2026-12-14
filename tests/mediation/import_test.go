package mediation_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/hennessy-cdr-pipeline/backend/internal/generator"
	"github.com/hennessy-cdr-pipeline/backend/internal/mediation"
	"github.com/hennessy-cdr-pipeline/backend/internal/postgres"
	"github.com/jackc/pgx/v5"
)

type manifestFile struct {
	Name    string `json:"name"`
	Records int    `json:"records"`
	SHA256  string `json:"sha256"`
}

type memoryStore struct {
	files []postgres.IngestedFile
}

func (s *memoryStore) Receipts(context.Context, int64) ([]postgres.Receipt, error) {
	return nil, nil
}

func (s *memoryStore) FileOutput(context.Context, int64) (postgres.FileOutput, error) {
	return postgres.FileOutput{}, errors.New("unexpected recovery")
}

func (s *memoryStore) SaveFile(_ context.Context, _ int64, f *postgres.IngestedFile) error {
	s.files = append(s.files, *f)
	return nil
}

func newImporter(t *testing.T) mediation.Importer {
	return mediation.Importer{Input: t.TempDir(), Output: t.TempDir(), Subscribers: filepath.Join("..", "..", "data", "subscribers.csv")}
}

func generate(t *testing.T, w mediation.Importer, id int64) (string, []byte, postgres.StageResult) {
	t.Helper()
	name := fmt.Sprintf("run-%d", id)
	dir := filepath.Join(w.Input, name)
	if err := generator.GenerateCSV(generator.Config{OutputDir: dir, SubscribersPath: w.Subscribers, Seed: id, VoiceCount: 8, SMSCount: 2, Clean: true}); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(filepath.Join(dir, "manifest.json"))
	if err != nil {
		t.Fatal(err)
	}
	var m struct {
		Files []manifestFile `json:"files"`
	}
	if err := json.Unmarshal(data, &m); err != nil {
		t.Fatal(err)
	}
	return name, data, postgres.StageResult{Status: postgres.Succeeded, FilesCount: int64(len(m.Files)), RecordsCount: 10}
}

func TestPublishCleanRuns(t *testing.T) {
	w := newImporter(t)
	for _, id := range []int64{1, 2} {
		name, data, counts := generate(t, w, id)
		if err := os.WriteFile(filepath.Join(w.Input, name, "extra.csv"), []byte("bad"), 0644); err != nil {
			t.Fatal(err)
		}
		for range 2 {
			if err := w.ProcessRun(t.Context(), id, data, counts, &memoryStore{}); err != nil {
				t.Fatal(err)
			}
		}
		journal, err := os.ReadFile(filepath.Join(w.Output, name, "clean", "ingestion.jsonl"))
		if err != nil {
			t.Fatal(err)
		}
		lines := strings.Split(strings.TrimSpace(string(journal)), "\n")
		accepted := 0
		for _, line := range lines {
			var e mediation.Result
			if err := json.Unmarshal([]byte(line), &e); err != nil {
				t.Fatal(err)
			}
			accepted += e.Accepted
		}
		if int64(len(lines)) != counts.FilesCount || accepted != 10 {
			t.Fatalf("%s: %s", name, journal)
		}
	}
}

func TestPublishRejectsInvalidManifest(t *testing.T) {
	w := newImporter(t)
	name, data, counts := generate(t, w, 3)
	var m struct {
		Files []manifestFile `json:"files"`
	}
	if err := json.Unmarshal(data, &m); err != nil {
		t.Fatal(err)
	}
	last := &m.Files[len(m.Files)-1]
	original := *last
	for _, tc := range []struct{ name, hash, want string }{
		{original.Name, strings.Repeat("0", 64), "SHA-256"},
		{"../escape.csv", original.SHA256, "invalid"},
		{m.Files[0].Name, original.SHA256, "duplicate"},
		{"missing.csv", original.SHA256, "missing.csv"},
	} {
		last.Name, last.SHA256 = tc.name, tc.hash
		bad, err := json.Marshal(m)
		if err != nil {
			t.Fatal(err)
		}
		if err := w.ProcessRun(t.Context(), 3, bad, counts, &memoryStore{}); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Fatalf("want %s, got %v", tc.want, err)
		}
		if _, err := os.Stat(filepath.Join(w.Output, name)); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("partial output: %v", err)
		}
	}
}

func TestScanPostgres(t *testing.T) {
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
	name, data, counts := generate(t, w, id)
	check := func(status postgres.Status, attempt int) {
		t.Helper()
		if err := w.Scan(ctx, url); err != nil {
			t.Fatal(err)
		}
		stages, err := db.GetStages(ctx, id)
		if err != nil {
			t.Fatal(err)
		}
		m := stages[1]
		if m.Status != status || m.Attempt != attempt || (status == postgres.Succeeded && m.StageResult != counts) {
			t.Fatalf("unexpected stage %+v", m)
		}
	}
	n, err := db.StartStage(ctx, id, postgres.Generation)
	if err != nil {
		t.Fatal(err)
	}
	check(postgres.Pending, 0)
	path := filepath.Join(w.Input, name, "manifest.json")
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if err := db.FinishStage(ctx, id, postgres.Generation, n, counts); err != nil {
		t.Fatal(err)
	}
	check(postgres.Pending, 0)
	if err := os.WriteFile(path, data, 0644); err != nil {
		t.Fatal(err)
	}
	// A second worker cannot take a live attempt. Closing its session
	// simulates a crash before the first worker can finish the stage.
	other, err := postgres.Open(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close(context.Background())
	if attempt, _, err := other.ClaimMediation(ctx, id); err != nil || attempt != 1 {
		t.Fatalf("claim: attempt=%d err=%v", attempt, err)
	}
	check(postgres.Running, 1)
	if err := other.Close(ctx); err != nil {
		t.Fatal(err)
	}
	check(postgres.Succeeded, 2)
	check(postgres.Succeeded, 2)
}
