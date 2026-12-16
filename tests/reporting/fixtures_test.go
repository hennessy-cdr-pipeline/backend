package reporting_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/hennessy-cdr-pipeline/backend/internal/mediation"
	"github.com/hennessy-cdr-pipeline/backend/internal/postgres"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type reportFixture struct {
	ctx      context.Context
	url      string
	seed     int64
	db       *postgres.Store
	pool     *pgxpool.Pool
	importer mediation.Importer
}

func setupReports(t *testing.T) *reportFixture {
	t.Helper()
	url := os.Getenv("CDR_TEST_DATABASE_URL")
	if url == "" {
		t.Skip("CDR_TEST_DATABASE_URL is unset")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	t.Cleanup(cancel)
	db, err := postgres.Open(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close(context.Background()) })

	// Parallel packages can finish runs in the same database. Only the HTTP
	// test's sessions should see this restricted set of candidate runs.
	seed := time.Now().UnixNano()
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		t.Fatal(err)
	}
	cfg.AfterConnect = func(ctx context.Context, conn *pgx.Conn) error {
		_, err := conn.Exec(ctx, fmt.Sprintf(
			"CREATE TEMP VIEW cdr_generation_runs AS SELECT * FROM cdr_generation_runs WHERE seed = %d", seed))
		return err
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	return &reportFixture{
		ctx: ctx, url: url, seed: seed, db: db, pool: pool,
		importer: mediation.Importer{
			Input: t.TempDir(), Output: t.TempDir(), Subscribers: filepath.Join("testdata", "subscribers.csv"),
		},
	}
}

// Publish the given CSVs as one generated run, leaving mediation pending.
func (f *reportFixture) createRun(t *testing.T, files ...string) int64 {
	t.Helper()
	id, err := f.db.CreateRun(f.ctx, f.seed)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, err := f.pool.Exec(ctx, "DELETE FROM cdr_generation_runs WHERE id=$1", id); err != nil {
			t.Error(err)
		}
	})
	dir := filepath.Join(f.importer.Input, fmt.Sprintf("run-%d", id))
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	counts := postgres.StageResult{Status: postgres.Succeeded, FilesCount: int64(len(files))}
	var entries []map[string]any
	for _, name := range files {
		data, err := os.ReadFile(filepath.Join("testdata", name))
		if err != nil {
			t.Fatal(err)
		}
		rows, err := csv.NewReader(bytes.NewReader(data)).ReadAll()
		if err != nil || len(rows) < 2 {
			t.Fatalf("invalid fixture %s: %v", name, err)
		}
		if err := os.WriteFile(filepath.Join(dir, name), data, 0600); err != nil {
			t.Fatal(err)
		}
		n := len(rows) - 1 // exclude header
		counts.RecordsCount += int64(n)
		entries = append(entries, map[string]any{"name": name, "records": n, "sha256": fmt.Sprintf("%x", sha256.Sum256(data))})
	}
	manifest, err := json.Marshal(map[string]any{"files": entries})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "manifest.json"), manifest, 0600); err != nil {
		t.Fatal(err)
	}
	attempt, err := f.db.StartStage(f.ctx, id, postgres.Generation)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.db.FinishStage(f.ctx, id, postgres.Generation, attempt, counts); err != nil {
		t.Fatal(err)
	}
	return id
}
