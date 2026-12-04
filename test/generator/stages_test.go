package generator_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/hennessy-cdr-pipeline/backend/internal/generator"
	"github.com/hennessy-cdr-pipeline/backend/internal/generator/postgres"
	"github.com/jackc/pgx/v5"
)

func TestGeneratorRunStagesInPostgres(t *testing.T) {
	databaseURL := os.Getenv("CDR_TEST_DATABASE_URL")
	if databaseURL == "" {
		t.Skip("CDR_TEST_DATABASE_URL is unset")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	store, err := postgres.Open(ctx, databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close(context.Background())
	conn, err := pgx.Connect(ctx, databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(context.Background())

	dir := t.TempDir()
	runID, err := postgres.GenerateRun(ctx, databaseURL, generator.Config{
		OutputDir:       dir,
		SubscribersPath: filepath.Join(dir, "missing.csv"),
		VoiceCount:      10,
	})
	if runID != 0 {
		defer func() {
			cleanupCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if _, err := conn.Exec(cleanupCtx, "DELETE FROM cdr_generation_runs WHERE id = $1", runID); err != nil {
				t.Error(err)
			}
		}()
	}
	if runID == 0 || !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected a tracked run with a missing input error, got runID=%d, err=%v", runID, err)
	}
	stages, err := store.GetStages(ctx, runID)
	if err != nil || len(stages) != 2 {
		t.Fatalf("expected two stages, got %+v, err=%v", stages, err)
	}
	initial := stages[0]
	if initial.Stage != postgres.Generation || initial.Status != postgres.Failed || initial.Attempt != 1 || initial.LastError == "" || initial.UpdatedAt.IsZero() {
		t.Fatalf("expected a failed generation stage with error details, got %+v", initial)
	}
	if stages[1].Stage != postgres.Mediation || stages[1].Status != postgres.Pending || stages[1].Attempt != 0 {
		t.Fatalf("expected mediation to remain pending, got %+v", stages[1])
	}

	first, err := store.StartStage(ctx, runID, postgres.Mediation)
	if err != nil || first != 1 {
		t.Fatalf("start mediation: attempt=%d, err=%v", first, err)
	}
	if _, err := store.StartStage(ctx, runID, postgres.Mediation); !errors.Is(err, postgres.ErrStageTransition) {
		t.Fatalf("starting a running stage should fail, got %v", err)
	}
	if err := store.FinishStage(ctx, runID, postgres.Mediation, first, postgres.StageResult{Status: postgres.Failed, LastError: "import failed"}); err != nil {
		t.Fatal(err)
	}
	second, err := store.StartStage(ctx, runID, postgres.Mediation)
	if err != nil || second != 2 {
		t.Fatalf("retry mediation: attempt=%d, err=%v", second, err)
	}
	result := postgres.StageResult{Status: postgres.Succeeded, RecordsCount: 19, FilesCount: 3}
	if err := store.FinishStage(ctx, runID, postgres.Mediation, first, result); !errors.Is(err, postgres.ErrStageTransition) {
		t.Fatalf("a stale attempt should be rejected, got %v", err)
	}
	if err := store.FinishStage(ctx, runID, postgres.Mediation, second, result); err != nil {
		t.Fatal(err)
	}
	stages, err = store.GetStages(ctx, runID)
	if err != nil || len(stages) != 2 || stages[0] != initial || stages[1].StageResult != result || stages[1].Attempt != second {
		t.Fatalf("mediation retry changed another stage or lost its counters: %+v, err=%v", stages, err)
	}
}
