package generator_test

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/hennessy-cdr-pipeline/backend/internal/generator"
	"github.com/hennessy-cdr-pipeline/backend/internal/generator/service"
	"github.com/hennessy-cdr-pipeline/backend/internal/postgres"
	generatorv1 "github.com/hennessy-cdr-pipeline/backend/proto/generator/v1"
	"github.com/jackc/pgx/v5"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

func TestGeneratorServiceGRPC(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	root := t.TempDir()
	backend := &recordingServiceBackend{
		entered: make(chan generator.Config, 1), canceled: make(chan struct{}),
	}
	svc := service.New(ctx, backend, root, "data/subscribers.csv")
	server := grpc.NewServer()
	generatorv1.RegisterGeneratorServiceServer(server, svc)
	listener := bufconn.Listen(1024 * 1024)
	go server.Serve(listener)
	t.Cleanup(func() {
		cancel()
		server.Stop()
		svc.Wait()
	})
	conn, err := grpc.NewClient("passthrough:///generator", grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	client := generatorv1.NewGeneratorServiceClient(conn)

	_, err = client.StartRun(ctx, &generatorv1.StartRunRequest{RequestId: "invalid", Config: &generatorv1.RunConfig{VoiceCount: -1}})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("invalid count returned %v", err)
	}
	_, err = client.StartRun(ctx, &generatorv1.StartRunRequest{RequestId: "invalid", Config: &generatorv1.RunConfig{StartDate: "2026-02-29"}})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("invalid date returned %v", err)
	}
	request := &generatorv1.StartRunRequest{RequestId: "one", Config: &generatorv1.RunConfig{VoiceCount: 20}}
	rpcCtx, cancelRPC := context.WithCancel(ctx)
	start, err := client.StartRun(rpcCtx, request)
	cancelRPC()
	if err != nil || start.GetRunId() != 1 {
		t.Fatalf("StartRun returned %v, %v", start, err)
	}
	select {
	case cfg := <-backend.entered:
		if cfg.OutputDir != filepath.Join(root, "run-1") || cfg.Seed != 42 || cfg.Period.Days != generator.DefaultDays || cfg.VoiceCount != 20 {
			t.Fatalf("unexpected effective config: %+v", cfg)
		}
	case <-ctx.Done():
		t.Fatal("background generation did not start")
	}
	repeated, err := client.StartRun(ctx, request)
	if err != nil || repeated.GetRunId() != start.GetRunId() {
		t.Fatalf("repeated StartRun returned %v, %v", repeated, err)
	}
	_, err = client.StartRun(ctx, &generatorv1.StartRunRequest{RequestId: "one", Config: &generatorv1.RunConfig{VoiceCount: 21}})
	if status.Code(err) != codes.AlreadyExists {
		t.Fatalf("conflicting StartRun returned %v", err)
	}
	select {
	case <-backend.canceled:
		t.Fatal("worker ended with the StartRun RPC")
	default:
	}
	stop := &generatorv1.StopRunRequest{RunId: start.GetRunId()}
	if _, err := client.StopRun(ctx, stop); err != nil {
		t.Fatal(err)
	}
	select {
	case <-backend.canceled:
	case <-ctx.Done():
		t.Fatal("StopRun did not cancel the worker")
	}
	svc.Wait()
	if _, err := client.StopRun(ctx, stop); err != nil {
		t.Fatalf("repeated StopRun returned %v", err)
	}
	if _, err := client.StopRun(ctx, &generatorv1.StopRunRequest{RunId: 2}); status.Code(err) != codes.NotFound {
		t.Fatalf("unknown run returned %v", err)
	}
	for id, code := range map[int64]codes.Code{0: codes.InvalidArgument, -1: codes.InvalidArgument, 2: codes.NotFound} {
		if _, err := client.RetryRun(ctx, &generatorv1.RetryRunRequest{RunId: id}); status.Code(err) != code {
			t.Fatalf("RetryRun(%d): %v", id, err)
		}
	}
	retry := &generatorv1.RetryRunRequest{RunId: 1}
	results := make(chan error, 2)
	for range 2 {
		go func() { _, err := client.RetryRun(ctx, retry); results <- err }()
	}
	codesSeen := map[codes.Code]int{}
	for range 2 {
		codesSeen[status.Code(<-results)]++
	}
	if codesSeen[codes.OK] != 1 || codesSeen[codes.FailedPrecondition] != 1 {
		t.Fatalf("concurrent retries: %v", codesSeen)
	}
	select {
	case cfg := <-backend.entered:
		if cfg.OutputDir != filepath.Join(root, "run-1") || cfg.SubscribersPath != "data/subscribers.csv" || cfg.VoiceCount != 20 {
			t.Fatalf("retry config: %+v", cfg)
		}
	case <-ctx.Done():
		t.Fatal("retry did not start")
	}
	if got, err := client.StartRun(ctx, request); err != nil || got.GetRunId() != 1 {
		t.Fatalf("StartRun during retry: %v %v", got, err)
	}
	if _, err := client.StopRun(ctx, stop); err != nil {
		t.Fatal(err)
	}
	svc.Wait()
	backend.mu.Lock()
	defer backend.mu.Unlock()
	if !reflect.DeepEqual(backend.attempts, []int{1, 2}) || backend.state != postgres.Canceled {
		t.Fatalf("attempts=%v state=%v", backend.attempts, backend.state)
	}
}

type recordingServiceBackend struct {
	mu       sync.Mutex
	config   *generator.Config
	state    postgres.Status
	attempts []int
	entered  chan generator.Config
	canceled chan struct{}
}

func (b *recordingServiceBackend) Start(_ context.Context, _ string, cfg generator.Config) (int64, int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.config == nil {
		b.config = &cfg
		b.state = postgres.Running
		return 1, 1, nil
	}
	if !reflect.DeepEqual(*b.config, cfg) {
		return 0, 0, postgres.ErrRequestConflict
	}
	return 1, len(b.attempts), nil
}

func (b *recordingServiceBackend) Retry(_ context.Context, id int64) (generator.Config, int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if id != 1 {
		return generator.Config{}, 0, postgres.ErrRunNotFound
	}
	if b.state != postgres.Canceled {
		return generator.Config{}, 0, postgres.ErrStageTransition
	}
	b.state = postgres.Running
	cfg := *b.config
	cfg.SubscribersPath = ""
	return cfg, len(b.attempts) + 1, nil
}

func (b *recordingServiceBackend) Execute(ctx context.Context, _ int64, attempt int, cfg generator.Config) error {
	b.mu.Lock()
	b.attempts = append(b.attempts, attempt)
	b.mu.Unlock()
	b.entered <- cfg
	<-ctx.Done()
	b.mu.Lock()
	b.state = postgres.Canceled
	b.mu.Unlock()
	if attempt == 1 {
		close(b.canceled)
	}
	return ctx.Err()
}

func (b *recordingServiceBackend) Status(_ context.Context, runID int64) (postgres.Status, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if runID != 1 {
		return "", postgres.ErrRunNotFound
	}
	return b.state, nil
}

func TestGeneratorServiceInPostgres(t *testing.T) {
	databaseURL := os.Getenv("CDR_TEST_DATABASE_URL")
	if databaseURL == "" {
		t.Skip("CDR_TEST_DATABASE_URL is unset")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	backend := postgres.ServiceRuns{DatabaseURL: databaseURL}
	cfg := generator.Config{
		OutputDir: t.TempDir(), SubscribersPath: filepath.Join("..", "..", "data", "subscribers.csv"),
		Seed: 42, VoiceCount: 20, SMSCount: 10, Clean: true,
		Period: &generator.Period{StartDate: "2026-04-01", Days: 30},
	}
	conn, err := pgx.Connect(ctx, databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(context.Background())
	requestID := fmt.Sprintf("service-test-%d", time.Now().UnixNano())
	runID, attempt, err := backend.Start(ctx, requestID, cfg)
	if err != nil || attempt != 1 {
		t.Fatalf("create service run: id=%d, attempt=%d, err=%v", runID, attempt, err)
	}
	defer func() {
		if _, err := conn.Exec(ctx, "DELETE FROM cdr_generation_runs WHERE id = $1", runID); err != nil {
			t.Error(err)
		}
	}()
	if repeated, activeAttempt, err := backend.Start(ctx, requestID, cfg); repeated != runID || activeAttempt != 1 || err != nil {
		t.Fatalf("retry active service run: id=%d, activeAttempt=%d, err=%v", repeated, activeAttempt, err)
	}
	different := cfg
	different.Seed++
	if _, _, err := backend.Start(ctx, requestID, different); !errors.Is(err, postgres.ErrRequestConflict) {
		t.Fatalf("expected conflicting request error, got %v", err)
	}
	if err := backend.Execute(ctx, runID, attempt, cfg); err != nil {
		t.Fatal(err)
	}
	if state, err := backend.Status(ctx, runID); state != postgres.Succeeded || err != nil {
		t.Fatalf("generation status=%s, err=%v", state, err)
	}
	if repeated, activeAttempt, err := backend.Start(ctx, requestID, cfg); repeated != runID || activeAttempt != 0 || err != nil {
		t.Fatalf("retry completed service run: id=%d, activeAttempt=%d, err=%v", repeated, activeAttempt, err)
	}
	manifest, _ := readManifest(t, cfg.OutputDir)
	var count int
	if err := conn.QueryRow(ctx, "SELECT count(*) FROM cdr_generated_records WHERE run_id=$1", runID).Scan(&count); err != nil || count != 30 || len(manifest.Files) == 0 {
		t.Fatalf("expected CDR files and 30 rows, got rows=%d, files=%d, err=%v", count, len(manifest.Files), err)
	}

	cfg.OutputDir = t.TempDir()
	canceledID, activeAttempt, err := backend.Start(ctx, requestID+"-canceled", cfg)
	if err != nil || activeAttempt != 1 {
		t.Fatalf("create run to cancel: id=%d, activeAttempt=%d, err=%v", canceledID, activeAttempt, err)
	}
	defer func() {
		if _, err := conn.Exec(ctx, "DELETE FROM cdr_generation_runs WHERE id = $1", canceledID); err != nil {
			t.Error(err)
		}
	}()
	workerCtx, stop := context.WithCancel(ctx)
	stop()
	if err := backend.Execute(workerCtx, canceledID, activeAttempt, cfg); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected canceled generation, got %v", err)
	}
	if state, err := backend.Status(ctx, canceledID); state != postgres.Canceled || err != nil {
		t.Fatalf("canceled run status=%s, err=%v", state, err)
	}

	if _, _, err := backend.Retry(ctx, runID); !errors.Is(err, postgres.ErrStageTransition) {
		t.Fatalf("retry succeeded generation: %v", err)
	}
	if _, _, err := backend.Retry(ctx, -1); !errors.Is(err, postgres.ErrRunNotFound) {
		t.Fatalf("retry missing generation: %v", err)
	}

	// Separate connections must not both claim the canceled stage.
	type claim struct {
		cfg     generator.Config
		attempt int
		err     error
	}
	claims := make(chan claim, 2)
	for range 2 {
		go func() {
			cfg, n, err := backend.Retry(ctx, canceledID)
			claims <- claim{cfg, n, err}
		}()
	}
	winner, loser := <-claims, <-claims
	if winner.err != nil {
		winner, loser = loser, winner
	}
	if winner.err != nil || winner.attempt != 2 || !errors.Is(loser.err, postgres.ErrStageTransition) {
		t.Fatalf("claims: %+v %+v", winner, loser)
	}
	want := cfg
	want.OutputDir, want.SubscribersPath = "", ""
	if !reflect.DeepEqual(winner.cfg, want) {
		t.Fatalf("restored config %+v, want %+v", winner.cfg, want)
	}
	if id, n, err := backend.Start(ctx, requestID+"-canceled", cfg); err != nil || id != canceledID || n != 2 {
		t.Fatalf("repeated StartRun: %d %d %v", id, n, err)
	}

	// A real generation failure must finalize attempt 2, not attempt 1.
	root := t.TempDir()
	winner.cfg.OutputDir = filepath.Join(root, fmt.Sprintf("run-%d", canceledID))
	winner.cfg.SubscribersPath = filepath.Join(root, "missing.csv")
	if err := backend.Execute(ctx, canceledID, winner.attempt, winner.cfg); err == nil {
		t.Fatal("missing subscribers must fail generation")
	}
	if state, err := backend.Status(ctx, canceledID); err != nil || state != postgres.Failed {
		t.Fatalf("attempt 2: %s %v", state, err)
	}

	svc := service.New(ctx, backend, root, cfg.SubscribersPath)
	retry := &generatorv1.RetryRunRequest{RunId: canceledID}
	if _, err := svc.RetryRun(ctx, retry); err != nil {
		t.Fatal(err)
	}
	svc.Wait()
	var ok bool
	if err := conn.QueryRow(ctx, `SELECT g.status='succeeded' AND g.attempt=3 AND g.last_error=''
     AND g.records_count=30 AND g.files_count>0 AND m.status='pending' AND m.attempt=0
     AND (SELECT count(*) FROM cdr_generated_records WHERE run_id=g.run_id)=30
     FROM cdr_run_stages g JOIN cdr_run_stages m USING(run_id)
     WHERE g.run_id=$1 AND g.stage='generation' AND m.stage='mediation'`, canceledID).Scan(&ok); err != nil || !ok {
		t.Fatalf("invalid result of retry: %v, %v", ok, err)
	}
	retried, _ := readManifest(t, winner.cfg.OutputDir)
	if !reflect.DeepEqual(retried, manifest) {
		t.Fatal("retry changed the generated manifest")
	}
	if _, err := svc.RetryRun(ctx, retry); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("retry after success: %v", err)
	}
}

func TestArchiveInterruptedExport(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "run-7")
	if err := os.Mkdir(dir, 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "partial.csv"), []byte("original"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := generator.ArchiveInterruptedExport(dir); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, ".cdr-export.lock"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	if err := generator.ArchiveInterruptedExport(dir); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(dir); !os.IsNotExist(err) {
		t.Fatalf("old output still published: %v", err)
	}
	entries, err := os.ReadDir(root)
	if err != nil || len(entries) != 1 {
		t.Fatalf("archive: %v %v", entries, err)
	}
	data, err := os.ReadFile(filepath.Join(root, entries[0].Name(), "output", "partial.csv"))
	if err != nil || string(data) != "original" {
		t.Fatalf("archived data: %q, %v", data, err)
	}
}
