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
	"github.com/hennessy-cdr-pipeline/backend/internal/generator/postgres"
	"github.com/hennessy-cdr-pipeline/backend/internal/generator/service"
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
	backend.mu.Lock()
	defer backend.mu.Unlock()
	if backend.executions != 1 {
		t.Fatalf("got %d executions, want 1", backend.executions)
	}
}

type recordingServiceBackend struct {
	mu         sync.Mutex
	config     *generator.Config
	state      postgres.Status
	executions int
	entered    chan generator.Config
	canceled   chan struct{}
}

func (b *recordingServiceBackend) Start(_ context.Context, _ string, cfg generator.Config) (int64, bool, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.config == nil {
		b.config = &cfg
		b.state = postgres.Running
		return 1, true, nil
	}
	if !reflect.DeepEqual(*b.config, cfg) {
		return 0, false, postgres.ErrRequestConflict
	}
	return 1, b.state == postgres.Running, nil
}

func (b *recordingServiceBackend) Execute(ctx context.Context, _ int64, cfg generator.Config) error {
	b.mu.Lock()
	b.executions++
	b.mu.Unlock()
	b.entered <- cfg
	<-ctx.Done()
	b.mu.Lock()
	b.state = postgres.Canceled
	b.mu.Unlock()
	close(b.canceled)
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
	runID, created, err := backend.Start(ctx, requestID, cfg)
	if err != nil || !created {
		t.Fatalf("create service run: id=%d, created=%t, err=%v", runID, created, err)
	}
	defer func() {
		if _, err := conn.Exec(ctx, "DELETE FROM cdr_generation_runs WHERE id = $1", runID); err != nil {
			t.Error(err)
		}
	}()
	if repeated, shouldExecute, err := backend.Start(ctx, requestID, cfg); repeated != runID || !shouldExecute || err != nil {
		t.Fatalf("retry active service run: id=%d, shouldExecute=%t, err=%v", repeated, shouldExecute, err)
	}
	different := cfg
	different.Seed++
	if _, _, err := backend.Start(ctx, requestID, different); !errors.Is(err, postgres.ErrRequestConflict) {
		t.Fatalf("expected conflicting request error, got %v", err)
	}
	if err := backend.Execute(ctx, runID, cfg); err != nil {
		t.Fatal(err)
	}
	if state, err := backend.Status(ctx, runID); state != postgres.Succeeded || err != nil {
		t.Fatalf("generation status=%s, err=%v", state, err)
	}
	if repeated, shouldExecute, err := backend.Start(ctx, requestID, cfg); repeated != runID || shouldExecute || err != nil {
		t.Fatalf("retry completed service run: id=%d, shouldExecute=%t, err=%v", repeated, shouldExecute, err)
	}
	manifest, _ := readManifest(t, cfg.OutputDir)
	var count int
	if err := conn.QueryRow(ctx, "SELECT count(*) FROM cdr_generated_records WHERE run_id=$1", runID).Scan(&count); err != nil || count != 30 || len(manifest.Files) == 0 {
		t.Fatalf("expected CDR files and 30 rows, got rows=%d, files=%d, err=%v", count, len(manifest.Files), err)
	}

	cfg.OutputDir = t.TempDir()
	canceledID, shouldExecute, err := backend.Start(ctx, requestID+"-canceled", cfg)
	if err != nil || !shouldExecute {
		t.Fatalf("create run to cancel: id=%d, shouldExecute=%t, err=%v", canceledID, shouldExecute, err)
	}
	defer func() {
		if _, err := conn.Exec(ctx, "DELETE FROM cdr_generation_runs WHERE id = $1", canceledID); err != nil {
			t.Error(err)
		}
	}()
	workerCtx, stop := context.WithCancel(ctx)
	stop()
	if err := backend.Execute(workerCtx, canceledID, cfg); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected canceled generation, got %v", err)
	}
	if state, err := backend.Status(ctx, canceledID); state != postgres.Canceled || err != nil {
		t.Fatalf("canceled run status=%s, err=%v", state, err)
	}
}
