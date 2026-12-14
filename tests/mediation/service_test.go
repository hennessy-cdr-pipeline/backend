package mediation_test

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/hennessy-cdr-pipeline/backend/internal/mediation/service"
	"github.com/hennessy-cdr-pipeline/backend/internal/postgres"
	pb "github.com/hennessy-cdr-pipeline/backend/proto/mediation/v1"
	"github.com/jackc/pgx/v5"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

func mediationClient(t *testing.T, backend service.Backend) pb.MediationServiceClient {
	t.Helper()
	listener := bufconn.Listen(1 << 20)
	server := grpc.NewServer()
	pb.RegisterMediationServiceServer(server, service.New(backend))
	go server.Serve(listener)
	t.Cleanup(server.Stop)
	conn, err := grpc.NewClient("passthrough:///mediation", grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	return pb.NewMediationServiceClient(conn)
}

type testControl struct{}

func (testControl) Stop(_ context.Context, id int64) error {
	switch id {
	case 1:
		return nil
	case 2:
		return postgres.ErrRunNotFound
	case 3:
		return postgres.ErrStageTransition
	default:
		return errors.New("private database error")
	}
}
func (testControl) Retry(_ context.Context, id int64) error {
	if id == 2 {
		return nil
	}
	return postgres.ErrStageTransition
}

func TestMediationGRPC(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	client := mediationClient(t, testControl{})
	for _, tc := range []struct {
		id          int64
		stop, retry codes.Code
	}{
		{-1, codes.InvalidArgument, codes.InvalidArgument},
		{0, codes.InvalidArgument, codes.InvalidArgument},
		{1, codes.OK, codes.FailedPrecondition},
		{2, codes.NotFound, codes.OK},
		{3, codes.FailedPrecondition, codes.FailedPrecondition},
		{4, codes.Internal, codes.FailedPrecondition},
	} {
		_, err := client.StopRun(ctx, &pb.StopRunRequest{RunId: tc.id})
		if status.Code(err) != tc.stop || strings.Contains(fmt.Sprint(err), "private") {
			t.Fatalf("StopRun(%d): %v", tc.id, err)
		}
		_, err = client.RetryRun(ctx, &pb.RetryRunRequest{RunId: tc.id})
		if status.Code(err) != tc.retry {
			t.Fatalf("RetryRun(%d): %v", tc.id, err)
		}
	}
}

func TestMediationControlPostgres(t *testing.T) {
	url := os.Getenv("CDR_TEST_DATABASE_URL")
	if url == "" {
		t.Skip("CDR_TEST_DATABASE_URL is unset")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	client := mediationClient(t, postgres.MediationControl{DatabaseURL: url})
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
	w := newImporter(t)
	_, counts := writeRun(t, w, id, voice)
	stop := func() error { _, err := client.StopRun(ctx, &pb.StopRunRequest{RunId: id}); return err }
	retry := func() error { _, err := client.RetryRun(ctx, &pb.RetryRunRequest{RunId: id}); return err }
	check := func(want postgres.Status, attempt int) {
		t.Helper()
		stages, err := db.GetStages(ctx, id)
		if err != nil || len(stages) != 2 || stages[1].Status != want || stages[1].Attempt != attempt || stages[0].Status != postgres.Succeeded {
			t.Fatalf("want mediation %s/%d, got %+v: %v", want, attempt, stages, err)
		}
	}
	// The two requests use independent gRPC streams and database sessions.
	race := func(action func() error) {
		t.Helper()
		results := make(chan error, 2)
		for range 2 {
			go func() { results <- action() }()
		}
		a, b := <-results, <-results
		if a == nil {
			a, b = b, a
		}
		if status.Code(a) != codes.FailedPrecondition || b != nil {
			t.Fatalf("expected one winner: %v, %v", a, b)
		}
	}
	if status.Code(stop()) != codes.FailedPrecondition || status.Code(retry()) != codes.FailedPrecondition {
		t.Fatal("pending stage accepted a command")
	}
	n, err := db.StartStage(ctx, id, postgres.Generation)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.FinishStage(ctx, id, postgres.Generation, n, counts); err != nil {
		t.Fatal(err)
	}
	owner, err := postgres.Open(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	defer owner.Close(context.Background())
	attempt, _, err := owner.ClaimMediation(ctx, id)
	if err != nil || attempt != 1 {
		t.Fatalf("claim: %d %v", attempt, err)
	}
	active := postgres.MediationAttempt{Store: owner, RunID: id, Attempt: attempt}
	race(stop)
	check(postgres.Canceled, 1)
	stale := &postgres.IngestedFile{Name: "stale.csv", SHA256: strings.Repeat("a", 64), ReceivedAt: time.Now()}
	if err := active.SaveFile(ctx, id, stale); !errors.Is(err, postgres.ErrStageTransition) {
		t.Fatalf("stale write: %v", err)
	}
	if receipts, err := db.Receipts(ctx, id); err != nil || len(receipts) != 0 {
		t.Fatalf("stale transaction committed: %+v %v", receipts, err)
	}
	published := false
	if err := active.Complete(ctx, counts, func() error { published = true; return nil }); !errors.Is(err, postgres.ErrStageTransition) || published {
		t.Fatalf("canceled attempt published: %v", err)
	}
	if err := owner.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if err := w.Scan(ctx, url); err != nil {
		t.Fatal(err)
	}
	check(postgres.Canceled, 1)
	race(retry)
	check(postgres.Pending, 1)
	// Fail after committing a.csv, then retry with only b.csv available.
	dir := filepath.Join(w.Input, fmt.Sprintf("run-%d", id))
	b := filepath.Join(dir, "b.csv")
	if err := os.Remove(b); err != nil {
		t.Fatal(err)
	}
	if err := w.Scan(ctx, url); err == nil {
		t.Fatal("missing b.csv should fail")
	}
	check(postgres.Failed, 2)
	if err := os.Remove(filepath.Join(dir, "a.csv")); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(b, []byte(header+voice), 0644); err != nil {
		t.Fatal(err)
	}
	if err := retry(); err != nil {
		t.Fatal(err)
	}
	if err := w.Scan(ctx, url); err != nil {
		t.Fatal(err)
	}
	check(postgres.Succeeded, 3)
	if receipts, err := db.Receipts(ctx, id); err != nil || len(receipts) != 2 || receipts[0].Accepted != 1 || receipts[1].Duplicates != 1 {
		t.Fatalf("retry changed results: %+v %v", receipts, err)
	}
	if status.Code(stop()) != codes.FailedPrecondition || status.Code(retry()) != codes.FailedPrecondition {
		t.Fatal("completed run accepted a command")
	}
	if _, err := conn.Exec(ctx, "DELETE FROM cdr_generation_runs WHERE id=$1", id); err != nil {
		t.Fatal(err)
	}
	if status.Code(stop()) != codes.NotFound || status.Code(retry()) != codes.NotFound {
		t.Fatal("missing run must return NotFound")
	}
}
