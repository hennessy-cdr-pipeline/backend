package service

import (
	"context"
	"errors"
	"log"
	"time"

	"github.com/hennessy-cdr-pipeline/backend/internal/postgres"
	mediationv1 "github.com/hennessy-cdr-pipeline/backend/proto/mediation/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type Backend interface {
	Stop(context.Context, int64) error
	Retry(context.Context, int64) error
}

type Service struct {
	mediationv1.UnimplementedMediationServiceServer
	backend Backend
}

func New(backend Backend) *Service { return &Service{backend: backend} }

func (s *Service) StopRun(ctx context.Context, req *mediationv1.StopRunRequest) (*mediationv1.StopRunResponse, error) {
	if err := command(ctx, req.GetRunId(), s.backend.Stop); err != nil {
		return nil, err
	}
	return &mediationv1.StopRunResponse{}, nil
}

func (s *Service) RetryRun(ctx context.Context, req *mediationv1.RetryRunRequest) (*mediationv1.RetryRunResponse, error) {
	if err := command(ctx, req.GetRunId(), s.backend.Retry); err != nil {
		return nil, err
	}
	return &mediationv1.RetryRunResponse{}, nil
}

func command(ctx context.Context, id int64, execute func(context.Context, int64) error) error {
	if id <= 0 {
		return status.Error(codes.InvalidArgument, "run_id must be positive")
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	err := execute(ctx, id)
	switch {
	case err == nil:
		return nil
	case errors.Is(err, postgres.ErrRunNotFound):
		return status.Error(codes.NotFound, "run not found")
	case errors.Is(err, postgres.ErrStageTransition):
		return status.Error(codes.FailedPrecondition, "invalid mediation stage transition")
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return status.FromContextError(err).Err()
	default:
		log.Printf("mediation command for run %d: %v", id, err)
		return status.Error(codes.Internal, "mediation command failed")
	}
}
