package service

import (
	"context"
	"errors"
	"fmt"
	"log"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/hennessy-cdr-pipeline/backend/internal/generator"
	"github.com/hennessy-cdr-pipeline/backend/internal/generator/postgres"
	generatorv1 "github.com/hennessy-cdr-pipeline/backend/proto/generator/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type Backend interface {
	Start(context.Context, string, generator.Config) (runID int64, shouldExecute bool, err error)
	Execute(context.Context, int64, generator.Config) error
	Status(context.Context, int64) (postgres.Status, error)
}

type Service struct {
	generatorv1.UnimplementedGeneratorServiceServer
	ctx             context.Context
	backend         Backend
	outputDir       string
	subscribersPath string
	mutex           sync.Mutex
	active          map[int64]context.CancelFunc
	workers         sync.WaitGroup
}

func New(ctx context.Context, backend Backend, outputDir, subscribersPath string) *Service {
	return &Service{
		ctx: ctx, backend: backend, outputDir: outputDir, subscribersPath: subscribersPath,
		active: make(map[int64]context.CancelFunc),
	}
}

func (s *Service) StartRun(ctx context.Context, req *generatorv1.StartRunRequest) (*generatorv1.StartRunResponse, error) {
	requestID := req.GetRequestId()
	if strings.TrimSpace(requestID) == "" || len(requestID) > 128 || strings.ContainsRune(requestID, 0) {
		return nil, status.Error(codes.InvalidArgument, "request_id должен содержать от 1 до 128 байт")
	}
	cfg, err := s.generationConfig(req.GetConfig())
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}

	s.mutex.Lock()
	defer s.mutex.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, status.FromContextError(err).Err()
	}
	if s.ctx.Err() != nil {
		return nil, status.Error(codes.Unavailable, "генератор останавливается")
	}
	// Register the worker before another RPC can observe the accepted run.
	startCtx, cancel := context.WithTimeout(s.ctx, 5*time.Second)
	defer cancel()
	runID, shouldExecute, err := s.backend.Start(startCtx, requestID, cfg)
	if errors.Is(err, postgres.ErrRequestConflict) {
		return nil, status.Error(codes.AlreadyExists, err.Error())
	}
	if err != nil {
		log.Printf("start generation: %v", err)
		return nil, status.Error(codes.Unavailable, "не удалось зарегистрировать прогон")
	}
	if shouldExecute && s.active[runID] == nil {
		workerCtx, stop := context.WithCancel(s.ctx)
		s.active[runID] = stop
		cfg.OutputDir = filepath.Join(s.outputDir, fmt.Sprintf("run-%d", runID))
		s.workers.Go(func() {
			defer stop()
			defer func() {
				s.mutex.Lock()
				delete(s.active, runID)
				s.mutex.Unlock()
			}()
			if err := s.backend.Execute(workerCtx, runID, cfg); err != nil {
				log.Printf("generate run %d: %v", runID, err)
			}
		})
	}
	return &generatorv1.StartRunResponse{RunId: runID}, nil
}

func (s *Service) StopRun(ctx context.Context, req *generatorv1.StopRunRequest) (*generatorv1.StopRunResponse, error) {
	runID := req.GetRunId()
	if runID <= 0 {
		return nil, status.Error(codes.InvalidArgument, "run_id должен быть положительным")
	}
	s.mutex.Lock()
	stop := s.active[runID]
	s.mutex.Unlock()
	if stop != nil {
		stop()
		return &generatorv1.StopRunResponse{}, nil
	}
	lookupCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	state, err := s.backend.Status(lookupCtx, runID)
	switch {
	case errors.Is(err, postgres.ErrRunNotFound):
		return nil, status.Error(codes.NotFound, err.Error())
	case err != nil:
		log.Printf("read generation run %d: %v", runID, err)
		return nil, status.Error(codes.Unavailable, "не удалось прочитать статус прогона")
	case state == postgres.Canceled:
		return &generatorv1.StopRunResponse{}, nil
	default:
		return nil, status.Errorf(codes.FailedPrecondition, "прогон %d нельзя отменить (статус %s)", runID, state)
	}
}

// Wait waits for the remaining runs after the gRPC server has stopped accepting calls.
func (s *Service) Wait() {
	s.workers.Wait()
}

func (s *Service) generationConfig(req *generatorv1.RunConfig) (generator.Config, error) {
	if req == nil {
		return generator.Config{}, errors.New("укажите настройки прогона")
	}
	if req.GetVoiceCount() < 0 || req.GetSmsCount() < 0 {
		return generator.Config{}, errors.New("количество звонков и SMS не может быть отрицательным")
	}
	period := generator.Period{StartDate: generator.DefaultStartDate, Days: generator.DefaultDays}
	if req.GetStartDate() != "" {
		period.StartDate = req.GetStartDate()
	}
	if req.Days != nil {
		period.Days = int(req.GetDays())
	}
	if err := generator.ValidatePeriod(period); err != nil {
		return generator.Config{}, err
	}
	seed := int64(42)
	if req.Seed != nil {
		seed = req.GetSeed()
	}
	return generator.Config{
		SubscribersPath: s.subscribersPath, Seed: seed, Period: &period, Clean: req.GetClean(),
		VoiceCount: int(req.GetVoiceCount()), SMSCount: int(req.GetSmsCount()),
	}, nil
}
