package postgres

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/hennessy-cdr-pipeline/backend/internal/generator"
	"github.com/jackc/pgx/v5"
)

var (
	ErrRequestConflict = errors.New("request_id уже связан с другими настройками")
	ErrRunNotFound     = errors.New("прогон сервиса не найден")
)

type ServiceRuns struct {
	DatabaseURL string
}

// LockGeneratorService reserves the worker role until this Store is closed.
func (s *Store) LockGeneratorService(ctx context.Context) error {
	var locked bool
	if err := s.conn.QueryRow(ctx, "SELECT pg_try_advisory_lock(802202603)").Scan(&locked); err != nil {
		return err
	}
	if !locked {
		return errors.New("Generator Service уже запущен для этой базы")
	}
	_, err := s.conn.Exec(ctx, `UPDATE cdr_run_stages s
        SET status = 'failed', last_error = 'Generator Service stopped before completion', updated_at = now()
        FROM cdr_generation_runs r
        WHERE r.id = s.run_id AND r.request_id IS NOT NULL AND s.stage = 'generation' AND s.status = 'running'`)
	return err
}

func (b ServiceRuns) Start(ctx context.Context, requestID string, cfg generator.Config) (int64, bool, error) {
	s, err := Open(ctx, b.DatabaseURL)
	if err != nil {
		return 0, false, err
	}
	defer s.Close(context.Background())
	settings, err := json.Marshal(struct {
		Seed       int64
		VoiceCount int
		SMSCount   int
		Period     *generator.Period
		Clean      bool
	}{cfg.Seed, cfg.VoiceCount, cfg.SMSCount, cfg.Period, cfg.Clean})
	if err != nil {
		return 0, false, err
	}
	var runID int64
	shouldExecute := false
	err = pgx.BeginFunc(ctx, s.conn, func(tx pgx.Tx) error {
		err := tx.QueryRow(ctx, `INSERT INTO cdr_generation_runs (seed, request_id, request_config)
            VALUES ($1, $2, $3::jsonb) ON CONFLICT (request_id) DO NOTHING RETURNING id`,
			cfg.Seed, requestID, settings).Scan(&runID)
		if err == nil {
			shouldExecute = true
			return insertRunStages(ctx, tx, runID, Running, 1)
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		var sameSettings bool
		if err := tx.QueryRow(ctx, `SELECT r.id, r.request_config = $2::jsonb, s.status = 'running'
            FROM cdr_generation_runs r JOIN cdr_run_stages s ON s.run_id = r.id AND s.stage = 'generation'
            WHERE r.request_id = $1`, requestID, settings).Scan(&runID, &sameSettings, &shouldExecute); err != nil {
			return err
		}
		if !sameSettings {
			return ErrRequestConflict
		}
		return nil
	})
	if err != nil {
		return 0, false, err
	}
	return runID, shouldExecute, nil
}

func (b ServiceRuns) Execute(ctx context.Context, runID int64, cfg generator.Config) error {
	return executeGeneration(ctx, b.DatabaseURL, runID, 1, cfg)
}

func (b ServiceRuns) Status(ctx context.Context, runID int64) (Status, error) {
	s, err := Open(ctx, b.DatabaseURL)
	if err != nil {
		return "", err
	}
	defer s.Close(context.Background())
	var state Status
	err = s.conn.QueryRow(ctx, `SELECT s.status FROM cdr_run_stages s JOIN cdr_generation_runs r ON r.id = s.run_id
        WHERE s.run_id = $1 AND s.stage = 'generation' AND r.request_id IS NOT NULL`, runID).Scan(&state)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", ErrRunNotFound
	}
	return state, err
}
