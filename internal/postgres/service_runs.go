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

// Keep the JSON field names compatible with existing request_config rows.
type serviceSettings struct {
	Seed        int64
	VoiceCount  int
	SMSCount    int
	Period      *generator.Period
	Clean       bool
	UseCatalog  bool                    `json:",omitempty"`
	LoadProfile *generator.LoadProfile  `json:",omitempty"`
	Defects     *generator.DefectConfig `json:",omitempty"`
}

// Start returns the running attempt, or zero for a completed request.
func (b ServiceRuns) Start(ctx context.Context, requestID string, cfg generator.Config) (int64, int, error) {
	s, err := Open(ctx, b.DatabaseURL)
	if err != nil {
		return 0, 0, err
	}
	defer s.Close(context.Background())
	settings, err := json.Marshal(serviceSettings{
		Seed: cfg.Seed, VoiceCount: cfg.VoiceCount, SMSCount: cfg.SMSCount, Period: cfg.Period, Clean: cfg.Clean,
		UseCatalog: cfg.UseCatalog, LoadProfile: cfg.LoadProfile, Defects: cfg.Defects,
	})
	if err != nil {
		return 0, 0, err
	}
	var runID int64
	var attempt int
	err = pgx.BeginFunc(ctx, s.conn, func(tx pgx.Tx) error {
		err := tx.QueryRow(ctx, `INSERT INTO cdr_generation_runs (seed, request_id, request_config)
            VALUES ($1, $2, $3::jsonb) ON CONFLICT (request_id) DO NOTHING RETURNING id`,
			cfg.Seed, requestID, settings).Scan(&runID)
		if err == nil {
			if cfg.UseCatalog {
				if err := pinCatalog(ctx, tx, runID); err != nil {
					return err
				}
			}
			attempt = 1
			return insertRunStages(ctx, tx, runID, Running, 1)
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		var sameSettings bool
		if err := tx.QueryRow(ctx, `SELECT r.id, r.request_config = $2::jsonb, CASE WHEN s.status = 'running' THEN s.attempt ELSE 0 END
            FROM cdr_generation_runs r JOIN cdr_run_stages s ON s.run_id = r.id AND s.stage = 'generation'
            WHERE r.request_id = $1`, requestID, settings).Scan(&runID, &sameSettings, &attempt); err != nil {
			return err
		}
		if !sameSettings {
			return ErrRequestConflict
		}
		return nil
	})
	if err != nil {
		return 0, 0, err
	}
	return runID, attempt, nil
}

// Retry claims the stage and restores the original request in one transaction.
// PostgreSQL rechecks the status after concurrent updates to the same stage.
func (b ServiceRuns) Retry(ctx context.Context, runID int64) (generator.Config, int, error) {
	s, err := Open(ctx, b.DatabaseURL)
	if err != nil {
		return generator.Config{}, 0, err
	}
	defer s.Close(context.Background())
	var cfg generator.Config
	var attempt int
	err = pgx.BeginFunc(ctx, s.conn, func(tx pgx.Tx) error {
		var settings serviceSettings
		err := tx.QueryRow(ctx, `UPDATE cdr_run_stages g
            SET status = 'running', attempt = g.attempt + 1, records_count = 0,
                files_count = 0, last_error = '', updated_at = now()
            FROM cdr_generation_runs r
            WHERE g.run_id = $1 AND g.stage = 'generation' AND g.status IN ('failed', 'canceled')
              AND r.id = g.run_id AND r.request_id IS NOT NULL AND r.request_config IS NOT NULL
            RETURNING g.attempt, r.request_config`, runID).Scan(&attempt, &settings)
		if errors.Is(err, pgx.ErrNoRows) {
			var exists bool
			if err := tx.QueryRow(ctx, "SELECT EXISTS (SELECT FROM cdr_generation_runs WHERE id=$1)", runID).Scan(&exists); err != nil {
				return err
			}
			if !exists {
				return ErrRunNotFound
			}
			return ErrStageTransition
		}
		if err != nil {
			return err
		}
		if settings.Period == nil || generator.ValidatePeriod(*settings.Period) != nil || settings.VoiceCount < 0 || settings.SMSCount < 0 {
			return ErrStageTransition
		}
		cfg = generator.Config{
			Seed: settings.Seed, VoiceCount: settings.VoiceCount, SMSCount: settings.SMSCount,
			Period: settings.Period, Clean: settings.Clean,
			UseCatalog: settings.UseCatalog, LoadProfile: settings.LoadProfile, Defects: settings.Defects,
		}
		return nil
	})
	if err != nil {
		return generator.Config{}, 0, err
	}
	return cfg, attempt, nil
}

func (b ServiceRuns) Execute(ctx context.Context, runID int64, attempt int, cfg generator.Config) error {
	if cfg.UseCatalog {
		data, err := b.snapshot(ctx, runID)
		if err != nil {
			state := Failed
			if ctx.Err() != nil {
				state = Canceled
			}
			return errors.Join(err, saveFailedGeneration(b.DatabaseURL, runID, attempt, StageResult{Status: state, LastError: err.Error()}))
		}
		cfg.SubscribersCSV = data
	}
	if attempt > 1 {
		if err := generator.ArchiveInterruptedExport(cfg.OutputDir); err != nil {
			result := StageResult{Status: Failed, LastError: err.Error()}
			return errors.Join(err, saveFailedGeneration(b.DatabaseURL, runID, attempt, result))
		}
	}
	return executeGeneration(ctx, b.DatabaseURL, runID, attempt, cfg)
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
