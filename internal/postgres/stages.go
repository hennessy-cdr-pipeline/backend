package postgres

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

type Stage string

const (
	Generation Stage = "generation"
	Mediation  Stage = "mediation"
)

type Status string

const (
	Pending   Status = "pending"
	Running   Status = "running"
	Succeeded Status = "succeeded"
	Failed    Status = "failed"
	Canceled  Status = "canceled"
)

var ErrStageTransition = errors.New("недопустимый переход статуса этапа прогона")

type StageResult struct {
	Status       Status
	RecordsCount int64
	FilesCount   int64
	LastError    string
}

type StageState struct {
	Stage   Stage
	Attempt int
	StageResult
	UpdatedAt time.Time
}

type Store struct {
	conn *pgx.Conn
}

func Open(ctx context.Context, databaseURL string) (*Store, error) {
	conn, err := pgx.Connect(ctx, databaseURL)
	if err != nil {
		return nil, fmt.Errorf("подключиться к PostgreSQL: %w", err)
	}
	return &Store{conn: conn}, nil
}

func (s *Store) Close(ctx context.Context) error {
	return s.conn.Close(ctx)
}

func (s *Store) CreateRun(ctx context.Context, seed int64) (int64, error) {
	var runID int64
	err := pgx.BeginFunc(ctx, s.conn, func(tx pgx.Tx) error {
		if err := tx.QueryRow(ctx, "INSERT INTO cdr_generation_runs (seed) VALUES ($1) RETURNING id", seed).Scan(&runID); err != nil {
			return err
		}
		return insertRunStages(ctx, tx, runID, Pending, 0)
	})
	if err != nil {
		return 0, fmt.Errorf("создать прогон CDR: %w", err)
	}
	return runID, nil
}

func insertRunStages(ctx context.Context, tx pgx.Tx, runID int64, status Status, attempt int) error {
	_, err := tx.Exec(ctx, `INSERT INTO cdr_run_stages (run_id, stage, status, attempt)
        VALUES ($1, $2, $3, $4), ($1, $5, 'pending', 0)`, runID, Generation, status, attempt, Mediation)
	return err
}

func (s *Store) StartStage(ctx context.Context, runID int64, stage Stage) (int, error) {
	var attempt int
	err := s.conn.QueryRow(ctx, `UPDATE cdr_run_stages
        SET status = 'running', attempt = attempt + 1, records_count = 0, files_count = 0,
            last_error = '', updated_at = now()
        WHERE run_id = $1 AND stage = $2 AND status IN ('pending', 'failed', 'canceled')
        RETURNING attempt`, runID, stage).Scan(&attempt)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, fmt.Errorf("прогон %d, этап %s: %w", runID, stage, ErrStageTransition)
	}
	return attempt, err
}

func (s *Store) FinishStage(ctx context.Context, runID int64, stage Stage, attempt int, result StageResult) error {
	return finishStage(ctx, s.conn, runID, stage, attempt, result)
}

type stageExecutor interface {
	Exec(context.Context, string, ...any) (pgconn.CommandTag, error)
}

func finishStage(ctx context.Context, db stageExecutor, runID int64, stage Stage, attempt int, result StageResult) error {
	switch result.Status {
	case Succeeded, Failed, Canceled:
	default:
		return fmt.Errorf("статус %s: %w", result.Status, ErrStageTransition)
	}
	tag, err := db.Exec(ctx, `UPDATE cdr_run_stages
        SET status = $1, records_count = $2, files_count = $3, last_error = $4, updated_at = now()
        WHERE run_id = $5 AND stage = $6 AND attempt = $7 AND status = 'running'`,
		result.Status, result.RecordsCount, result.FilesCount, result.LastError, runID, stage, attempt)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return fmt.Errorf("прогон %d, этап %s, попытка %d: %w", runID, stage, attempt, ErrStageTransition)
	}
	return nil
}

func (s *Store) GetStages(ctx context.Context, runID int64) ([]StageState, error) {
	rows, err := s.conn.Query(ctx, `SELECT stage, status, attempt, records_count, files_count, last_error, updated_at
        FROM cdr_run_stages WHERE run_id = $1 ORDER BY stage`, runID)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (StageState, error) {
		var state StageState
		err := row.Scan(&state.Stage, &state.Status, &state.Attempt, &state.RecordsCount, &state.FilesCount, &state.LastError, &state.UpdatedAt)
		return state, err
	})
}
