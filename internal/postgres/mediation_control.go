package postgres

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
)

// MediationControl uses a separate connection for each RPC. The importer may
// already be using its session for COPY or holding a run advisory lock.
type MediationControl struct {
	DatabaseURL string
}

func (c MediationControl) Stop(ctx context.Context, id int64) error {
	return c.transition(ctx, id, Canceled)
}

func (c MediationControl) Retry(ctx context.Context, id int64) error {
	return c.transition(ctx, id, Pending)
}

func (c MediationControl) transition(ctx context.Context, id int64, target Status) error {
	db, err := Open(ctx, c.DatabaseURL)
	if err != nil {
		return err
	}
	defer db.Close(context.Background())
	// A concurrent finalization or command wins the row lock first. PostgreSQL
	// rechecks the source status before updating, so only one command succeeds.
	var exists, changed bool
	err = db.conn.QueryRow(ctx, `WITH changed AS (
        UPDATE cdr_run_stages m
        SET status=$2, last_error='', updated_at=now()
        WHERE m.run_id=$1 AND m.stage='mediation'
          AND (($2='canceled' AND m.status='running')
            OR ($2='pending' AND m.status IN ('failed','canceled')
                AND EXISTS (SELECT FROM cdr_run_stages g WHERE g.run_id=$1
                            AND g.stage='generation' AND g.status='succeeded')))
        RETURNING run_id
    )
    SELECT EXISTS (SELECT FROM cdr_generation_runs WHERE id=$1),
           EXISTS (SELECT FROM changed)`, id, target).Scan(&exists, &changed)
	if err != nil {
		return err
	}
	if !exists {
		return ErrRunNotFound
	}
	if !changed {
		return ErrStageTransition
	}
	return nil
}

// MediationAttempt fences writes by attempt number as well as running status.
// A stale worker must not publish after StopRun, even if a retry is queued.
type MediationAttempt struct {
	*Store
	RunID   int64
	Attempt int
}

func (a MediationAttempt) SaveFile(ctx context.Context, id int64, file *IngestedFile) error {
	if id != a.RunID {
		return ErrStageTransition
	}
	return a.saveFile(ctx, id, file, a.Attempt)
}

// During recovery there may be many files to restore before the first write.
func (a MediationAttempt) FileOutput(ctx context.Context, fileID int64) (FileOutput, error) {
	if err := a.checkRunning(ctx); err != nil {
		return FileOutput{}, err
	}
	return a.Store.FileOutput(ctx, fileID)
}

func (a MediationAttempt) StreamFileOutput(ctx context.Context, fileID int64, clean func([]string) error, rejected func(RejectedRow) error) error {
	if err := a.checkRunning(ctx); err != nil {
		return err
	}
	return a.Store.StreamFileOutput(ctx, fileID, clean, rejected)
}

func (a MediationAttempt) checkRunning(ctx context.Context) error {
	var running bool
	err := a.conn.QueryRow(ctx, `SELECT EXISTS (SELECT FROM cdr_run_stages
        WHERE run_id=$1 AND stage='mediation' AND status='running' AND attempt=$2)`, a.RunID, a.Attempt).Scan(&running)
	if err != nil {
		return err
	}
	if !running {
		return ErrStageTransition
	}
	return nil
}

func lockMediation(ctx context.Context, tx pgx.Tx, id int64, attempt int) error {
	var active bool
	err := tx.QueryRow(ctx, `SELECT true FROM cdr_run_stages
        WHERE run_id=$1 AND stage='mediation' AND status='running' AND attempt=$2
        FOR UPDATE`, id, attempt).Scan(&active)
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrStageTransition
	}
	return err
}

// Complete serializes publication with StopRun. A failed rename rolls back the
// status. A crash after rename is handled by the existing manifest recovery.
func (a MediationAttempt) Complete(ctx context.Context, counts StageResult, publish func() error) error {
	result := StageResult{Status: Succeeded, FilesCount: counts.FilesCount, RecordsCount: counts.RecordsCount}
	return pgx.BeginFunc(ctx, a.conn, func(tx pgx.Tx) error {
		if err := finishStage(ctx, tx, a.RunID, Mediation, a.Attempt, result); err != nil {
			return err
		}
		return publish()
	})
}
