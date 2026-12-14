package postgres

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
)

func (s *Store) ReadyRuns(ctx context.Context) ([]int64, error) {
	rows, err := s.conn.Query(ctx, `SELECT g.run_id FROM cdr_run_stages g
        JOIN cdr_run_stages m USING (run_id)
        WHERE g.stage='generation' AND g.status='succeeded'
        AND m.stage='mediation' AND m.status IN ('pending','running','canceled')
        ORDER BY g.run_id`)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[int64])
}

// ClaimMediation holds a session lock until the scan closes its dedicated
// connection. A new worker can recover running stages after a crash.
func (s *Store) ClaimMediation(ctx context.Context, id int64) (attempt int, generation StageResult, err error) {
	var locked bool
	err = s.conn.QueryRow(ctx, "SELECT pg_try_advisory_lock($1::bigint)", -id).Scan(&locked)
	if err != nil || !locked {
		return
	}
	err = s.conn.QueryRow(ctx, `UPDATE cdr_run_stages m SET status='running', attempt=m.attempt+1,
        records_count=0,files_count=0,last_error='',updated_at=now()
        FROM cdr_run_stages g WHERE m.run_id=$1 AND m.stage='mediation'
        AND m.status IN ('pending','running','canceled')
        AND g.run_id=m.run_id AND g.stage='generation' AND g.status='succeeded'
        RETURNING m.attempt,g.records_count,g.files_count`, id).Scan(&attempt, &generation.RecordsCount, &generation.FilesCount)
	if errors.Is(err, pgx.ErrNoRows) {
		err = nil
	}
	return
}
