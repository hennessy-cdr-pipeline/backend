package postgres

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
)

// FileBatches is valid only during the callback passed to SaveFileBatches.
type FileBatches struct {
	tx                             pgx.Tx
	ctx                            context.Context
	runID, fileID, nextRow         int64
	accepted, rejected, duplicates int64
}

// Lookup streams canonical rows for this batch's IDs, including earlier
// batches of the same file that are visible inside the transaction.
func (b *FileBatches) Lookup(ids []string, visit func([]string) error) error {
	if len(ids) == 0 {
		return nil
	}
	rows, err := b.tx.Query(b.ctx, cleanOutputSQL+` WHERE run_id=$1 AND record_id=ANY($2::text[])`, b.runID, ids)
	if err != nil {
		return err
	}
	return visitRows(rows, pgx.RowTo[[]string], visit)
}

func (b *FileBatches) Append(rows []IngestedRow) error {
	if len(rows) == 0 {
		return nil
	}
	for _, row := range rows {
		switch {
		case row.Clean != nil:
			b.accepted++
		case row.Rejection != "":
			b.rejected++
		case row.DuplicateRecordID != "":
			b.duplicates++
		default:
			return fmt.Errorf("missing ingestion row outcome")
		}
	}
	if err := copyIngestedRows(b.ctx, b.tx, b.runID, b.fileID, b.nextRow, rows); err != nil {
		return err
	}
	b.nextRow += int64(len(rows))
	return nil
}

func (s *Store) SaveFileBatches(ctx context.Context, runID int64, file *IngestedFile, process func(*FileBatches) error) error {
	return s.saveFileBatches(ctx, runID, 0, file, process)
}

func (s *Store) saveFileBatches(ctx context.Context, runID int64, attempt int, file *IngestedFile, process func(*FileBatches) error) error {
	return pgx.BeginFunc(ctx, s.conn, func(tx pgx.Tx) error {
		batches := FileBatches{ctx: ctx, tx: tx, runID: runID, nextRow: 2}
		err := tx.QueryRow(ctx, `INSERT INTO cdr_ingestion
			(run_id,file_name,sha256,received_at,accepted,rejected,duplicates,csv_header)
			VALUES ($1,$2,$3,$4,0,0,0,$5) RETURNING id`,
			runID, file.Name, file.SHA256, file.ReceivedAt, file.Header).Scan(&batches.fileID)
		if err != nil {
			return err
		}
		if err := process(&batches); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `UPDATE cdr_ingestion SET accepted=$2,rejected=$3,duplicates=$4 WHERE id=$1`,
			batches.fileID, batches.accepted, batches.rejected, batches.duplicates); err != nil {
			return err
		}
		if attempt > 0 {
			return lockMediation(ctx, tx, runID, attempt)
		}
		return nil
	})
}

func (a MediationAttempt) SaveFileBatches(ctx context.Context, runID int64, file *IngestedFile, process func(*FileBatches) error) error {
	if runID != a.RunID {
		return ErrStageTransition
	}
	return a.saveFileBatches(ctx, runID, a.Attempt, file, process)
}
