package postgres

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"
)

type Receipt struct {
	ID                             int64
	Name, SHA256                   string
	ReceivedAt                     time.Time
	Accepted, Rejected, Duplicates int
	Header                         []string
}

type RejectedRow struct {
	Raw    []byte
	Reason string
}

type FileOutput struct {
	Clean    [][]string
	Rejected []RejectedRow
}

func (s *Store) Receipts(ctx context.Context, runID int64) ([]Receipt, error) {
	rows, err := s.conn.Query(ctx, `SELECT id,file_name,sha256,received_at,accepted,rejected,duplicates,csv_header
        FROM cdr_ingestion WHERE run_id=$1 ORDER BY id`, runID)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[Receipt])
}

const cleanOutputSQL = `SELECT ARRAY[
        record_id,record_type,served_imsi,served_msisdn,calling_number,called_number,
        rtrim(rtrim(to_char(start_time AT TIME ZONE 'UTC','YYYY-MM-DD"T"HH24:MI:SS.US'),'0'),'.') || 'Z',
        duration_sec::text,cause_for_term,mcc,mnc,lac,cell_id,recording_entity,charging_id,
        sequence_number::text,partial_type,
        rtrim(rtrim(to_char(ingest_time AT TIME ZONE 'UTC','YYYY-MM-DD"T"HH24:MI:SS.US'),'0'),'.') || 'Z',
        source_file,roaming_flag::text,partner_plmn] FROM cdr_clean`

// FileOutput collects the streamed result for callers that need it in memory.
func (s *Store) FileOutput(ctx context.Context, fileID int64) (FileOutput, error) {
	var out FileOutput
	err := s.StreamFileOutput(ctx, fileID, func(row []string) error {
		out.Clean = append(out.Clean, row)
		return nil
	}, func(row RejectedRow) error {
		out.Rejected = append(out.Rejected, row)
		return nil
	})
	return out, err
}

// StreamFileOutput returns canonical rows in their original file order.
func (s *Store) StreamFileOutput(ctx context.Context, fileID int64, clean func([]string) error, rejected func(RejectedRow) error) error {
	rows, err := s.conn.Query(ctx, cleanOutputSQL+` WHERE file_id=$1 ORDER BY row_number`, fileID)
	if err != nil {
		return err
	}
	if err := visitRows(rows, pgx.RowTo[[]string], clean); err != nil {
		return err
	}
	rows, err = s.conn.Query(ctx, `SELECT raw_record,rejection_reason
		FROM cdr_rejected JOIN cdr_raw USING (file_id,row_number)
		WHERE file_id=$1 ORDER BY row_number`, fileID)
	if err != nil {
		return err
	}
	return visitRows(rows, pgx.RowToStructByPos[RejectedRow], rejected)
}

func visitRows[T any](rows pgx.Rows, scan pgx.RowToFunc[T], visit func(T) error) error {
	defer rows.Close()
	for rows.Next() {
		row, err := scan(rows)
		if err != nil {
			return err
		}
		if err := visit(row); err != nil {
			return err
		}
	}
	return rows.Err()
}
