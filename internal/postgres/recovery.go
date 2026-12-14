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

// FileOutput restores the committed result without running validation again.
// Match the column order and canonical UTC format of the clean CSV writer.
func (s *Store) FileOutput(ctx context.Context, fileID int64) (FileOutput, error) {
	var out FileOutput
	rows, err := s.conn.Query(ctx, `SELECT ARRAY[
        record_id,record_type,served_imsi,served_msisdn,calling_number,called_number,
        rtrim(rtrim(to_char(start_time AT TIME ZONE 'UTC','YYYY-MM-DD"T"HH24:MI:SS.US'),'0'),'.') || 'Z',
        duration_sec::text,cause_for_term,mcc,mnc,lac,cell_id,recording_entity,charging_id,
        sequence_number::text,partial_type,
        rtrim(rtrim(to_char(ingest_time AT TIME ZONE 'UTC','YYYY-MM-DD"T"HH24:MI:SS.US'),'0'),'.') || 'Z',
        source_file,roaming_flag::text,partner_plmn]
        FROM cdr_clean WHERE file_id=$1 ORDER BY row_number`, fileID)
	if err != nil {
		return out, err
	}
	out.Clean, err = pgx.CollectRows(rows, pgx.RowTo[[]string])
	if err != nil {
		return out, err
	}
	rows, err = s.conn.Query(ctx, `SELECT raw_record,rejection_reason
        FROM cdr_rejected JOIN cdr_raw USING (file_id,row_number)
        WHERE file_id=$1 ORDER BY row_number`, fileID)
	if err != nil {
		return out, err
	}
	out.Rejected, err = pgx.CollectRows(rows, pgx.RowToStructByPos[RejectedRow])
	return out, err
}
