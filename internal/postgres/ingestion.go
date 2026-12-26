package postgres

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
)

// A duplicate points to the first clean record in the same run.
type IngestedRow struct {
	Raw               []byte
	DuplicateRecordID string
	Clean             map[string]string
	Rejection         string
}

type IngestedFile struct {
	Name, SHA256 string
	Header       []string
	ReceivedAt   time.Time
	Rows         []IngestedRow
}

// SaveFile commits one file and restores its original receipt time on recovery.
func (s *Store) SaveFile(ctx context.Context, runID int64, file *IngestedFile) error {
	return s.saveFile(ctx, runID, file, 0)
}

func (s *Store) saveFile(ctx context.Context, runID int64, file *IngestedFile, attempt int) error {
	var accepted, rejected, duplicates int
	for _, row := range file.Rows {
		switch {
		case row.Clean != nil:
			accepted++
		case row.Rejection != "":
			rejected++
		case row.DuplicateRecordID != "":
			duplicates++
		default:
			return errors.New("missing ingestion row outcome")
		}
	}

	return pgx.BeginFunc(ctx, s.conn, func(tx pgx.Tx) error {
		var id int64
		err := tx.QueryRow(ctx, `INSERT INTO cdr_ingestion
        (run_id,file_name,sha256,received_at,accepted,rejected,duplicates,csv_header)
        VALUES ($1,$2,$3,$4,$5,$6,$7,$8)
        ON CONFLICT (run_id,file_name) DO NOTHING RETURNING id`,
			runID, file.Name, file.SHA256, file.ReceivedAt, accepted, rejected, duplicates, file.Header).Scan(&id)
		if errors.Is(err, pgx.ErrNoRows) {
			// Recovery can revisit files committed before an interrupted run.
			var matches bool
			err = tx.QueryRow(ctx, `SELECT received_at, sha256=$3 AND accepted=$4 AND rejected=$5 AND duplicates=$6
           FROM cdr_ingestion WHERE run_id=$1 AND file_name=$2`,
				runID, file.Name, file.SHA256, accepted, rejected, duplicates).Scan(&file.ReceivedAt, &matches)
			if err != nil {
				return err
			}
			file.ReceivedAt = file.ReceivedAt.UTC()
			if !matches {
				return errors.New("file differs from committed ingestion")
			}
			return nil
		}
		if err != nil {
			return err
		}

		if err := copyIngestedRows(ctx, tx, runID, id, 2, file.Rows); err != nil {
			return err
		}
		// Check after COPY so a cancellation during a large file can roll back
		// that file without blocking the RPC for the duration of the write.
		if attempt > 0 {
			return lockMediation(ctx, tx, runID, attempt)
		}
		return nil
	})
}

func copyIngestedRows(ctx context.Context, tx pgx.Tx, runID, id, first int64, batch []IngestedRow) error {
	raw := pgx.CopyFromSlice(len(batch), func(i int) ([]any, error) {
		row := batch[i]
		var duplicateID any
		if row.DuplicateRecordID != "" {
			duplicateID = row.DuplicateRecordID
		}
		return []any{id, first + int64(i), row.Raw, duplicateID != nil, duplicateID}, nil
	})
	if _, err := tx.CopyFrom(ctx, pgx.Identifier{"cdr_raw"}, []string{"file_id", "row_number", "raw_record", "is_duplicate", "duplicate_record_id"}, raw); err != nil {
		return fmt.Errorf("copy raw: %w", err)
	}

	clean := make([][]any, 0, len(batch))
	var rejects [][]any
	for i, row := range batch {
		number := first + int64(i)
		if row.Clean != nil {
			values, err := cleanValues(runID, id, number, row.Clean)
			if err != nil {
				return fmt.Errorf("row %d: %w", number, err)
			}
			clean = append(clean, values)
		} else if row.Rejection != "" {
			rejects = append(rejects, []any{id, number, row.Rejection})
		}
	}
	if len(clean) > 0 {
		if _, err := tx.CopyFrom(ctx, pgx.Identifier{"cdr_clean"}, []string{
			"run_id", "file_id", "row_number", "record_id", "record_type", "served_imsi", "served_msisdn",
			"calling_number", "called_number", "start_time", "duration_sec", "cause_for_term",
			"mcc", "mnc", "lac", "cell_id", "recording_entity", "charging_id", "sequence_number",
			"partial_type", "ingest_time", "source_file", "roaming_flag", "partner_plmn",
		}, pgx.CopyFromRows(clean)); err != nil {
			return fmt.Errorf("copy clean: %w", err)
		}
	}
	if len(rejects) > 0 {
		if _, err := tx.CopyFrom(ctx, pgx.Identifier{"cdr_rejected"}, []string{"file_id", "row_number", "rejection_reason"}, pgx.CopyFromRows(rejects)); err != nil {
			return fmt.Errorf("copy rejected: %w", err)
		}
	}
	return nil
}

func cleanValues(runID, id, number int64, r map[string]string) ([]any, error) {
	start, err := time.Parse(time.RFC3339, r["start_time"])
	if err != nil {
		return nil, err
	}
	ingest, err := time.Parse(time.RFC3339, r["ingest_time"])
	if err != nil {
		return nil, err
	}
	duration, err := strconv.ParseInt(r["duration_sec"], 10, 64)
	if err != nil {
		return nil, err
	}
	sequence, err := strconv.ParseInt(r["sequence_number"], 10, 64)
	if err != nil {
		return nil, err
	}
	roaming, err := strconv.ParseBool(r["roaming_flag"])
	if err != nil {
		return nil, err
	}
	return []any{runID, id, number, r["record_id"], r["record_type"], r["served_imsi"], r["served_msisdn"],
		r["calling_number"], r["called_number"], start, duration, r["cause_for_term"],
		r["mcc"], r["mnc"], r["lac"], r["cell_id"], r["recording_entity"], r["charging_id"], sequence,
		r["partial_type"], ingest, r["source_file"], roaming, r["partner_plmn"]}, nil
}
