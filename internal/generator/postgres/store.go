package postgres

import (
	"context"
	"fmt"
	"iter"

	"github.com/hennessy-cdr-pipeline/backend/internal/generator"
	"github.com/jackc/pgx/v5"
)

// SaveRun stores a generation run and its physical CDR rows in one transaction.
func SaveRun(ctx context.Context, databaseURL string, seed int64, records iter.Seq[generator.CDRRecord]) (int64, error) {
	conn, err := pgx.Connect(ctx, databaseURL)
	if err != nil {
		return 0, fmt.Errorf("подключиться к PostgreSQL: %w", err)
	}
	defer conn.Close(context.Background())

	var runID int64
	err = pgx.BeginFunc(ctx, conn, func(tx pgx.Tx) error {
		if err := tx.QueryRow(ctx, "INSERT INTO cdr_generation_runs (seed) VALUES ($1) RETURNING id", seed).Scan(&runID); err != nil {
			return fmt.Errorf("создать прогон CDR: %w", err)
		}
		next, stop := iter.Pull(records)
		defer stop()
		var rowNumber int64
		_, err := tx.CopyFrom(ctx, pgx.Identifier{"cdr_generated_records"}, []string{
			"run_id", "row_number", "record_id", "record_type", "served_imsi", "served_msisdn",
			"calling_number", "called_number", "start_time", "duration_sec", "cause_for_term",
			"mcc", "mnc", "lac", "cell_id", "recording_entity", "charging_id", "sequence_number",
			"partial_type", "ingest_time", "source_file", "roaming_flag", "partner_plmn",
		}, pgx.CopyFromFunc(func() ([]any, error) {
			r, ok := next()
			if !ok {
				return nil, nil
			}
			rowNumber++
			return []any{
				runID, rowNumber, r.RecordID, r.RecordType, r.ServedIMSI, r.ServedMSISDN,
				r.CallingNumber, r.CalledNumber, r.StartTime, r.DurationSec, r.CauseForTerm,
				r.MCC, r.MNC, r.LAC, r.CellID, r.RecordingEntity, r.ChargingID, r.SequenceNumber,
				r.PartialType, r.IngestTime, r.SourceFile, r.RoamingFlag, r.PartnerPLMN,
			}, nil
		}))
		return err
	})
	if err != nil {
		return 0, fmt.Errorf("сохранить прогон в PostgreSQL: %w", err)
	}
	return runID, nil
}
