package postgres

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"time"

	"github.com/hennessy-cdr-pipeline/backend/internal/generator"
	"github.com/jackc/pgx/v5"
)

// GenerateRun tracks a CLI generation run and saves its CSV records in PostgreSQL.
func GenerateRun(ctx context.Context, databaseURL string, cfg generator.Config) (int64, error) {
	s, err := Open(ctx, databaseURL)
	if err != nil {
		return 0, err
	}
	defer s.Close(context.Background())

	runID, err := s.CreateRun(ctx, cfg.Seed)
	if err != nil {
		return 0, err
	}
	attempt, err := s.StartStage(ctx, runID, Generation)
	if err != nil {
		return runID, fmt.Errorf("запустить прогон %d: %w", runID, err)
	}
	return runID, executeGeneration(ctx, databaseURL, runID, attempt, cfg)
}

func executeGeneration(ctx context.Context, databaseURL string, runID int64, attempt int, cfg generator.Config) error {
	persisted := false
	cfg.Persist = func(records iter.Seq[generator.CDRRecord]) error {
		s, err := Open(ctx, databaseURL)
		if err != nil {
			return err
		}
		defer s.Close(context.Background())
		err = s.saveRecords(ctx, runID, attempt, records)
		persisted = err == nil
		return err
	}
	if err := generator.GenerateCSVContext(ctx, cfg); err != nil {
		if !persisted {
			result := StageResult{Status: Failed, LastError: err.Error()}
			if errors.Is(err, context.Canceled) || errors.Is(ctx.Err(), context.Canceled) {
				result.Status = Canceled
			}
			err = errors.Join(err, saveFailedGeneration(databaseURL, runID, attempt, result))
		}
		return fmt.Errorf("прогон %d: %w", runID, err)
	}
	return nil
}

func saveFailedGeneration(databaseURL string, runID int64, attempt int, result StageResult) error {
	// Cancellation can interrupt the original connection during COPY.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	s, err := Open(ctx, databaseURL)
	if err == nil {
		defer s.Close(ctx)
		err = s.FinishStage(ctx, runID, Generation, attempt, result)
	}
	if err != nil {
		return fmt.Errorf("сохранить статус прогона: %w", err)
	}
	return nil
}

func (s *Store) saveRecords(ctx context.Context, runID int64, attempt int, records iter.Seq[generator.CDRRecord]) error {
	err := pgx.BeginFunc(ctx, s.conn, func(tx pgx.Tx) error {
		next, stop := iter.Pull(records)
		defer stop()
		var rowNumber, filesCount int64
		var previousFile string
		count, err := tx.CopyFrom(ctx, pgx.Identifier{"cdr_generated_records"}, []string{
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
			if r.SourceFile != previousFile {
				filesCount++
				previousFile = r.SourceFile
			}
			return []any{
				runID, rowNumber, r.RecordID, r.RecordType, r.ServedIMSI, r.ServedMSISDN,
				r.CallingNumber, r.CalledNumber, r.StartTime, r.DurationSec, r.CauseForTerm,
				r.MCC, r.MNC, r.LAC, r.CellID, r.RecordingEntity, r.ChargingID, r.SequenceNumber,
				r.PartialType, r.IngestTime, r.SourceFile, r.RoamingFlag, r.PartnerPLMN,
			}, nil
		}))
		if err != nil {
			return err
		}
		return finishStage(ctx, tx, runID, Generation, attempt, StageResult{
			Status: Succeeded, RecordsCount: count, FilesCount: filesCount,
		})
	})
	if err != nil {
		return fmt.Errorf("сохранить прогон в PostgreSQL: %w", err)
	}
	return nil
}
