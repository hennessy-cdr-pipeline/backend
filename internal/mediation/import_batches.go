package mediation

import (
	"context"
	"crypto/sha256"
	"encoding/csv"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"github.com/hennessy-cdr-pipeline/backend/internal/postgres"
)

const importBatchSize = 10_000

type batchFileStore interface {
	SaveFileBatches(context.Context, int64, *postgres.IngestedFile, func(*postgres.FileBatches) error) error
	StreamFileOutput(context.Context, int64, func([]string) error, func(postgres.RejectedRow) error) error
}

func importBatches(ctx context.Context, store batchFileStore, runID int64, path string, spec manifestFile, opts Options, subs map[string]postgres.Subscriber) (Result, time.Time, error) {
	result := Result{File: spec.Name, Checksum: strings.ToLower(spec.SHA256)}
	var receivedAt time.Time
	digest, err := hex.DecodeString(result.Checksum)
	if err != nil || len(digest) != sha256.Size {
		return result, receivedAt, errors.New("SHA-256 mismatch")
	}
	info, err := os.Lstat(path)
	if err != nil {
		return result, receivedAt, err
	}
	if !info.Mode().IsRegular() {
		return result, receivedAt, fmt.Errorf("expected regular file %s", path)
	}
	f, err := os.Open(path)
	if err != nil {
		return result, receivedAt, err
	}
	defer f.Close()
	reader := newFileCDRReader(f, info.Size())
	header, indices, err := reader.header()
	if err != nil {
		return result, receivedAt, err
	}
	file := postgres.IngestedFile{
		Name: spec.Name, SHA256: result.Checksum, Header: header,
		ReceivedAt: time.Now().UTC().Truncate(time.Microsecond),
	}
	err = store.SaveFileBatches(ctx, runID, &file, func(db *postgres.FileBatches) error {
		return writeImportOutput(opts, result, header, func(clean, rejected *csv.Writer) error {
			batch := make([]postgres.IngestedRow, 0, importBatchSize)
			line := 2
			for {
				if err := ctx.Err(); err != nil {
					return err
				}
				row, raw, parseErr, sourceErr := reader.read()
				if sourceErr != nil {
					return sourceErr
				}
				if parseErr == io.EOF {
					break
				}
				entry := postgres.IngestedRow{Raw: raw}
				reason := rowError(raw, parseErr, len(row), len(header))
				if reason == "" {
					entry.Clean, reason = normalizeRow(row, indices, subs)
				}
				if reason != "" {
					entry.Rejection = fmt.Sprintf("line %d: %s", line, reason)
				}
				line++
				batch = append(batch, entry)
				if len(batch) == importBatchSize {
					if err := saveImportBatch(db, batch, line-len(batch), len(header), &result, clean, rejected); err != nil {
						return err
					}
					clear(batch)
					batch = batch[:0]
				}
			}
			if reader.checksum() != result.Checksum {
				return errors.New("SHA-256 mismatch")
			}
			if line-2 != spec.Records {
				return errors.New("record count mismatch")
			}
			return saveImportBatch(db, batch, line-len(batch), len(header), &result, clean, rejected)
		})
	})
	return result, file.ReceivedAt, err
}

// Resolve IDs once per batch. Within the batch, visit rows in CSV order so
// the first valid occurrence is visible to the following rows.
func saveImportBatch(db *postgres.FileBatches, batch []postgres.IngestedRow, first, width int, result *Result, clean, rejected *csv.Writer) error {
	ids := make([]string, 0, len(batch))
	for _, row := range batch {
		if row.Clean != nil {
			ids = append(ids, row.Clean["record_id"])
		}
	}
	known := make(map[string]recordFingerprint, len(ids))
	if err := db.Lookup(ids, func(row []string) error {
		known[row[0]] = rowFingerprint(row)
		return nil
	}); err != nil {
		return err
	}
	for i := range batch {
		row := &batch[i]
		if row.Clean != nil {
			id := row.Clean["record_id"]
			fields := orderedRow(row.Clean)
			fingerprint := rowFingerprint(fields)
			previous, found := known[id]
			switch {
			case !found:
				known[id] = fingerprint
				result.Accepted++
				if err := clean.Write(fields); err != nil {
					return err
				}
			case previous == fingerprint:
				row.Clean = nil
				row.DuplicateRecordID = id
				result.Duplicates++
			default:
				row.Clean = nil
				row.Rejection = fmt.Sprintf("line %d: conflicting record_id; first occurrence kept", first+i)
			}
		}
		if row.Rejection != "" {
			result.Rejected++
			if err := rejected.Write(rejectedRecord(row.Raw, width, row.Rejection)); err != nil {
				return err
			}
		}
	}
	return db.Append(batch)
}

func writeImportOutput(opts Options, result Result, header []string, write func(clean, rejected *csv.Writer) error) (err error) {
	cleanPath, rejectedPath := outputPaths(opts, result)
	clean, err := os.Create(cleanPath)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, clean.Close()) }()
	rejected, err := os.Create(rejectedPath)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, rejected.Close()) }()
	cleanWriter, rejectedWriter := csv.NewWriter(clean), csv.NewWriter(rejected)
	if err := cleanWriter.Write(columns); err != nil {
		return err
	}
	if err := rejectedWriter.Write(append(append([]string{}, header...), "rejection_reason")); err != nil {
		return err
	}
	if err := write(cleanWriter, rejectedWriter); err != nil {
		return err
	}
	cleanWriter.Flush()
	rejectedWriter.Flush()
	if err := errors.Join(cleanWriter.Error(), rejectedWriter.Error()); err != nil {
		return err
	}
	if err := errors.Join(clean.Sync(), rejected.Sync()); err != nil {
		return err
	}
	return os.WriteFile(cleanPath+".sha256", []byte(result.Checksum+"\n"), 0644)
}

func restoreBatchedFile(ctx context.Context, store batchFileStore, opts Options, receipt postgres.Receipt) error {
	header := receipt.Header
	if header == nil {
		header = columns
	}
	result := Result{File: receipt.Name, Checksum: receipt.SHA256}
	return writeImportOutput(opts, result, header, func(clean, rejected *csv.Writer) error {
		var acceptedCount, rejectedCount int
		err := store.StreamFileOutput(ctx, receipt.ID, func(row []string) error {
			if len(row) != len(columns) {
				return errors.New("invalid stored clean row")
			}
			acceptedCount++
			return clean.Write(row)
		}, func(row postgres.RejectedRow) error {
			rejectedCount++
			return rejected.Write(rejectedRecord(row.Raw, len(header), row.Reason))
		})
		if err != nil {
			return err
		}
		if acceptedCount != receipt.Accepted || rejectedCount != receipt.Rejected {
			return errors.New("committed rows differ from ingestion journal")
		}
		return nil
	})
}
