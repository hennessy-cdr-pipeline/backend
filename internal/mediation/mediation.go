// Package mediation reads CDR CSV files, validates and normalizes their rows,
// and writes accepted and rejected rows to separate CSV files.
package mediation

import (
	"bytes"
	"crypto/sha256"
	"encoding/csv"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/hennessy-cdr-pipeline/backend/internal/postgres"
)

var columns = []string{"record_id", "record_type", "served_imsi", "served_msisdn", "calling_number", "called_number", "start_time", "duration_sec", "cause_for_term", "mcc", "mnc", "lac", "cell_id", "recording_entity", "charging_id", "sequence_number", "partial_type", "ingest_time", "source_file", "roaming_flag", "partner_plmn"}

// Options configures one-file mediation run.
type Options struct {
	SubscribersPath string
	AcceptedDir     string
	RejectedDir     string
}

// Result describes the processing outcome for a single source file.
type Result struct {
	File             string `json:"file"`
	Checksum         string `json:"checksum"`
	Accepted         int    `json:"accepted"`
	Rejected         int    `json:"rejected"`
	Duplicates       int    `json:"duplicates"`
	SkippedDuplicate bool   `json:"skipped_duplicate_file"`
}

type ingestionEntry struct {
	File       string    `json:"file"`
	Checksum   string    `json:"checksum"`
	Time       time.Time `json:"time"`
	Accepted   int       `json:"accepted"`
	Rejected   int       `json:"rejected"`
	Duplicates int       `json:"duplicates"`
}

// ProcessFile parses a CDR CSV file. Invalid rows are written to a sibling
// rejected CSV with a reason; valid rows are normalized and written separately.
// Subscriber directory columns are msisdn and imsi.
func ProcessFile(path string, opts Options) (Result, error) {
	var result Result
	result.File = filepath.Base(path)
	data, err := os.ReadFile(path)
	if err != nil {
		return result, fmt.Errorf("read source file: %w", err)
	}
	if opts.AcceptedDir == "" {
		opts.AcceptedDir = "clean"
	}
	if opts.RejectedDir == "" {
		opts.RejectedDir = "rejected"
	}
	// Keep manual imports of generator directories isolated even when they
	// share the same output roots. Arbitrary input directories keep CLI defaults.
	dir, err := filepath.Abs(filepath.Dir(path))
	if err != nil {
		return result, err
	}
	run := filepath.Base(dir)
	if value, ok := strings.CutPrefix(run, "run-"); ok {
		if id, err := strconv.ParseUint(value, 10, 63); err == nil && id > 0 {
			opts.AcceptedDir = filepath.Join(opts.AcceptedDir, run)
			opts.RejectedDir = filepath.Join(opts.RejectedDir, run)
		}
	}
	subs, err := loadSubscribers(opts.SubscribersPath)
	if err != nil {
		return result, err
	}
	return processCSV(result.File, data, opts, subs, nil, nil)
}

// Automatic imports share the record index only within one run.
func processCSV(name string, data []byte, opts Options, subs map[string]postgres.Subscriber, knownRecords map[string]recordFingerprint, file *postgres.IngestedFile) (Result, error) {
	result := Result{File: name}
	sum := sha256.Sum256(data)
	result.Checksum = hex.EncodeToString(sum[:])
	if file != nil {
		if !strings.EqualFold(file.SHA256, result.Checksum) {
			return result, errors.New("SHA-256 mismatch")
		}
		file.SHA256 = result.Checksum
	}
	if err := os.MkdirAll(opts.AcceptedDir, 0o755); err != nil {
		return result, err
	}
	if err := os.MkdirAll(opts.RejectedDir, 0o755); err != nil {
		return result, err
	}
	acceptedPath, rejectedPath := outputPaths(opts, result)
	if old, err := os.ReadFile(acceptedPath + ".sha256"); err == nil && strings.TrimSpace(string(old)) == result.Checksum {
		result.SkippedDuplicate = true
		return result, nil
	}
	if knownRecords == nil {
		var err error
		knownRecords, err = loadAcceptedRecords(opts.AcceptedDir)
		if err != nil {
			return result, err
		}
	}
	reader := newCDRReader(bytes.TrimPrefix(data, []byte("\ufeff")))
	header, indices, err := reader.readHeader()
	if err != nil {
		return result, err
	}
	if file != nil {
		file.Header = header
	}
	cleanF, err := os.Create(acceptedPath)
	if err != nil {
		return result, err
	}
	defer cleanF.Close()
	rejectF, err := os.Create(rejectedPath)
	if err != nil {
		return result, err
	}
	defer rejectF.Close()
	cleanW, rejectW := csv.NewWriter(cleanF), csv.NewWriter(rejectF)
	if err := cleanW.Write(columns); err != nil {
		return result, err
	}
	rejectHeader := append(append([]string{}, header...), "rejection_reason")
	if err := rejectW.Write(rejectHeader); err != nil {
		return result, err
	}
	for line := 2; ; line++ {
		row, raw, readErr := reader.read()
		if errors.Is(readErr, io.EOF) {
			break
		}
		stored := postgres.IngestedRow{Raw: raw}
		reject := func(reason string) error {
			stored.Rejection = fmt.Sprintf("line %d: %s", line, reason)
			result.Rejected++
			if file != nil {
				file.Rows = append(file.Rows, stored)
			}
			return rejectW.Write(rejectedRecord(raw, len(header), stored.Rejection))
		}
		if reason := rowError(raw, readErr, len(row), len(header)); reason != "" {
			if err := reject(reason); err != nil {
				return result, err
			}
			continue
		}
		record, reason := normalizeRow(row, indices, subs)
		if reason != "" {
			if err := reject(reason); err != nil {
				return result, err
			}
			continue
		}
		out := orderedRow(record)
		content := rowFingerprint(out)
		if previous, exists := knownRecords[record["record_id"]]; exists {
			if previous == content {
				if file != nil {
					stored.DuplicateRecordID = record["record_id"]
					file.Rows = append(file.Rows, stored)
				}
				result.Duplicates++
				continue
			}
			if err := reject("conflicting record_id; first occurrence kept"); err != nil {
				return result, err
			}
			continue
		}
		knownRecords[record["record_id"]] = content
		if err := cleanW.Write(out); err != nil {
			return result, err
		}
		if file != nil {
			stored.Clean = record
			file.Rows = append(file.Rows, stored)
		}
		result.Accepted++
	}
	cleanW.Flush()
	rejectW.Flush()
	if err := errors.Join(cleanW.Error(), rejectW.Error()); err != nil {
		return result, err
	}
	if err := errors.Join(cleanF.Sync(), rejectF.Sync()); err != nil {
		return result, err
	}
	if err := os.WriteFile(acceptedPath+".sha256", []byte(result.Checksum+"\n"), 0o644); err != nil {
		return result, err
	}
	if file == nil {
		return result, appendJournal(opts.AcceptedDir, result, time.Now().UTC())
	}
	return result, nil
}

func normalizeRow(row []string, indices map[string]int, subs map[string]postgres.Subscriber) (map[string]string, string) {
	record := make(map[string]string, len(columns))
	for _, key := range columns {
		record[key] = strings.TrimSpace(row[indices[key]])
	}
	if reason := normalizeValidate(record, subs); reason != "" {
		return nil, reason
	}
	return record, ""
}

func orderedRow(record map[string]string) []string {
	out := make([]string, len(columns))
	for i, key := range columns {
		out[i] = record[key]
	}
	return out
}

func outputPaths(opts Options, r Result) (string, string) {
	base := strings.TrimSuffix(r.File, filepath.Ext(r.File)) + "_" + r.Checksum[:12]
	return filepath.Join(opts.AcceptedDir, base+".csv"), filepath.Join(opts.RejectedDir, base+"_rejected.csv")
}

type recordFingerprint [sha256.Size]byte

func rowFingerprint(row []string) recordFingerprint {
	// The transport filename can change when an event is delivered again.
	if len(row) == len(columns) {
		row = append([]string(nil), row...)
		for i, name := range columns {
			if name == "source_file" {
				row[i] = ""
			}
		}
	}
	b, _ := json.Marshal(row)
	return sha256.Sum256(b)
}

func loadAcceptedRecords(dir string) (map[string]recordFingerprint, error) {
	known := make(map[string]recordFingerprint)
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	for _, entry := range entries {
		if entry.IsDir() || !strings.EqualFold(filepath.Ext(entry.Name()), ".csv") {
			continue
		}
		f, err := os.Open(filepath.Join(dir, entry.Name()))
		if err != nil {
			return nil, err
		}
		r := csv.NewReader(f)
		r.FieldsPerRecord = -1
		header, err := r.Read()
		if err != nil {
			f.Close()
			return nil, err
		}
		idx := map[string]int{}
		for i, key := range header {
			idx[key] = i
		}
		idIndex, idOK := idx["record_id"]
		if !idOK {
			f.Close()
			continue
		}
		for {
			row, err := r.Read()
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				f.Close()
				return nil, fmt.Errorf("read accepted records %s: %w", entry.Name(), err)
			}
			if idIndex >= len(row) {
				continue
			}
			known[row[idIndex]] = rowFingerprint(row)
		}
		if err := f.Close(); err != nil {
			return nil, err
		}
	}
	return known, nil
}

func appendJournal(dir string, result Result, receivedAt time.Time) error {
	path := filepath.Join(dir, "ingestion.jsonl")
	f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	entry := ingestionEntry{result.File, result.Checksum, receivedAt, result.Accepted, result.Rejected, result.Duplicates}
	err = json.NewEncoder(f).Encode(entry)
	return errors.Join(err, f.Close())
}
