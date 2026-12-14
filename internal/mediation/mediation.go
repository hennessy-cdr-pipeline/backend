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

var validTypes = map[string]bool{"MOC": true, "MTC": true, "SMS_MO": true, "SMS_MT": true}
var validCauses = map[string]bool{"NORMAL_RELEASE": true, "UNSUCCESSFUL_ATTEMPT": true, "ABNORMAL_RELEASE": true, "PARTIAL_RECORD": true}
var validPartialTypes = map[string]bool{"NONE": true, "FIRST": true, "INTERMEDIATE": true, "LAST": true}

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
	return processCSV(result.File, data, opts, nil, nil)
}

// Automatic imports share the record index only within one run.
func processCSV(name string, data []byte, opts Options, knownRecords map[string]string, file *postgres.IngestedFile) (Result, error) {
	result := Result{File: name}
	sum := sha256.Sum256(data)
	result.Checksum = hex.EncodeToString(sum[:])
	if file != nil {
		if !strings.EqualFold(file.SHA256, result.Checksum) {
			return result, errors.New("SHA-256 mismatch")
		}
		file.SHA256 = result.Checksum
	}
	subs, err := loadSubscribers(opts.SubscribersPath)
	if err != nil {
		return result, err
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
		knownRecords, err = loadAcceptedRecords(opts.AcceptedDir)
		if err != nil {
			return result, err
		}
	}
	reader := csv.NewReader(bytes.NewReader(data))
	reader.FieldsPerRecord = -1
	header, err := reader.Read()
	if err != nil {
		return result, fmt.Errorf("read CSV header: %w", err)
	}
	if file != nil {
		file.Header = header
	}
	indices := make(map[string]int, len(header))
	for i, h := range header {
		key := strings.TrimSpace(strings.TrimPrefix(h, "\ufeff"))
		if _, exists := indices[key]; exists {
			return result, fmt.Errorf("duplicate CSV column %q", key)
		}
		indices[key] = i
	}
	for _, key := range columns {
		if _, ok := indices[key]; !ok {
			return result, fmt.Errorf("missing required CSV column %q", key)
		}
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
	line := 1
	for {
		start := reader.InputOffset()
		row, readErr := reader.Read()
		if errors.Is(readErr, io.EOF) {
			break
		}
		line++
		var stored postgres.IngestedRow
		if file != nil {
			// InputOffset spans the original bytes even for malformed or multiline records.
			stored.Raw = bytes.TrimLeft(data[start:reader.InputOffset()], "\r\n")
		}
		reject := func(fields []string, reason string) {
			stored.Rejection = fmt.Sprintf("line %d: %s", line, reason)
			rejectW.Write(append(fields, stored.Rejection))
			result.Rejected++
			if file != nil {
				file.Rows = append(file.Rows, stored)
			}
		}
		if readErr != nil {
			bad := make([]string, len(header))
			reject(bad, fmt.Sprintf("malformed CSV: %v", readErr))
			continue
		}
		if len(row) != len(header) {
			reject(row, fmt.Sprintf("got %d fields, want %d", len(row), len(header)))
			continue
		}
		record := make(map[string]string, len(columns))
		for _, key := range columns {
			record[key] = strings.TrimSpace(row[indices[key]])
		}
		if reason := normalizeValidate(record, subs); reason != "" {
			reject(row, reason)
			continue
		}
		out := make([]string, len(columns))
		for i, key := range columns {
			out[i] = record[key]
		}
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
			reject(row, "conflicting record_id; first occurrence kept")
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

func outputPaths(opts Options, r Result) (string, string) {
	base := strings.TrimSuffix(r.File, filepath.Ext(r.File)) + "_" + r.Checksum[:12]
	return filepath.Join(opts.AcceptedDir, base+".csv"), filepath.Join(opts.RejectedDir, base+"_rejected.csv")
}

func rowFingerprint(row []string) string {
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
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

func loadAcceptedRecords(dir string) (map[string]string, error) {
	known := map[string]string{}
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

func loadSubscribers(path string) (map[string]string, error) {
	if path == "" {
		return nil, fmt.Errorf("subscriber reference path is required")
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("open subscriber reference: %w", err)
	}
	defer f.Close()
	r := csv.NewReader(f)
	r.FieldsPerRecord = -1
	h, err := r.Read()
	if err != nil {
		return nil, err
	}
	idx := map[string]int{}
	for i, c := range h {
		idx[strings.TrimSpace(c)] = i
	}
	mi, mok := idx["msisdn"]
	ii, iok := idx["imsi"]
	if !mok || !iok {
		return nil, fmt.Errorf("subscriber reference must contain msisdn and imsi columns")
	}
	subs := map[string]string{}
	for n := 2; ; n++ {
		row, err := r.Read()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("subscriber reference row %d: %w", n, err)
		}
		if mi >= len(row) || ii >= len(row) {
			return nil, fmt.Errorf("subscriber reference row %d has missing fields", n)
		}
		msisdn, err := normalizeNumber(row[mi])
		if err != nil {
			return nil, fmt.Errorf("subscriber reference row %d: %w", n, err)
		}
		subs[msisdn] = strings.TrimSpace(row[ii])
	}
	return subs, nil
}

func normalizeValidate(r map[string]string, subs map[string]string) string {
	for _, key := range columns {
		if key == "partner_plmn" {
			continue
		}
		if r[key] == "" {
			return "required field " + key + " is empty"
		}
	}
	if !validTypes[r["record_type"]] {
		return "unsupported record_type"
	}
	if !validCauses[r["cause_for_term"]] {
		return "unsupported cause_for_term"
	}
	if !validPartialTypes[r["partial_type"]] {
		return "unsupported partial_type"
	}
	for _, key := range []string{"start_time", "ingest_time"} {
		t, err := time.Parse(time.RFC3339, r[key])
		if err != nil {
			return key + " must be ISO 8601 with offset"
		}
		r[key] = t.UTC().Format(time.RFC3339)
	}
	duration, err := strconv.Atoi(r["duration_sec"])
	if err != nil || duration < 0 {
		return "duration_sec must be an integer >= 0"
	}
	if (r["record_type"] == "MOC" || r["record_type"] == "MTC") && r["cause_for_term"] == "NORMAL_RELEASE" && duration == 0 {
		return "voice with NORMAL_RELEASE must have positive duration"
	}
	seq, err := strconv.Atoi(r["sequence_number"])
	if err != nil || seq < 1 {
		return "sequence_number must be an integer >= 1"
	}
	if r["partial_type"] == "NONE" && seq != 1 {
		return "partial_type NONE requires sequence_number 1"
	}
	for _, key := range []string{"served_msisdn", "calling_number", "called_number"} {
		normalized, err := normalizeNumber(r[key])
		if err != nil {
			return key + ": " + err.Error()
		}
		r[key] = normalized
	}
	if r["record_type"] == "MOC" || r["record_type"] == "SMS_MO" {
		if r["calling_number"] != r["served_msisdn"] {
			return "calling_number must equal served_msisdn for MO record"
		}
	} else if r["called_number"] != r["served_msisdn"] {
		return "called_number must equal served_msisdn for MT record"
	}
	if imsi, ok := subs[r["served_msisdn"]]; !ok {
		return "unknown served_msisdn"
	} else if imsi != r["served_imsi"] {
		return "served_imsi does not match subscriber reference"
	}
	roaming := r["roaming_flag"]
	if roaming == "" {
		roaming = strconv.FormatBool(r["mcc"]+r["mnc"] != "25001")
	} else {
		b, err := strconv.ParseBool(roaming)
		if err != nil {
			return "roaming_flag must be true or false"
		}
		roaming = strconv.FormatBool(b)
	}
	r["roaming_flag"] = roaming
	r["sequence_number"] = strconv.Itoa(seq)
	r["duration_sec"] = strconv.Itoa(duration)
	if roaming == "true" && r["partner_plmn"] == "" {
		return "partner_plmn is required for roaming record"
	}
	return ""
}

func normalizeNumber(value string) (string, error) {
	s := strings.TrimSpace(value)
	s = strings.ReplaceAll(s, "+", "")
	s = strings.ReplaceAll(s, "-", "")
	s = strings.ReplaceAll(s, " ", "")
	for _, c := range s {
		if c < '0' || c > '9' {
			return "", fmt.Errorf("must contain digits only (optional +, spaces, hyphens)")
		}
	}
	if len(s) == 10 {
		s = "7" + s
	}
	if len(s) != 11 || s[0] != '7' {
		return "", fmt.Errorf("must normalize to 7XXXXXXXXXX")
	}
	return s, nil
}
