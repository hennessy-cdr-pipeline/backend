package mediation

import (
	"bytes"
	"context"
	"encoding/csv"
	"errors"
	"fmt"
	"os"
	"strings"

	"github.com/hennessy-cdr-pipeline/backend/internal/postgres"
)

// Check every previously committed file before accepting any new one.
func checkManifest(files []manifestFile, counts postgres.StageResult, receipts []postgres.Receipt) (map[string]postgres.Receipt, error) {
	if files == nil || int64(len(files)) != counts.FilesCount {
		return nil, errors.New("manifest file count differs from generation")
	}
	seen := make(map[string]manifestFile, len(files))
	var total int64
	for _, f := range files {
		if _, exists := seen[f.Name]; exists || !validCSVName(f.Name) {
			return nil, fmt.Errorf("invalid or duplicate CSV name %q", f.Name)
		}
		if f.Records < 0 {
			return nil, fmt.Errorf("%s: negative record count", f.Name)
		}
		seen[f.Name] = f
		total += int64(f.Records)
	}
	if total != counts.RecordsCount {
		return nil, errors.New("manifest record count differs from generation")
	}
	committed := make(map[string]postgres.Receipt, len(receipts))
	for _, r := range receipts {
		f, ok := seen[r.Name]
		if !ok || !strings.EqualFold(f.SHA256, r.SHA256) || f.Records != r.Accepted+r.Rejected+r.Duplicates {
			return nil, fmt.Errorf("%s: manifest differs from committed ingestion", r.Name)
		}
		committed[r.Name] = r
	}
	return committed, nil
}

func restoreFile(ctx context.Context, store FileStore, opts Options, receipt postgres.Receipt, known map[string]string) error {
	output, err := store.FileOutput(ctx, receipt.ID)
	if err != nil {
		return err
	}
	if len(output.Clean) != receipt.Accepted || len(output.Rejected) != receipt.Rejected {
		return errors.New("committed rows differ from ingestion journal")
	}
	for _, row := range output.Clean {
		if len(row) != len(columns) {
			return errors.New("invalid stored clean row")
		}
		known[row[0]] = rowFingerprint(row)
	}
	r := Result{File: receipt.Name, Checksum: receipt.SHA256, Accepted: receipt.Accepted, Rejected: receipt.Rejected, Duplicates: receipt.Duplicates}
	clean, rejected := outputPaths(opts, r)
	if err := writeOutput(clean, columns, output.Clean); err != nil {
		return err
	}
	header := receipt.Header
	if header == nil {
		// Older imports did not retain the CSV header.
		header = columns
	}
	rows := make([][]string, 0, len(output.Rejected))
	for _, bad := range output.Rejected {
		fields, err := csv.NewReader(bytes.NewReader(bad.Raw)).Read()
		if err != nil {
			fields = make([]string, len(header))
		}
		rows = append(rows, append(fields, bad.Reason))
	}
	if err := writeOutput(rejected, append(append([]string{}, header...), "rejection_reason"), rows); err != nil {
		return err
	}
	if err := os.WriteFile(clean+".sha256", []byte(r.Checksum+"\n"), 0644); err != nil {
		return err
	}
	return nil
}

func writeOutput(path string, header []string, rows [][]string) error {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	w := csv.NewWriter(f)
	err = w.Write(header)
	if err == nil {
		err = w.WriteAll(rows)
	}
	return errors.Join(err, f.Close())
}
