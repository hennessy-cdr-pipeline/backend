package generator

import (
	"crypto/sha256"
	"encoding/csv"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"time"
)

func hourlyCDRFilename(entity string, simulatedStart time.Time) string {
	return entity + "_" + simulatedStart.Format("20060102_15") + "00.csv"
}

func writeWindowFiles(dir string, windows map[string][]CDRRecord, manifest cdrManifest) (err error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	// Claim the directory before checking that it does not contain another run.
	lockPath := filepath.Join(dir, ".cdr-export.lock")
	lock, err := os.OpenFile(lockPath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return fmt.Errorf("заблокировать каталог CDR %q: %w", dir, err)
	}
	defer func() { err = errors.Join(err, os.Remove(lockPath)) }()
	if err := lock.Close(); err != nil {
		return err
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	if len(entries) != 1 { // The only entry should be our lock file.
		return fmt.Errorf("каталог CDR %q должен быть пустым перед выгрузкой", dir)
	}

	names := slices.Sorted(maps.Keys(windows))
	manifest.Files = make([]manifestFile, 0, len(names))
	created := make([]string, 0, len(names))
	defer func() {
		if err != nil {
			for _, path := range created {
				err = errors.Join(err, os.Remove(path))
			}
		}
	}()
	for _, name := range names {
		path := filepath.Join(dir, name)
		f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o644)
		if err != nil {
			return err
		}
		created = append(created, path)
		records := windows[name]
		checksum, err := writeSortedCSV(f, records)
		if err != nil {
			return err
		}
		manifest.Files = append(manifest.Files, manifestFile{Name: name, Records: len(records), SHA256: checksum})
	}
	return writeManifest(dir, manifest)
}

func writeSortedCSV(f *os.File, records []CDRRecord) (checksum string, err error) {
	defer func() { err = errors.Join(err, f.Close()) }()
	slices.SortStableFunc(records, func(a, b CDRRecord) int {
		return a.IngestTime.Compare(b.IngestTime)
	})
	digest := sha256.New()
	writer := csv.NewWriter(io.MultiWriter(f, digest))
	if err := writer.Write(csvHeader); err != nil {
		return "", fmt.Errorf("write CDR header to %q: %w", f.Name(), err)
	}
	for _, record := range records {
		if err := writer.Write(record.toRow()); err != nil {
			return "", fmt.Errorf("write CDR %q to %q: %w", record.RecordID, f.Name(), err)
		}
	}
	writer.Flush()
	if err := writer.Error(); err != nil {
		return "", fmt.Errorf("flush CDR file %q: %w", f.Name(), err)
	}
	return hex.EncodeToString(digest.Sum(nil)), nil
}
