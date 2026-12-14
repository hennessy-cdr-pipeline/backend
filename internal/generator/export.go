package generator

import (
	"context"
	"crypto/sha256"
	"encoding/csv"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"iter"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"time"
)

func hourlyCDRFilename(entity string, simulatedStart time.Time) string {
	return entity + "_" + simulatedStart.Format("20060102_15") + "00.csv"
}

const exportLock = ".cdr-export.lock"

// ArchiveInterruptedExport is only safe after the service has claimed a retry.
// Normal failures clean up their own files. A process crash leaves the lock.
func ArchiveInterruptedExport(dir string) error {
	info, err := os.Lstat(filepath.Join(dir, exportLock))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("invalid export lock in %q", dir)
	}
	archive, err := os.MkdirTemp(filepath.Dir(dir), "."+filepath.Base(dir)+"-interrupted-")
	if err != nil {
		return err
	}
	if err := os.Rename(dir, filepath.Join(archive, "output")); err != nil {
		return errors.Join(err, os.Remove(archive))
	}
	return nil
}

func writeWindowFiles(ctx context.Context, dir string, windows map[string][]CDRRecord, manifest cdrManifest, persist func(iter.Seq[CDRRecord]) error) (err error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	// Claim the directory before checking that it does not contain another run.
	lockPath := filepath.Join(dir, exportLock)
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
	created := make([]string, 0, len(names)+1)
	defer func() {
		if err != nil {
			for _, path := range created {
				err = errors.Join(err, os.Remove(path))
			}
		}
	}()
	for _, name := range names {
		if err := ctx.Err(); err != nil {
			return err
		}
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
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := writeManifest(dir, manifest); err != nil {
		return err
	}
	created = append(created, filepath.Join(dir, "manifest.json"))
	if persist != nil {
		return persist(func(yield func(CDRRecord) bool) {
			for _, name := range names {
				for _, record := range windows[name] {
					if !yield(record) {
						return
					}
				}
			}
		})
	}
	return nil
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
