package generator

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/csv"
	"encoding/gob"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"iter"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"time"
)

func dailyCDRFilename(entity string, simulatedStart time.Time) string {
	return entity + "_" + simulatedStart.Format("20060102") + ".csv"
}

const exportLock = ".cdr-export.lock"

type recordSpool struct {
	dir   string
	paths map[string]string
	files map[string]*os.File
	bufs  map[string]*bufio.Writer
	enc   map[string]*gob.Encoder
}

func newRecordSpool() (*recordSpool, error) {
	dir, err := os.MkdirTemp("", "cdr-record-spool-")
	if err != nil {
		return nil, fmt.Errorf("создать временный каталог CDR: %w", err)
	}
	return &recordSpool{
		dir: dir, paths: make(map[string]string), files: make(map[string]*os.File),
		bufs: make(map[string]*bufio.Writer), enc: make(map[string]*gob.Encoder),
	}, nil
}

func (s *recordSpool) Write(record CDRRecord) error {
	name := record.SourceFile
	if s.enc[name] == nil {
		digest := sha256.Sum256([]byte(name))
		path := filepath.Join(s.dir, hex.EncodeToString(digest[:])+".gob")
		f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
		if err != nil {
			return fmt.Errorf("создать временный файл CDR для %q: %w", name, err)
		}
		buffer := bufio.NewWriterSize(f, 64*1024)
		s.paths[name], s.files[name], s.bufs[name], s.enc[name] = path, f, buffer, gob.NewEncoder(buffer)
	}
	if err := s.enc[name].Encode(record); err != nil {
		return fmt.Errorf("записать временную запись CDR для %q: %w", name, err)
	}
	return nil
}

func (s *recordSpool) Close() error {
	var err error
	for name, f := range s.files {
		if flushErr := s.bufs[name].Flush(); flushErr != nil {
			err = errors.Join(err, fmt.Errorf("сбросить временный файл CDR для %q: %w", name, flushErr))
		}
		if closeErr := f.Close(); closeErr != nil {
			err = errors.Join(err, fmt.Errorf("закрыть временный файл CDR для %q: %w", name, closeErr))
		}
		delete(s.files, name)
		delete(s.bufs, name)
	}
	return err
}

func (s *recordSpool) Paths() map[string]string { return s.paths }

func (s *recordSpool) Remove() {
	_ = s.Close()
	_ = os.RemoveAll(s.dir)
}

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

func writeWindowFiles(ctx context.Context, dir string, spools map[string]string, manifest cdrManifest, persist func(iter.Seq[CDRRecord]) error) (err error) {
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

	names := slices.Sorted(maps.Keys(spools))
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
		records, err := readSpool(spools[name])
		if err != nil {
			return err
		}
		path := filepath.Join(dir, name)
		f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o644)
		if err != nil {
			return err
		}
		created = append(created, path)
		checksum, err := writeSortedCSV(f, records)
		if err != nil {
			return err
		}
		manifest.Files = append(manifest.Files, manifestFile{Name: name, Records: len(records), SHA256: checksum})
		if err := os.Remove(spools[name]); err != nil {
			return fmt.Errorf("удалить временный spool для %q: %w", name, err)
		}
		records = nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := writeManifest(dir, manifest); err != nil {
		return err
	}
	created = append(created, filepath.Join(dir, "manifest.json"))
	if persist != nil {
		var readErr error
		persistErr := persist(func(yield func(CDRRecord) bool) {
			for _, name := range names {
				f, err := os.Open(filepath.Join(dir, name))
				if err != nil {
					readErr = fmt.Errorf("открыть CSV-файл CDR для %q: %w", name, err)
					return
				}
				reader := csv.NewReader(f)
				if _, err := reader.Read(); err != nil {
					readErr = fmt.Errorf("прочитать заголовок CSV-файла CDR %q: %w", name, err)
					_ = f.Close()
					return
				}
				for {
					row, err := reader.Read()
					if errors.Is(err, io.EOF) {
						break
					}
					if err != nil {
						readErr = fmt.Errorf("прочитать CSV-файл CDR для %q: %w", name, err)
						_ = f.Close()
						return
					}
					record, err := recordFromRow(row)
					if err != nil {
						readErr = fmt.Errorf("разобрать CSV-файл CDR %q: %w", name, err)
						_ = f.Close()
						return
					}
					if !yield(record) {
						_ = f.Close()
						return
					}
				}
				if err := f.Close(); err != nil {
					readErr = fmt.Errorf("закрыть временный файл CDR для %q: %w", name, err)
					return
				}
			}
		})
		return errors.Join(persistErr, readErr)
	}
	return nil
}

func recordFromRow(row []string) (CDRRecord, error) {
	if len(row) != len(csvHeader) {
		return CDRRecord{}, fmt.Errorf("неожиданное число колонок: %d", len(row))
	}
	startTime, err := time.Parse(timeLayout, row[6])
	if err != nil {
		return CDRRecord{}, fmt.Errorf("start_time %q: %w", row[6], err)
	}
	duration, err := strconv.Atoi(row[7])
	if err != nil {
		return CDRRecord{}, fmt.Errorf("duration_sec %q: %w", row[7], err)
	}
	sequence, err := strconv.Atoi(row[15])
	if err != nil {
		return CDRRecord{}, fmt.Errorf("sequence_number %q: %w", row[15], err)
	}
	ingestTime, err := time.Parse(timeLayout, row[17])
	if err != nil {
		return CDRRecord{}, fmt.Errorf("ingest_time %q: %w", row[17], err)
	}
	roaming, err := strconv.ParseBool(row[19])
	if err != nil {
		return CDRRecord{}, fmt.Errorf("roaming_flag %q: %w", row[19], err)
	}
	return CDRRecord{
		RecordID: row[0], RecordType: row[1], ServedIMSI: row[2], ServedMSISDN: row[3],
		CallingNumber: row[4], CalledNumber: row[5], StartTime: startTime, DurationSec: duration,
		CauseForTerm: row[8], MCC: row[9], MNC: row[10], LAC: row[11], CellID: row[12],
		RecordingEntity: row[13], ChargingID: row[14], SequenceNumber: sequence, PartialType: row[16],
		IngestTime: ingestTime, SourceFile: row[18], RoamingFlag: roaming, PartnerPLMN: row[20],
	}, nil
}

func readSpool(path string) ([]CDRRecord, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("открыть временный файл CDR %q: %w", path, err)
	}
	defer f.Close()
	decoder := gob.NewDecoder(f)
	var records []CDRRecord
	for {
		var record CDRRecord
		err := decoder.Decode(&record)
		if errors.Is(err, io.EOF) {
			return records, nil
		}
		if err != nil {
			return nil, fmt.Errorf("прочитать временный файл CDR %q: %w", path, err)
		}
		records = append(records, record)
	}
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
