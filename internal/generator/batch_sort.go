package generator

import (
	"bufio"
	"context"
	"encoding/gob"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
)

const (
	sortBatchSize = 50_000
	mergeFanIn    = 16
)

func writeBatchedCSV(ctx context.Context, f *os.File, spoolPath string) (int, string, error) {
	count := 0
	checksum, err := writeCDRCSV(f, func(write func(CDRRecord) error) error {
		batches, err := sortSpoolBatches(ctx, spoolPath)
		if err != nil {
			return err
		}
		if err := os.Remove(spoolPath); err != nil {
			return fmt.Errorf("remove CDR spool: %w", err)
		}
		// All temporary batches live beside the spool and are removed with it
		// if the export fails. Retire each merged group to limit disk usage.
		dir := filepath.Dir(spoolPath)
		for len(batches) > mergeFanIn {
			var merged []string
			for group := range slices.Chunk(batches, mergeFanIn) {
				if len(group) == 1 {
					merged = append(merged, group[0])
					continue
				}
				path, err := writeSortBatch(dir, func(emit func(CDRRecord) error) error {
					return mergeSortBatches(ctx, group, emit)
				})
				if err != nil {
					return err
				}
				if err := removeSortBatches(group); err != nil {
					return err
				}
				merged = append(merged, path)
			}
			batches = merged
		}
		if err := mergeSortBatches(ctx, batches, func(record CDRRecord) error {
			count++
			return write(record)
		}); err != nil {
			return err
		}
		return removeSortBatches(batches)
	})
	return count, checksum, err
}

func sortSpoolBatches(ctx context.Context, path string) (paths []string, err error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("open CDR spool: %w", err)
	}
	defer func() { err = errors.Join(err, f.Close()) }()
	decoder := gob.NewDecoder(f)
	dir := filepath.Dir(path)
	records := make([]CDRRecord, 0, sortBatchSize)
	eof := false
	for !eof {
		for len(records) < sortBatchSize {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			var record CDRRecord
			if err := decoder.Decode(&record); err != nil {
				if errors.Is(err, io.EOF) {
					eof = true
					break
				}
				return nil, fmt.Errorf("read CDR spool %q: %w", path, err)
			}
			records = append(records, record)
		}
		if len(records) == 0 {
			break
		}
		sortRecords(records)
		batch, err := writeSortBatch(dir, func(emit func(CDRRecord) error) error {
			for _, record := range records {
				if err := ctx.Err(); err != nil {
					return err
				}
				if err := emit(record); err != nil {
					return err
				}
			}
			return nil
		})
		if err != nil {
			return nil, err
		}
		paths = append(paths, batch)
		clear(records)
		records = records[:0]
	}
	return paths, nil
}

func writeSortBatch(dir string, emit func(func(CDRRecord) error) error) (path string, err error) {
	f, err := os.CreateTemp(dir, "sorted-*.gob")
	if err != nil {
		return "", fmt.Errorf("create CDR sort batch: %w", err)
	}
	defer func() { err = errors.Join(err, f.Close()) }()
	buffer := bufio.NewWriterSize(f, 64*1024)
	encoder := gob.NewEncoder(buffer)
	if err := emit(func(record CDRRecord) error {
		if err := encoder.Encode(record); err != nil {
			return fmt.Errorf("write CDR sort batch %q: %w", f.Name(), err)
		}
		return nil
	}); err != nil {
		return "", err
	}
	return f.Name(), buffer.Flush()
}

type sortBatchReader struct {
	file    *os.File
	decoder *gob.Decoder
	record  CDRRecord
	active  bool
}

func (r *sortBatchReader) advance() error {
	// gob leaves zero fields untouched when decoding into a reused struct.
	r.record = CDRRecord{}
	err := r.decoder.Decode(&r.record)
	r.active = err == nil
	if err != nil && !errors.Is(err, io.EOF) {
		return fmt.Errorf("read CDR sort batch %q: %w", r.file.Name(), err)
	}
	return nil
}

func mergeSortBatches(ctx context.Context, paths []string, emit func(CDRRecord) error) (err error) {
	readers := make([]sortBatchReader, len(paths))
	for i, path := range paths {
		if err := ctx.Err(); err != nil {
			return err
		}
		f, openErr := os.Open(path)
		if openErr != nil {
			return fmt.Errorf("open CDR sort batch: %w", openErr)
		}
		defer func() { err = errors.Join(err, f.Close()) }()
		readers[i] = sortBatchReader{file: f, decoder: gob.NewDecoder(f)}
		if err := readers[i].advance(); err != nil {
			return err
		}
	}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		next := -1
		for i := range readers {
			// Prefer the earlier batch on ties to preserve generation order.
			if readers[i].active && (next < 0 || readers[i].record.IngestTime.Before(readers[next].record.IngestTime)) {
				next = i
			}
		}
		if next < 0 {
			return nil
		}
		if err := emit(readers[next].record); err != nil {
			return err
		}
		if err := readers[next].advance(); err != nil {
			return err
		}
	}
}

func removeSortBatches(paths []string) error {
	for _, path := range paths {
		if err := os.Remove(path); err != nil {
			return fmt.Errorf("remove CDR sort batch: %w", err)
		}
	}
	return nil
}
