package mediation

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/hennessy-cdr-pipeline/backend/internal/postgres"
)

type FileStore interface {
	Receipts(context.Context, int64) ([]postgres.Receipt, error)
	FileOutput(context.Context, int64) (postgres.FileOutput, error)
	SaveFile(context.Context, int64, *postgres.IngestedFile) error
}

type Importer struct {
	Input, Output, Subscribers string
}

type manifestFile struct {
	Name    string `json:"name"`
	Records int    `json:"records"`
	SHA256  string `json:"sha256"`
}

func (w Importer) Scan(ctx context.Context, url string) error {
	db, err := postgres.Open(ctx, url)
	if err != nil {
		return err
	}
	defer db.Close(context.Background())
	ids, err := db.ReadyRuns(ctx)
	if err != nil {
		return err
	}
	var failures []error
	for _, id := range ids {
		if ctx.Err() != nil {
			break
		}
		if err := w.tryRun(ctx, db, id); err != nil {
			failures = append(failures, fmt.Errorf("run-%d: %w", id, err))
		}
	}
	return errors.Join(failures...)
}

func (w Importer) tryRun(ctx context.Context, db *postgres.Store, id int64) error {
	name := fmt.Sprintf("run-%d", id)
	dir := filepath.Join(w.Input, name)
	info, err := os.Lstat(dir)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if !info.IsDir() {
		return fmt.Errorf("expected directory %s", dir)
	}
	manifest, err := readRegular(filepath.Join(dir, "manifest.json"))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	attempt, counts, err := db.ClaimMediation(ctx, id)
	if err != nil || attempt == 0 {
		return err
	}
	active := postgres.MediationAttempt{Store: db, RunID: id, Attempt: attempt}
	subs, err := active.RunSubscribers(ctx, func() (map[string]postgres.Subscriber, error) {
		return loadSubscribers(w.Subscribers)
	})
	if err == nil {
		err = w.processRun(ctx, id, manifest, counts, active, subs, func(publish func() error) error {
			return active.Complete(ctx, counts, publish)
		})
	}
	if err == nil || errors.Is(err, postgres.ErrStageTransition) {
		// A user cancellation has already been persisted by StopRun.
		return nil
	}
	if ctx.Err() != nil {
		// Closing this session releases the advisory lock. Leave the running
		// attempt recoverable, unlike an explicit user cancellation.
		return ctx.Err()
	}
	finish, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	result := postgres.StageResult{Status: postgres.Failed, LastError: err.Error()}
	finishErr := db.FinishStage(finish, id, postgres.Mediation, attempt, result)
	if errors.Is(finishErr, postgres.ErrStageTransition) {
		return nil
	}
	return errors.Join(err, finishErr)
}

func readRegular(path string) ([]byte, error) {
	info, err := os.Lstat(path)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("expected regular file %s", path)
	}
	return os.ReadFile(path)
}

// ProcessRun builds a complete run beside its destination. Never expose a partial journal
// or reuse a partially written clean directory on retry.
func (w Importer) ProcessRun(ctx context.Context, id int64, manifest []byte, counts postgres.StageResult, store FileStore) error {
	subs, err := loadSubscribers(w.Subscribers)
	if err != nil {
		return err
	}
	return w.processRun(ctx, id, manifest, counts, store, subs, func(publish func() error) error { return publish() })
}

func (w Importer) processRun(ctx context.Context, id int64, manifest []byte, counts postgres.StageResult, store FileStore, subs map[string]postgres.Subscriber, complete func(func() error) error) error {
	name := fmt.Sprintf("run-%d", id)
	var m struct {
		Files []manifestFile `json:"files"`
	}
	if err := json.Unmarshal(manifest, &m); err != nil {
		return fmt.Errorf("manifest.json: %w", err)
	}
	receipts, err := store.Receipts(ctx, id)
	if err != nil {
		return err
	}
	committed, err := checkManifest(m.Files, counts, receipts)
	if err != nil {
		return err
	}
	dest := filepath.Join(w.Output, name)
	old, err := readRegular(filepath.Join(dest, "manifest.json"))
	if err == nil {
		if !bytes.Equal(old, manifest) {
			return fmt.Errorf("existing result for %s does not match this run", name)
		}
		if len(committed) == len(m.Files) {
			return complete(func() error { return nil })
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if err := os.MkdirAll(w.Output, 0755); err != nil {
		return err
	}
	tmp, err := os.MkdirTemp(w.Output, "."+name+"-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(tmp)
	opts := Options{SubscribersPath: w.Subscribers, AcceptedDir: filepath.Join(tmp, "clean"), RejectedDir: filepath.Join(tmp, "rejected")}
	var batchStore batchFileStore
	// Use the transactional path for PostgreSQL. Custom FileStore adapters
	// retain their SaveFile and FileOutput callbacks.
	switch s := store.(type) {
	case *postgres.Store:
		batchStore = s
	case postgres.MediationAttempt:
		batchStore = s
	}
	var known map[string]recordFingerprint
	if batchStore == nil {
		known = make(map[string]recordFingerprint)
	}
	for _, dir := range []string{opts.AcceptedDir, opts.RejectedDir} {
		if err := os.MkdirAll(dir, 0755); err != nil {
			return err
		}
	}
	for _, receipt := range receipts {
		var err error
		if batchStore != nil {
			err = restoreBatchedFile(ctx, batchStore, opts, receipt)
		} else {
			err = restoreFile(ctx, store, opts, receipt, known)
		}
		if err != nil {
			return fmt.Errorf("restore %s: %w", receipt.Name, err)
		}
	}
	for _, f := range m.Files {
		if err := ctx.Err(); err != nil {
			return err
		}
		if receipt, ok := committed[f.Name]; ok {
			r := Result{File: f.Name, Checksum: receipt.SHA256, Accepted: receipt.Accepted, Rejected: receipt.Rejected, Duplicates: receipt.Duplicates}
			if err := appendJournal(opts.AcceptedDir, r, receipt.ReceivedAt.UTC()); err != nil {
				return err
			}
			continue
		}
		path := filepath.Join(w.Input, name, f.Name)
		if batchStore != nil {
			result, receivedAt, err := importBatches(ctx, batchStore, id, path, f, opts, subs)
			if err != nil {
				return fmt.Errorf("%s: %w", f.Name, err)
			}
			if err := appendJournal(opts.AcceptedDir, result, receivedAt); err != nil {
				return err
			}
			continue
		}
		data, err := readRegular(path)
		if err != nil {
			return err
		}
		file := postgres.IngestedFile{Name: f.Name, SHA256: f.SHA256, ReceivedAt: time.Now().UTC().Truncate(time.Microsecond)}
		r, err := processCSV(f.Name, data, opts, subs, known, &file)
		if err != nil {
			return fmt.Errorf("%s: %w", f.Name, err)
		}
		if r.SkippedDuplicate || r.Accepted+r.Rejected+r.Duplicates != f.Records {
			return fmt.Errorf("%s: record count mismatch", f.Name)
		}
		if err := store.SaveFile(ctx, id, &file); err != nil {
			return fmt.Errorf("save %s: %w", f.Name, err)
		}
		if err := appendJournal(opts.AcceptedDir, r, file.ReceivedAt); err != nil {
			return err
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if old != nil {
		return complete(func() error { return nil })
	}
	if err := os.WriteFile(filepath.Join(tmp, "manifest.json"), manifest, 0644); err != nil {
		return err
	}
	// MkdirTemp uses 0700. Allow the host to read container-created results.
	if err := os.Chmod(tmp, 0755); err != nil {
		return err
	}
	return complete(func() error { return os.Rename(tmp, dest) })
}

func validCSVName(name string) bool {
	return filepath.IsLocal(name) && !strings.ContainsAny(name, `/\:`) && filepath.Ext(name) == ".csv"
}
