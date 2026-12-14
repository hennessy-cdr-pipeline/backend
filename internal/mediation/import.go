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
	err = w.ProcessRun(ctx, id, manifest, counts, db)
	result := postgres.StageResult{Status: postgres.Succeeded, FilesCount: counts.FilesCount, RecordsCount: counts.RecordsCount}
	if err != nil {
		result = postgres.StageResult{Status: postgres.Failed, LastError: err.Error()}
		if errors.Is(err, context.Canceled) {
			result.Status = postgres.Canceled
		}
	}
	finish, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return errors.Join(err, db.FinishStage(finish, id, postgres.Mediation, attempt, result))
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
	name := fmt.Sprintf("run-%d", id)
	var m struct {
		Files []manifestFile `json:"files"`
	}
	if err := json.Unmarshal(manifest, &m); err != nil {
		return fmt.Errorf("manifest.json: %w", err)
	}
	if m.Files == nil || int64(len(m.Files)) != counts.FilesCount {
		return errors.New("manifest file count differs from generation")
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
	known := make(map[string]string)
	seen := make(map[string]bool)
	var total int64
	for _, f := range m.Files {
		if err := ctx.Err(); err != nil {
			return err
		}
		if !filepath.IsLocal(f.Name) || strings.ContainsAny(f.Name, `/\:`) || filepath.Ext(f.Name) != ".csv" || seen[f.Name] {
			return fmt.Errorf("invalid or duplicate CSV name %q", f.Name)
		}
		seen[f.Name] = true
		data, err := readRegular(filepath.Join(w.Input, name, f.Name))
		if err != nil {
			return err
		}
		file := postgres.IngestedFile{Name: f.Name, SHA256: f.SHA256, ReceivedAt: time.Now().UTC().Truncate(time.Microsecond)}
		r, err := processCSV(f.Name, data, opts, known, &file)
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
		total += int64(f.Records)
	}
	if total != counts.RecordsCount {
		return errors.New("manifest record count differs from generation")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	dest := filepath.Join(w.Output, name)
	// Recover if the previous worker published the directory just before losing its DB session.
	old, err := readRegular(filepath.Join(dest, "manifest.json"))
	if err == nil && bytes.Equal(old, manifest) {
		return nil
	}
	if !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("existing result for %s does not match this run", name)
	}
	if err := os.WriteFile(filepath.Join(tmp, "manifest.json"), manifest, 0644); err != nil {
		return err
	}
	// MkdirTemp uses 0700. Allow the host to read container-created results.
	if err := os.Chmod(tmp, 0755); err != nil {
		return err
	}
	return os.Rename(tmp, dest)
}
