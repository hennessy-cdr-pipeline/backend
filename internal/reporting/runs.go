package reporting

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"time"
)

type runSummary struct {
	ID        int64           `json:"run_id"`
	RequestID *string         `json:"request_id"`
	Seed      int64           `json:"seed"`
	CreatedAt time.Time       `json:"created_at"`
	Stages    json.RawMessage `json:"stages"`
	Config    json.RawMessage `json:"config,omitempty"`
}

const readRuns = `
SELECT r.id, r.request_id, r.seed, r.created_at,
       coalesce((SELECT jsonb_agg(jsonb_build_object(
           'stage', s.stage, 'status', s.status, 'attempt', s.attempt,
           'records_count', s.records_count, 'files_count', s.files_count,
           'last_error', nullif(s.last_error,''), 'updated_at', s.updated_at
       ) ORDER BY s.stage) FROM cdr_run_stages s WHERE s.run_id = r.id), '[]'::jsonb),
       CASE WHEN $1::bigint <> 0 AND r.request_config IS NOT NULL THEN
           jsonb_build_object('seed',r.seed,
               'voice_count',r.request_config->'VoiceCount',
               'sms_count',r.request_config->'SMSCount',
               'start_date',r.request_config#>'{Period,StartDate}',
               'days',r.request_config#>'{Period,Days}',
               'clean',r.request_config->'Clean')
           || jsonb_strip_nulls(jsonb_build_object(
               'load_profile',r.request_config->'LoadProfile',
               'defects',r.request_config->'Defects'))
       END
FROM cdr_generation_runs r
WHERE $1 = 0 OR r.id = $1
ORDER BY r.id DESC`

func (a pipelineAPI) listRuns(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
	defer cancel()
	rows, err := a.db.Query(ctx, readRuns, int64(0))
	if err != nil {
		pipelineError(w, err)
		return
	}
	defer rows.Close()
	items := make([]runSummary, 0)
	for rows.Next() {
		var u runSummary
		if err := rows.Scan(&u.ID, &u.RequestID, &u.Seed, &u.CreatedAt, &u.Stages, &u.Config); err != nil {
			pipelineError(w, err)
			return
		}
		items = append(items, u)
	}
	if err := rows.Err(); err != nil {
		pipelineError(w, err)
		return
	}
	respond(w, 200, map[string]any{"items": items})
}

func (a pipelineAPI) getRun(w http.ResponseWriter, r *http.Request, id int64) {
	var u runSummary
	err := a.db.QueryRow(r.Context(), readRuns, id).Scan(&u.ID, &u.RequestID, &u.Seed, &u.CreatedAt, &u.Stages, &u.Config)
	if err != nil {
		pipelineError(w, err)
		return
	}
	if len(u.Config) == 0 {
		// Older CLI runs may only have a configuration in the manifest.
		data, err := a.readManifest(id, u.Seed)
		if errors.Is(err, os.ErrNotExist) {
			apiError(w, 409, "no saved configuration for this run")
			return
		}
		if err != nil {
			pipelineError(w, err)
			return
		}
		var manifest struct {
			Config json.RawMessage `json:"config"`
		}
		if err := json.Unmarshal(data, &manifest); err != nil {
			pipelineError(w, err)
			return
		}
		u.Config = manifest.Config
	}
	respond(w, 200, u)
}

func (a pipelineAPI) manifest(w http.ResponseWriter, r *http.Request, id int64) {
	var seed int64
	var ready bool
	err := a.db.QueryRow(r.Context(), `SELECT r.seed, EXISTS (
		SELECT FROM cdr_run_stages s WHERE s.run_id=r.id AND s.stage='generation' AND s.status='succeeded'
	) FROM cdr_generation_runs r WHERE r.id=$1`, id).Scan(&seed, &ready)
	if err != nil {
		pipelineError(w, err)
		return
	}
	if !ready {
		apiError(w, 409, "manifest is not ready")
		return
	}
	data, err := a.readManifest(id, seed)
	if errors.Is(err, os.ErrNotExist) {
		apiError(w, 409, "manifest is unavailable")
		return
	}
	if err != nil {
		pipelineError(w, err)
		return
	}
	respond(w, 200, json.RawMessage(data))
}

func (a pipelineAPI) readManifest(id, seed int64) ([]byte, error) {
	name := filepath.Join(fmt.Sprintf("run-%d", id), "manifest.json")
	f, err := os.OpenInRoot(a.OutputDir, name)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	data, err := io.ReadAll(f)
	if err != nil {
		return nil, err
	}
	var m struct {
		Seed   *int64 `json:"seed"`
		Config *struct {
			StartDate string `json:"start_date"`
			Days      int    `json:"days"`
		} `json:"config"`
		Files []json.RawMessage `json:"files"`
	}
	if err := json.Unmarshal(data, &m); err != nil {
		return nil, err
	}
	if m.Seed == nil || *m.Seed != seed || m.Config == nil || m.Config.StartDate == "" || m.Config.Days <= 0 || m.Files == nil {
		return nil, errors.New("invalid or mismatched run manifest")
	}
	return data, nil
}
