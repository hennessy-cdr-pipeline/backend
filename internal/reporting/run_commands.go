package reporting

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/hennessy-cdr-pipeline/backend/internal/generator"
	gen "github.com/hennessy-cdr-pipeline/backend/proto/generator/v1"
	med "github.com/hennessy-cdr-pipeline/backend/proto/mediation/v1"
)

type createRunBody struct {
	RequestID *string    `json:"request_id"`
	Config    runOptions `json:"config"`
}

type runOptions struct {
	Seed        *int64                  `json:"seed"`
	VoiceCount  *int32                  `json:"voice_count"`
	SMSCount    *int32                  `json:"sms_count"`
	StartDate   string                  `json:"start_date"`
	Days        *int32                  `json:"days"`
	Clean       bool                    `json:"clean"`
	LoadProfile *generator.LoadProfile  `json:"load_profile"`
	Defects     *generator.DefectConfig `json:"defects"`
}

// Null must not silently enable defaults, especially for defect percentages.
// request_id, outside config, remains nullable.
func (c *runOptions) UnmarshalJSON(data []byte) error {
	dec := json.NewDecoder(bytes.NewReader(data))
	for {
		token, err := dec.Token()
		if err == io.EOF {
			break
		}
		if err != nil {
			return err
		}
		if token == nil {
			return errors.New("null generation option")
		}
	}
	type options runOptions
	dec = json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	return dec.Decode((*options)(c))
}

func (a pipelineAPI) createRun(w http.ResponseWriter, r *http.Request) {
	var body createRunBody
	if !decodeRequest(w, r, &body) {
		return
	}
	c := body.Config
	days := generator.DefaultDays
	if c.Days != nil {
		days = int(*c.Days)
	}
	if c.VoiceCount == nil || c.SMSCount == nil || *c.VoiceCount < 0 || *c.SMSCount < 0 {
		apiError(w, 400, "voice_count and sms_count must be non-negative integers")
		return
	}
	if err := generator.ValidatePeriod(generator.Period{StartDate: c.StartDate, Days: days}); err != nil {
		apiError(w, 400, err.Error())
		return
	}
	if err := generator.ValidateOptions(c.LoadProfile, c.Defects); err != nil {
		apiError(w, 400, err.Error())
		return
	}
	key := rand.Text()
	if body.RequestID != nil {
		key = *body.RequestID
		if strings.TrimSpace(key) == "" || len(key) > 128 || strings.ContainsRune(key, 0) {
			apiError(w, 400, "invalid request_id")
			return
		}
	}
	if a.Generator == nil {
		apiError(w, 500, "generator is not configured")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
	defer cancel()
	config := &gen.RunConfig{
		Seed: c.Seed, VoiceCount: *c.VoiceCount, SmsCount: *c.SMSCount, StartDate: c.StartDate,
		Days: c.Days, Clean: c.Clean, UseCatalog: true,
	}
	if c.LoadProfile != nil {
		config.LoadProfile = &gen.LoadProfile{Days: make(map[string]*gen.DaySchedule)}
		for name, intervals := range *c.LoadProfile {
			day := &gen.DaySchedule{}
			for _, p := range intervals {
				day.Intervals = append(day.Intervals, &gen.PeakInterval{From: p.From, To: p.To, IncreasePercent: p.IncreasePercent})
			}
			config.LoadProfile.Days[name] = day
		}
	}
	if d := c.Defects; d != nil {
		config.Defects = &gen.DefectConfig{FailedAttemptsPercent: d.FailedAttempts, PartialRecordsPercent: d.PartialRecords,
			DuplicatesPercent: d.Duplicates, LateRecordsPercent: d.LateRecords}
	}
	reply, err := a.Generator.StartRun(ctx, &gen.StartRunRequest{RequestId: key, Config: config})
	if err != nil {
		pipelineError(w, err)
		return
	}
	// A repeated request_id may refer to a completed attempt.
	var state string
	err = a.db.QueryRow(ctx, "SELECT status FROM cdr_run_stages WHERE run_id=$1 AND stage='generation'", reply.RunId).Scan(&state)
	if err != nil {
		pipelineError(w, err)
		return
	}
	respond(w, http.StatusAccepted, map[string]any{"run_id": reply.RunId, "status": state})
}

func (a pipelineAPI) cancelRun(w http.ResponseWriter, r *http.Request, id int64) {
	var stage string
	err := a.db.QueryRow(r.Context(), `SELECT coalesce(
		(SELECT stage FROM cdr_run_stages WHERE run_id=r.id AND status='running'
		 ORDER BY stage LIMIT 1), '') FROM cdr_generation_runs r WHERE r.id=$1`, id).Scan(&stage)
	if err != nil {
		pipelineError(w, err)
		return
	}
	if stage == "" {
		apiError(w, 409, "no running stage")
		return
	}
	a.command(w, r.Context(), id, stage, false)
}

func (a pipelineAPI) retryRun(w http.ResponseWriter, r *http.Request, id int64) {
	var req struct {
		Stage string `json:"stage"`
	}
	if !decodeRequest(w, r, &req) {
		return
	}
	if req.Stage != "generation" && req.Stage != "mediation" {
		apiError(w, 400, "stage must be generation or mediation")
		return
	}
	a.command(w, r.Context(), id, req.Stage, true)
}

func (a pipelineAPI) command(w http.ResponseWriter, ctx context.Context, id int64, stage string, retry bool) {
	var err error
	switch stage {
	case "generation":
		if a.Generator == nil {
			apiError(w, 500, "generator is not configured")
			return
		}
		if retry {
			_, err = a.Generator.RetryRun(ctx, &gen.RetryRunRequest{RunId: id})
		} else {
			_, err = a.Generator.StopRun(ctx, &gen.StopRunRequest{RunId: id})
		}
	case "mediation":
		if a.Mediation == nil {
			apiError(w, 500, "mediation is not configured")
			return
		}
		if retry {
			_, err = a.Mediation.RetryRun(ctx, &med.RetryRunRequest{RunId: id})
		} else {
			_, err = a.Mediation.StopRun(ctx, &med.StopRunRequest{RunId: id})
		}
	}
	if err != nil {
		pipelineError(w, err)
		return
	}
	result := map[string]any{"run_id": id}
	if retry {
		result["stage"] = stage
	}
	respond(w, http.StatusAccepted, result)
}
