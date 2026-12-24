package reporting

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net/http"
	"strconv"
	"time"

	gen "github.com/hennessy-cdr-pipeline/backend/proto/generator/v1"
	med "github.com/hennessy-cdr-pipeline/backend/proto/mediation/v1"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type Pipeline struct {
	Generator gen.GeneratorServiceClient
	Mediation med.MediationServiceClient
	OutputDir string
}

type pipelineAPI struct {
	Pipeline
	db *pgxpool.Pool
}

func (p Pipeline) register(mux *http.ServeMux, db *pgxpool.Pool) {
	if p.OutputDir == "" {
		p.OutputDir = "cdr_output"
	}
	a := pipelineAPI{Pipeline: p, db: db}
	mux.HandleFunc("POST /api/v1/runs", a.createRun)
	mux.HandleFunc("GET /api/v1/runs", a.listRuns)
	mux.HandleFunc("GET /api/v1/runs/{run_id}", withRunID(a.getRun))
	mux.HandleFunc("GET /api/v1/runs/{run_id}/manifest", withRunID(a.manifest))
	mux.HandleFunc("POST /api/v1/runs/{run_id}/cancel", withRunID(a.cancelRun))
	mux.HandleFunc("POST /api/v1/runs/{run_id}/retry", withRunID(a.retryRun))
	mux.HandleFunc("GET /api/v1/runs/{run_id}/events", withRunID(a.events))
	mux.HandleFunc("POST /api/v1/subscribers", a.createSubscriber)
	mux.HandleFunc("GET /api/v1/subscribers", a.subscribers)
	mux.HandleFunc("GET /api/v1/subscribers/{msisdn}", a.subscribers)
	mux.HandleFunc("DELETE /api/v1/subscribers/{msisdn}", a.deleteSubscriber)
}

func withRunID(next func(http.ResponseWriter, *http.Request, int64)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		id, err := strconv.ParseUint(r.PathValue("run_id"), 10, 63)
		if err != nil || id == 0 {
			apiError(w, 400, "run_id must be a positive integer")
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
		defer cancel()
		next(w, r.WithContext(ctx), int64(id))
	}
}

func decodeRequest(w http.ResponseWriter, r *http.Request, dst any) bool {
	// A minute-by-minute weekly profile may contain 10,080 intervals.
	limit := int64(16384)
	if _, ok := dst.(*createRunBody); ok {
		limit = 1 << 20
	}
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, limit))
	dec.DisallowUnknownFields()
	if dec.Decode(dst) != nil || dec.Decode(new(any)) != io.EOF {
		apiError(w, 400, "invalid JSON request")
		return false
	}
	return true
}

func apiError(w http.ResponseWriter, code int, message string) {
	names := map[int]string{400: "INVALID_REQUEST", 404: "NOT_FOUND", 409: "INVALID_STATE", 500: "INTERNAL_ERROR"}
	respond(w, code, map[string]string{"code": names[code], "message": message})
}

func pipelineError(w http.ResponseWriter, err error) {
	if errors.Is(err, pgx.ErrNoRows) {
		apiError(w, 404, "run not found")
		return
	}
	switch status.Code(err) {
	case codes.InvalidArgument:
		apiError(w, 400, status.Convert(err).Message())
	case codes.NotFound:
		apiError(w, 404, "run not found")
	case codes.AlreadyExists, codes.FailedPrecondition, codes.Aborted:
		apiError(w, 409, status.Convert(err).Message())
	default:
		log.Printf("pipeline request: %v", err)
		apiError(w, 500, "pipeline request failed")
	}
}
