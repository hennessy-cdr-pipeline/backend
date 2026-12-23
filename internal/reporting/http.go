package reporting

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

var (
	numberPattern    = regexp.MustCompile(`^[0-9]{1,15}$`)
	timestampPattern = regexp.MustCompile(`^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]{1,9})?(Z|[+-]([01][0-9]|2[0-3]):[0-5][0-9])$`)
)

func parsePeriod(v url.Values) (Period, error) {
	if v.Has("month") {
		if v.Has("from") || v.Has("to") {
			return Period{}, errors.New("month cannot be combined with from or to")
		}
		start, err := time.Parse("2006-01", v.Get("month"))
		if err != nil || start.Year() < 1 || v.Get("month") == "9999-12" {
			return Period{}, errors.New("invalid UTC month")
		}
		end := start.AddDate(0, 1, 0)
		return Period{From: &start, To: &end}, nil
	}
	if !v.Has("from") && !v.Has("to") {
		return Period{}, nil
	}
	parse := func(name string) (time.Time, error) {
		raw := v.Get(name)
		t, err := time.Parse(time.RFC3339Nano, raw)
		t = t.UTC()
		if err != nil || !timestampPattern.MatchString(raw) || t.Year() < 1 || t.Year() > 9999 {
			return time.Time{}, errors.New(name + " must be an RFC3339 timestamp with offset")
		}
		return t, nil
	}
	from, err := parse("from")
	if err != nil {
		return Period{}, err
	}
	to, err := parse("to")
	if err != nil {
		return Period{}, err
	}
	if !from.Before(to) {
		return Period{}, errors.New("from must precede to")
	}
	return Period{From: &from, To: &to}, nil
}

// ParseQuery validates a subscriber number and the raw query of a UDR request.
func ParseQuery(number, raw string) (Query, error) {
	if number != "" && !numberPattern.MatchString(number) {
		return Query{}, errors.New("invalid msisdn")
	}
	v, err := url.ParseQuery(raw)
	if err != nil {
		return Query{}, errors.New("invalid query string")
	}

	if number == "" && !v.Has("month") {
		return Query{}, errors.New("month is required")
	}
	for name, values := range v {
		switch name {
		case "run_id", "from", "to", "month", "type", "direction", "roaming":
		default:
			return Query{}, errors.New("unsupported parameter")
		}
		if len(values) != 1 || values[0] == "" {
			return Query{}, errors.New(name + " must have one non-empty value")
		}
	}
	q := Query{MSISDN: number, Service: v.Get("type"), Direction: v.Get("direction")}
	if v.Has("run_id") {
		id, err := strconv.ParseUint(v.Get("run_id"), 10, 63)
		if err != nil || id == 0 {
			return Query{}, errors.New("run_id must be a positive integer")
		}
		q.RunID = int64(id)
	}
	return parseFilters(q, v)
}

// parseFilters keeps service, direction, roaming and UTC boundaries consistent
// between event pages and UDR aggregation.
func parseFilters(q Query, v url.Values) (Query, error) {
	var err error
	if q.Service != "" && q.Service != "voice" && q.Service != "sms" {
		return Query{}, errors.New("type must be voice or sms")
	}
	if q.Direction != "" && q.Direction != "incoming" && q.Direction != "outgoing" {
		return Query{}, errors.New("direction must be incoming or outgoing")
	}
	if v.Has("roaming") {
		value := v.Get("roaming")
		if value != "true" && value != "false" {
			return Query{}, errors.New("roaming must be true or false")
		}
		roaming := value == "true"
		q.Roaming = &roaming
	}
	q.Period, err = parsePeriod(v)
	return q, err
}

func respond(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(body); err != nil {
		log.Printf("write response: %v", err)
	}
}

// Handler serves the subscriber UDR and database health endpoints.
func Handler(db *pgxpool.Pool) http.Handler {
	return HandlerWithPipeline(db, Pipeline{})
}

func HandlerWithPipeline(db *pgxpool.Pool, p Pipeline) http.Handler {
	mux := http.NewServeMux()
	p.register(mux, db)
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		if db.Ping(ctx) != nil {
			respond(w, http.StatusServiceUnavailable, map[string]string{"status": "unavailable"})
			return
		}
		respond(w, http.StatusOK, map[string]string{"status": "ok"})
	})
	mux.HandleFunc("GET /api/v1/udr/{msisdn}", func(w http.ResponseWriter, r *http.Request) {
		fail := func(status int, code, message string) {
			respond(w, status, map[string]string{"code": code, "message": message})
		}
		q, err := ParseQuery(r.PathValue("msisdn"), r.URL.RawQuery)
		if err != nil {
			fail(http.StatusBadRequest, "INVALID_REQUEST", err.Error())
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
		defer cancel()
		report, err := SubscriberUDR(ctx, db, q)
		switch {
		case err == nil:
			respond(w, http.StatusOK, report)
		case errors.Is(err, ErrRunNotFound), errors.Is(err, ErrSubscriberNotFound):
			fail(http.StatusNotFound, "NOT_FOUND", err.Error())
		case errors.Is(err, ErrRunNotReady), errors.Is(err, ErrNoSuccessfulRun):
			fail(http.StatusConflict, "INVALID_STATE", err.Error())
		default:
			log.Printf("read UDR for run %d: %v", q.RunID, err)
			fail(http.StatusInternalServerError, "INTERNAL_ERROR", "could not read report")
		}
	})
	mux.HandleFunc("GET /api/v1/udr",
		func(w http.ResponseWriter, r *http.Request) {
			fail := func(status int, code, message string) {
				respond(w, status, map[string]string{
					"code":    code,
					"message": message,
				})
			}

			q, err := ParseQuery("", r.URL.RawQuery)
			if err != nil {
				fail(
					http.StatusBadRequest,
					"INVALID_REQUEST",
					err.Error(),
				)
				return
			}

			ctx, cancel := context.WithTimeout(
				r.Context(),
				15*time.Second,
			)
			defer cancel()

			report, err := MonthlyUDR(ctx, db, q)

			switch {
			case err == nil:
				respond(w, http.StatusOK, report)

			case errors.Is(err, ErrRunNotFound):
				fail(
					http.StatusNotFound,
					"NOT_FOUND",
					err.Error(),
				)

			case errors.Is(err, ErrRunNotReady),
				errors.Is(err, ErrNoSuccessfulRun):
				fail(
					http.StatusConflict,
					"INVALID_STATE",
					err.Error(),
				)

			default:
				log.Printf(
					"read monthly UDR for run %d: %v",
					q.RunID, err,
				)

				fail(
					http.StatusInternalServerError,
					"INTERNAL_ERROR",
					"could not read report",
				)
			}
		},
	)
	return mux
}
