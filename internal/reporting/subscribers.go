package reporting

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

type subscriber struct {
	MSISDN           string `json:"msisdn"`
	IMSI             string `json:"imsi"`
	MCC              string `json:"mcc"`
	MNC              string `json:"mnc"`
	RegistrationDate string `json:"registration_date"`
	Profile          string `json:"profile"`
}

// Select the run before filtering by number, as in the UDR queries.
const subscriberDirectorySQL = `
WITH latest AS (
    SELECT r.id
    FROM cdr_generation_runs r
    JOIN cdr_run_stages g ON g.run_id = r.id
        AND g.stage = 'generation' AND g.status = 'succeeded'
    JOIN cdr_run_stages m ON m.run_id = r.id
        AND m.stage = 'mediation' AND m.status = 'succeeded'
    ORDER BY r.id DESC
    LIMIT 1
)
SELECT coalesce(s.msisdn, ''), coalesce(s.imsi, ''),
       coalesce(s.mcc, ''), coalesce(s.mnc, ''),
       coalesce(to_char(s.registration_date, 'YYYY-MM-DD'), ''),
       coalesce(s.profile, '')
FROM latest r
LEFT JOIN cdr_subscribers_for_run(r.id) s ON ($1::text = '' OR s.msisdn = $1)
ORDER BY s.msisdn`

const catalogSQL = `
SELECT msisdn,imsi,mcc,mnc,to_char(registration_date,'YYYY-MM-DD'),profile
FROM cdr_subscribers WHERE $1::text='' OR msisdn=$1 ORDER BY msisdn`

func (a pipelineAPI) subscribers(w http.ResponseWriter, r *http.Request) {
	number := r.PathValue("msisdn")
	if number != "" && !numberPattern.MatchString(number) {
		apiError(w, 400, "invalid msisdn")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	v, err := url.ParseQuery(r.URL.RawQuery)
	scope := v.Get("scope")
	if err != nil || len(v) > 1 || len(v) == 1 && (len(v["scope"]) != 1 || (scope != "catalog" && scope != "latest")) {
		apiError(w, 400, "scope must be latest or catalog")
		return
	}
	query := subscriberDirectorySQL
	if scope == "catalog" {
		query = catalogSQL
	}
	rows, err := a.db.Query(ctx, query, number)
	if err != nil {
		pipelineError(w, err)
		return
	}
	defer rows.Close()

	foundRun := false
	items := make([]subscriber, 0)
	for rows.Next() {
		foundRun = true
		var s subscriber
		if err := rows.Scan(&s.MSISDN, &s.IMSI, &s.MCC, &s.MNC, &s.RegistrationDate, &s.Profile); err != nil {
			pipelineError(w, err)
			return
		}
		if s.MSISDN == "" {
			continue
		}
		if s.RegistrationDate == "" || s.Profile == "" {
			apiError(w, 409, "incomplete subscriber directory: import a new run with registration_date and profile")
			return
		}
		items = append(items, s)
	}
	if err := rows.Err(); err != nil {
		pipelineError(w, err)
		return
	}
	switch {
	case !foundRun && scope != "catalog":
		apiError(w, 409, ErrNoSuccessfulRun.Error())
	case number == "":
		respond(w, 200, map[string]any{"items": items})
	case len(items) == 0:
		apiError(w, 404, "subscriber not found")
	default:
		respond(w, 200, items[0])
	}
}

var (
	catalogNumber = regexp.MustCompile(`^7[0-9]{10}$`)
	mccPattern    = regexp.MustCompile(`^[0-9]{3}$`)
	mncPattern    = regexp.MustCompile(`^[0-9]{2,3}$`)
)

func newSubscriber(fields map[string]string) (subscriber, error) {
	s := subscriber{MCC: "250", MNC: "01", Profile: "private"}
	if fields == nil {
		return s, errors.New("expected a JSON object")
	}
	for key, v := range fields {
		if v == "" {
			return s, fmt.Errorf("%s cannot be null or empty", key)
		}
		switch key {
		case "msisdn":
			s.MSISDN = v
		case "imsi":
			s.IMSI = v
		case "mcc":
			s.MCC = v
		case "mnc":
			s.MNC = v
		case "registration_date":
			date, err := time.Parse(time.DateOnly, v)
			if err != nil || date.Year() < 1 {
				return s, errors.New("invalid registration_date")
			}
			s.RegistrationDate = v
		case "profile":
			s.Profile = v
		default:
			return s, fmt.Errorf("unknown subscriber field %q", key)
		}
	}
	if s.MSISDN != "" && !catalogNumber.MatchString(s.MSISDN) {
		return s, errors.New("msisdn must match 7XXXXXXXXXX")
	}
	if s.IMSI != "" && !numberPattern.MatchString(s.IMSI) {
		return s, errors.New("invalid imsi")
	}
	if !mccPattern.MatchString(s.MCC) || !mncPattern.MatchString(s.MNC) {
		return s, errors.New("invalid mcc or mnc")
	}
	switch s.Profile {
	case "private", "business", "roamer", "heavy_user", "light_user":
	default:
		return s, errors.New("invalid profile")
	}
	return s, nil
}

func (a pipelineAPI) createSubscriber(w http.ResponseWriter, r *http.Request) {
	var fields map[string]string
	if !decodeRequest(w, r, &fields) {
		return
	}
	s, err := newSubscriber(fields)
	if err != nil {
		apiError(w, 400, err.Error())
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	// Let PostgreSQL decide uniqueness atomically, including concurrent POSTs.
	// Retry a collision only when the conflicting value was generated here.
	for range 10 {
		if fields["msisdn"] == "" {
			s.MSISDN = fmt.Sprintf("7%010d", rand.Uint64N(10_000_000_000))
		}
		if fields["imsi"] == "" {
			prefix := s.MCC + s.MNC
			suffix := fmt.Sprintf("%010d", rand.Uint64N(10_000_000_000))
			s.IMSI = prefix + suffix[:15-len(prefix)]
		}
		err = a.db.QueryRow(ctx, `INSERT INTO cdr_subscribers
            (msisdn,imsi,mcc,mnc,registration_date,profile)
            VALUES ($1,$2,$3,$4,coalesce(nullif($5::text,'')::date,
                    (now() AT TIME ZONE 'Europe/Moscow')::date),$6)
            RETURNING to_char(registration_date,'YYYY-MM-DD')`,
			s.MSISDN, s.IMSI, s.MCC, s.MNC, s.RegistrationDate, s.Profile).Scan(&s.RegistrationDate)
		if err == nil {
			w.Header().Set("Location", "/api/v1/subscribers/"+s.MSISDN+"?scope=catalog")
			respond(w, http.StatusCreated, s)
			return
		}
		var pgErr *pgconn.PgError
		if !errors.As(err, &pgErr) || pgErr.Code != "23505" {
			pipelineError(w, err)
			return
		}
		field := "msisdn"
		if strings.Contains(pgErr.ConstraintName, "imsi") {
			field = "imsi"
		}
		if fields[field] != "" {
			apiError(w, 409, "subscriber with this "+field+" already exists")
			return
		}
	}
	apiError(w, 500, "could not allocate a unique subscriber")
}

func (a pipelineAPI) deleteSubscriber(w http.ResponseWriter, r *http.Request) {
	number := r.PathValue("msisdn")
	if !catalogNumber.MatchString(number) {
		apiError(w, 400, "msisdn must match 7XXXXXXXXXX")
		return
	}
	// The Location returned by POST includes scope=catalog. Never allow
	// a request addressing the historical directory to change the live one.
	params, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil || len(params) > 1 || len(params) == 1 && (len(params["scope"]) != 1 || params.Get("scope") != "catalog") {
		apiError(w, 400, "only the current catalog can be changed")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	var found bool
	err = pgx.BeginFunc(ctx, a.db, func(tx pgx.Tx) error {
		// Wait for any run registration before deciding whether history is needed.
		if _, err := tx.Exec(ctx, "LOCK TABLE cdr_subscribers IN SHARE ROW EXCLUSIVE MODE"); err != nil {
			return err
		}
		return tx.QueryRow(ctx, `WITH removed AS (
            DELETE FROM cdr_subscribers WHERE msisdn=$1 RETURNING *
        ), initialized AS (
            INSERT INTO cdr_catalog_initialized SELECT true FROM removed ON CONFLICT DO NOTHING
        ), archived AS (
            INSERT INTO cdr_subscriber_history
                (msisdn,imsi,mcc,mnc,registration_date,profile,added_version,removed_version)
            SELECT msisdn,imsi,mcc,mnc,registration_date,profile,added_version,nextval('cdr_catalog_version_seq')
            FROM removed
            WHERE EXISTS (SELECT FROM cdr_generation_runs WHERE catalog_version >= removed.added_version)
        )
        SELECT EXISTS (SELECT FROM removed)`, number).Scan(&found)
	})
	switch {
	case err != nil:
		pipelineError(w, err)
	case !found:
		apiError(w, 404, "subscriber not found")
	default:
		w.WriteHeader(http.StatusNoContent)
	}
}
