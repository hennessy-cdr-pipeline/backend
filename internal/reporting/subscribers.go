package reporting

import (
	"context"
	"net/http"
	"time"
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
LEFT JOIN cdr_run_subscribers s ON s.run_id = r.id
    AND ($1::text = '' OR s.msisdn = $1)
ORDER BY s.msisdn`

func (a pipelineAPI) subscribers(w http.ResponseWriter, r *http.Request) {
	number := r.PathValue("msisdn")
	if number != "" && !numberPattern.MatchString(number) {
		apiError(w, 400, "invalid msisdn")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	rows, err := a.db.Query(ctx, subscriberDirectorySQL, number)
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
	case !foundRun:
		apiError(w, 409, ErrNoSuccessfulRun.Error())
	case number == "":
		respond(w, 200, map[string]any{"items": items})
	case len(items) == 0:
		apiError(w, 404, "subscriber not found")
	default:
		respond(w, 200, items[0])
	}
}
