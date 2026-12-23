package reporting

import (
	"crypto/sha256"
	_ "embed"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"strconv"
	"time"
)

//go:embed events.sql
var eventsSQL string

type event struct {
	ID        string    `json:"record_id"`
	MSISDN    string    `json:"msisdn"`
	Type      string    `json:"type"`
	Direction string    `json:"direction"`
	Start     time.Time `json:"start_time"`
	Duration  int64     `json:"duration_sec"`
	Roaming   bool      `json:"roaming"`
	Cause     string    `json:"cause_for_term"`
}

type eventPage struct {
	RunID int64   `json:"run_id"`
	Items []event `json:"items"`
	Next  *string `json:"next_cursor"`
}

type eventPosition struct {
	Start *time.Time
	ID    string
}

// Bind a position to the run and normalized filters. Page size can change.
// This checksum detects damaged or reused cursors, it is not authorization.
func eventCursor(q Query, pos eventPosition) string {
	body, _ := json.Marshal(pos)
	filters, _ := json.Marshal(q)
	sum := sha256.Sum256(append(filters, body...))
	return base64.RawURLEncoding.EncodeToString(append(sum[:], body...))
}

func parseEvents(id int64, raw string) (Query, int, eventPosition, error) {
	q := Query{RunID: id}
	var pos eventPosition
	v, err := url.ParseQuery(raw)
	if err != nil {
		return q, 0, pos, errors.New("invalid query string")
	}
	for name, values := range v {
		switch name {
		case "msisdn", "from", "to", "type", "direction", "roaming", "limit", "cursor":
		default:
			return q, 0, pos, errors.New("unsupported parameter")
		}
		if len(values) != 1 || values[0] == "" {
			return q, 0, pos, errors.New(name + " must have one non-empty value")
		}
	}
	q.MSISDN, q.Service, q.Direction = v.Get("msisdn"), v.Get("type"), v.Get("direction")
	if q.MSISDN != "" && !numberPattern.MatchString(q.MSISDN) {
		return q, 0, pos, errors.New("invalid msisdn")
	}
	q, err = parseFilters(q, v)
	if err != nil {
		return q, 0, pos, err
	}
	limit := 100
	if v.Has("limit") {
		n, e := strconv.ParseUint(v.Get("limit"), 10, 16)
		if e != nil || n == 0 || n > 1000 {
			return q, 0, pos, errors.New("limit must be between 1 and 1000")
		}
		limit = int(n)
	}
	if token := v.Get("cursor"); token != "" {
		data, e := base64.RawURLEncoding.DecodeString(token)
		if e != nil || len(data) <= sha256.Size || json.Unmarshal(data[sha256.Size:], &pos) != nil ||
			pos.ID == "" || pos.Start == nil || token != eventCursor(q, pos) {
			return q, 0, pos, errors.New("invalid cursor for this run or filters")
		}
	}
	return q, limit, pos, nil
}

func (a pipelineAPI) events(w http.ResponseWriter, r *http.Request, id int64) {
	q, limit, pos, err := parseEvents(id, r.URL.RawQuery)
	if err != nil {
		apiError(w, 400, err.Error())
		return
	}
	ctx := r.Context()
	var ready bool
	err = a.db.QueryRow(ctx, `SELECT (SELECT count(*)=2 FROM cdr_run_stages s
        WHERE s.run_id=r.id AND s.stage IN ('generation','mediation') AND s.status='succeeded')
        FROM cdr_generation_runs r WHERE r.id=$1`, id).Scan(&ready)
	if err != nil {
		pipelineError(w, err)
		return
	}
	if !ready {
		apiError(w, 409, ErrRunNotReady.Error())
		return
	}
	rows, err := a.db.Query(ctx, eventsSQL, id, q.MSISDN, dbBound(q.Period.From), dbBound(q.Period.To),
		q.Service, q.Direction, q.Roaming, pos.Start, pos.ID, limit+1)
	if err != nil {
		pipelineError(w, err)
		return
	}
	defer rows.Close()
	page := eventPage{RunID: id, Items: make([]event, 0, limit)}
	for rows.Next() {
		var e event
		if err := rows.Scan(&e.ID, &e.MSISDN, &e.Type, &e.Direction, &e.Start, &e.Duration, &e.Roaming, &e.Cause); err != nil {
			pipelineError(w, err)
			return
		}
		if len(page.Items) == limit {
			last := page.Items[limit-1]
			token := eventCursor(q, eventPosition{Start: &last.Start, ID: last.ID})
			page.Next = &token
			break
		}
		e.Start = e.Start.UTC()
		page.Items = append(page.Items, e)
	}
	if err := rows.Err(); err != nil {
		pipelineError(w, err)
		return
	}
	respond(w, 200, page)
}
