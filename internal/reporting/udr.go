// Package reporting reads logical CDR events from PostgreSQL.
package reporting

import (
	"context"
	_ "embed"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type Period struct {
	From *time.Time `json:"from"`
	To   *time.Time `json:"to"`
}

type PLMN struct {
	MCC string `json:"mcc"`
	MNC string `json:"mnc"`
}

type Calls struct {
	Events      int64 `json:"events"`
	DurationSec int64 `json:"duration_sec"`
}

type Voice struct {
	Incoming       Calls `json:"incoming"`
	Outgoing       Calls `json:"outgoing"`
	FailedAttempts int64 `json:"failed_attempts"`
}

type SMS struct {
	Incoming int64 `json:"incoming"`
	Outgoing int64 `json:"outgoing"`
}

type Roaming struct {
	Calls
	PartnerPLMNs []string `json:"partner_plmns"`
}

type UDR struct {
	MSISDN               string  `json:"msisdn"`
	Period               Period  `json:"period"`
	HomePLMN             PLMN    `json:"home_plmn"`
	Voice                Voice   `json:"voice"`
	SMS                  SMS     `json:"sms"`
	Roaming              Roaming `json:"roaming"`
	SourceRecordCount    int64   `json:"source_record_count"`
	DuplicatesSkipped    int64   `json:"duplicates_skipped"`
	PartialRecordsMerged int64   `json:"partial_records_merged"`
	PartialsIncomplete   bool    `json:"partials_incomplete"`
	LateRecordsIncluded  int64   `json:"late_records_included"`
}

type Query struct {
	RunID     int64 // Zero selects the highest run ID with both stages succeeded.
	MSISDN    string
	Period    Period
	Service   string
	Direction string
	Roaming   *bool
}

var (
	ErrRunNotFound        = errors.New("run not found")
	ErrSubscriberNotFound = errors.New("subscriber not found in run")
	ErrRunNotReady        = errors.New("run has not succeeded")
	ErrNoSuccessfulRun    = errors.New("no run has completed generation and mediation successfully")
)

//go:embed subscriber.sql
var subscriberSQL string

// PostgreSQL stores microseconds. Round both half-open bounds up to retain
// precisely those representable timestamps that are inside [from, to).
func dbBound(t *time.Time) *time.Time {
	if t == nil || t.Nanosecond()%1000 == 0 {
		return t
	}
	next := t.Truncate(time.Microsecond).Add(time.Microsecond)
	return &next
}

// SubscriberUDR reads status, home network, counters and audit in one snapshot.
func SubscriberUDR(ctx context.Context, db *pgxpool.Pool, q Query) (UDR, error) {
	u := UDR{MSISDN: q.MSISDN, Period: q.Period}
	var ready bool
	err := db.QueryRow(ctx, subscriberSQL, q.RunID, q.MSISDN,
		dbBound(q.Period.From), dbBound(q.Period.To), q.Service, q.Direction, q.Roaming).Scan(
		&ready, &u.HomePLMN.MCC, &u.HomePLMN.MNC,
		&u.Voice.Incoming.Events, &u.Voice.Incoming.DurationSec,
		&u.Voice.Outgoing.Events, &u.Voice.Outgoing.DurationSec, &u.Voice.FailedAttempts,
		&u.SMS.Incoming, &u.SMS.Outgoing,
		&u.Roaming.Events, &u.Roaming.DurationSec, &u.Roaming.PartnerPLMNs,
		&u.SourceRecordCount, &u.DuplicatesSkipped, &u.PartialRecordsMerged,
		&u.PartialsIncomplete, &u.LateRecordsIncluded)
	switch {
	case errors.Is(err, pgx.ErrNoRows) && q.RunID == 0:
		return UDR{}, ErrNoSuccessfulRun
	case errors.Is(err, pgx.ErrNoRows):
		return UDR{}, ErrRunNotFound
	case err != nil:
		return UDR{}, err
	case !ready:
		return UDR{}, ErrRunNotReady
	case u.HomePLMN.MCC == "":
		return UDR{}, ErrSubscriberNotFound
	}
	return u, nil
}
