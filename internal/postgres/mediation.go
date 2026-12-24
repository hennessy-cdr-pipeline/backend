package postgres

import (
    "context"
    "errors"

    "github.com/jackc/pgx/v5"
    "github.com/jackc/pgx/v5/pgtype"
)

func (s *Store) ReadyRuns(ctx context.Context) ([]int64, error) {
	rows, err := s.conn.Query(ctx, `SELECT g.run_id FROM cdr_run_stages g
        JOIN cdr_run_stages m USING (run_id)
        WHERE g.stage='generation' AND g.status='succeeded'
        AND m.stage='mediation' AND m.status IN ('pending','running')
        ORDER BY g.run_id`)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[int64])
}

// ClaimMediation holds a session lock until the scan closes its dedicated
// connection. A new worker can recover running stages after a crash.
func (s *Store) ClaimMediation(ctx context.Context, id int64) (attempt int, generation StageResult, err error) {
	var locked bool
	err = s.conn.QueryRow(ctx, "SELECT pg_try_advisory_lock($1::bigint)", -id).Scan(&locked)
	if err != nil || !locked {
		return
	}
	err = s.conn.QueryRow(ctx, `UPDATE cdr_run_stages m SET status='running', attempt=m.attempt+1,
        records_count=0,files_count=0,last_error='',updated_at=now()
        FROM cdr_run_stages g WHERE m.run_id=$1 AND m.stage='mediation'
        AND m.status IN ('pending','running')
        AND g.run_id=m.run_id AND g.stage='generation' AND g.status='succeeded'
        RETURNING m.attempt,g.records_count,g.files_count`, id).Scan(&attempt, &generation.RecordsCount, &generation.FilesCount)
	if errors.Is(err, pgx.ErrNoRows) {
		err = nil
	}
	return
}

// Subscriber is the reference data needed for validation and UDR.
type Subscriber struct {
	IMSI, MCC, MNC   string
	RegistrationDate pgtype.Date
	Profile          pgtype.Text
}

// Every attempt reads the same version. Only unversioned imports may
// load their external CSV directory when no rows are available.
func (a MediationAttempt) RunSubscribers(ctx context.Context, load func() (map[string]Subscriber, error)) (map[string]Subscriber, error) {
	rows, err := a.conn.Query(ctx, `SELECT msisdn, imsi, mcc, mnc, registration_date, profile
		FROM cdr_subscribers_for_run($1)`, a.RunID)
	if err != nil {
		return nil, err
	}
	subs := make(map[string]Subscriber)
	defer rows.Close()
	for rows.Next() {
		var number string
		var sub Subscriber
		if err := rows.Scan(&number, &sub.IMSI, &sub.MCC, &sub.MNC, &sub.RegistrationDate, &sub.Profile); err != nil {
			return nil, err
		}
		subs[number] = sub
	}
	if err := rows.Err(); err != nil || len(subs) > 0 {
		return subs, err
	}
	var versioned bool
	if err := a.conn.QueryRow(ctx, "SELECT catalog_version IS NOT NULL FROM cdr_generation_runs WHERE id=$1", a.RunID).Scan(&versioned); err != nil {
		return nil, err
	}
	if versioned {
		return nil, ErrEmptyCatalog
	}
	subs, err = load()
	if err != nil {
		return nil, err
	}
	values := make([][]any, 0, len(subs))
	for number, sub := range subs {
		values = append(values, []any{a.RunID, number, sub.IMSI, sub.MCC, sub.MNC, sub.RegistrationDate, sub.Profile})
	}
	_, err = a.conn.CopyFrom(ctx, pgx.Identifier{"cdr_run_subscribers"},
		[]string{"run_id", "msisdn", "imsi", "mcc", "mnc", "registration_date", "profile"}, pgx.CopyFromRows(values))
	return subs, err
}
