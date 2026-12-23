package postgres

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"

	"github.com/jackc/pgx/v5"
)

var ErrEmptyCatalog = errors.New("справочник абонентов пуст")

// SeedCatalog imports the existing six-column CSV only on an empty installation.
// A populated catalog is authoritative even when the file is absent or changed.
func (s *Store) SeedCatalog(ctx context.Context, path string) error {
	return pgx.BeginFunc(ctx, s.conn, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "LOCK TABLE cdr_subscribers IN SHARE ROW EXCLUSIVE MODE"); err != nil {
			return err
		}
		var populated bool
		if err := tx.QueryRow(ctx, "SELECT EXISTS (SELECT FROM cdr_subscribers)").Scan(&populated); err != nil || populated {
			return err
		}
		f, err := os.Open(path)
		if err != nil {
			return err
		}
		defer f.Close()
		_, err = tx.Conn().PgConn().CopyFrom(ctx, f, `COPY cdr_subscribers
            (msisdn,imsi,mcc,mnc,registration_date,profile) FROM STDIN WITH (FORMAT CSV, HEADER MATCH)`)
		return err
	})
}

func pinCatalog(ctx context.Context, tx pgx.Tx, runID int64) error {
	tag, err := tx.Exec(ctx, `INSERT INTO cdr_run_subscribers
        (run_id,msisdn,imsi,mcc,mnc,registration_date,profile)
        SELECT $1,msisdn,imsi,mcc,mnc,registration_date,profile FROM cdr_subscribers`, runID)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return ErrEmptyCatalog
	}
	return nil
}

// The sorted CSV stream also gives the manifest a reproducible digest without
// creating another directory file or editing the manifest format.
func (b ServiceRuns) snapshot(ctx context.Context, runID int64) (*bytes.Buffer, error) {
	s, err := Open(ctx, b.DatabaseURL)
	if err != nil {
		return nil, err
	}
	defer s.Close(context.Background())
	var data bytes.Buffer
	sql := fmt.Sprintf(`COPY (SELECT msisdn,imsi,mcc,mnc,
        to_char(registration_date,'YYYY-MM-DD') AS registration_date,profile
        FROM cdr_run_subscribers WHERE run_id=%d ORDER BY msisdn)
        TO STDOUT WITH (FORMAT CSV, HEADER)`, runID)
	tag, err := s.conn.PgConn().CopyTo(ctx, &data, sql)
	if err != nil {
		return nil, err
	}
	if tag.RowsAffected() == 0 {
		return nil, ErrEmptyCatalog
	}
	return &data, nil
}
