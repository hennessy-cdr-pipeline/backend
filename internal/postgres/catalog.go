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

// SeedCatalog runs once. Failed imports roll back the initialization marker.
// Deleting the last subscriber must not re-enable the CSV import.
func (s *Store) SeedCatalog(ctx context.Context, path string) error {
	return pgx.BeginFunc(ctx, s.conn, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "LOCK TABLE cdr_subscribers IN SHARE ROW EXCLUSIVE MODE"); err != nil {
			return err
		}
		tag, err := tx.Exec(ctx, "INSERT INTO cdr_catalog_initialized VALUES (true) ON CONFLICT DO NOTHING")
		if err != nil || tag.RowsAffected() == 0 {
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
	// Wait for pending catalog writes before taking the version. The lock
	// lasts only until run registration commits, not throughout generation.
	if _, err := tx.Exec(ctx, "LOCK TABLE cdr_subscribers IN SHARE MODE"); err != nil {
		return err
	}
	tag, err := tx.Exec(ctx, `UPDATE cdr_generation_runs
        SET catalog_version = nextval('cdr_catalog_version_seq')
        WHERE id=$1 AND EXISTS (SELECT FROM cdr_subscribers)`, runID)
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
        FROM cdr_subscribers_for_run(%d) ORDER BY msisdn)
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
