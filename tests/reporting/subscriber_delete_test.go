package reporting_test

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/hennessy-cdr-pipeline/backend/internal/generator"
	"github.com/hennessy-cdr-pipeline/backend/internal/mediation"
	"github.com/hennessy-cdr-pipeline/backend/internal/postgres"
	"github.com/hennessy-cdr-pipeline/backend/internal/reporting"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Use a private catalog so tests can reach the last subscriber without
// touching other tests' subscribers, including in parallel CI packages.
func privateCatalog(t *testing.T) (string, *pgxpool.Pool) {
	t.Helper()
	dsn := os.Getenv("CDR_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("CDR_TEST_DATABASE_URL is unset")
	}
	ctx := t.Context()
	admin, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { admin.Close(context.Background()) })
	schema := fmt.Sprintf("subscriber_test_%d", time.Now().UnixNano())
	if _, err := admin.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if _, err := admin.Exec(context.Background(), "DROP SCHEMA "+schema+" CASCADE"); err != nil {
			t.Error(err)
		}
	})
	if strings.HasPrefix(dsn, "postgres://") || strings.HasPrefix(dsn, "postgresql://") {
		u, err := url.Parse(dsn)
		if err != nil {
			t.Fatal(err)
		}
		q := u.Query()
		q.Set("search_path", schema)
		u.RawQuery = q.Encode()
		dsn = u.String()
	} else {
		dsn += " search_path=" + schema
	}
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	paths, err := filepath.Glob("../../db/init/*.sql")
	if err != nil || len(paths) == 0 {
		t.Fatal("migrations unavailable", err)
	}
	for _, path := range paths {
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := pool.Exec(ctx, string(data)); err != nil {
			t.Fatal(path, err)
		}
	}
	return dsn, pool
}

func removeSubscriber(h http.Handler, number string) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest("DELETE", "/api/v1/subscribers/"+number, nil))
	return w
}

func TestDeleteLastSubscriberConcurrent(t *testing.T) {
	dsn, pool := privateCatalog(t)
	h := reporting.Handler(pool)
	const path = "/api/v1/subscribers"
	for _, suffix := range []string{"bad", "89161234567", "79161234567?scope=latest"} {
		pipelineRequest(t, h, "DELETE", path+"/"+suffix, "", 400)
	}
	pipelineRequest(t, h, "DELETE", path+"/79161234567", "", 404)
	numbers := []string{"79161234567", "79161234568"}
	for _, n := range numbers {
		pipelineRequest(t, h, "POST", path, fmt.Sprintf(`{"msisdn":%q}`, n), 201)
	}
	start := make(chan struct{})
	results := make(chan int, 2)
	for _, n := range numbers {
		go func() {
			<-start
			results <- removeSubscriber(h, n).Code
		}()
	}
	close(start)
	codes := map[int]int{}
	for range numbers {
		codes[<-results]++
	}
	if codes[204] != 2 {
		t.Fatal("concurrent delete", codes)
	}
	var live, history int
	err := pool.QueryRow(t.Context(), `SELECT (SELECT count(*) FROM cdr_subscribers),
	    (SELECT count(*) FROM cdr_subscriber_history)`).Scan(&live, &history)
	if err != nil || live != 0 || history != 0 {
		t.Fatal("catalog after concurrent deletes", live, history, err)
	}
	ctx := t.Context()
	store, err := postgres.Open(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close(context.Background())
	if err := store.SeedCatalog(ctx, "../../data/subscribers.csv"); err != nil {
		t.Fatal(err)
	}
	service := postgres.ServiceRuns{DatabaseURL: dsn}
	cfg := generator.Config{UseCatalog: true, VoiceCount: 1}
	if _, _, err := service.Start(ctx, "empty", cfg); !errors.Is(err, postgres.ErrEmptyCatalog) {
		t.Fatal("empty catalog accepted after restart", err)
	}
	var runs int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM cdr_generation_runs").Scan(&runs); err != nil || runs != 0 {
		t.Fatal("failed start left a run", runs, err)
	}
	pipelineRequest(t, h, "POST", path, "{}", 201)
	if _, _, err := service.Start(ctx, "empty", cfg); err != nil {
		t.Fatal("start after adding a subscriber", err)
	}
}

func TestDeletedSubscriberRunIsolation(t *testing.T) {
	dsn, pool := privateCatalog(t)
	ctx := t.Context()
	h := reporting.Handler(pool)
	const path = "/api/v1/subscribers"
	const number = "79161234567"
	const address = path + "/" + number
	get := func(path string, want int) string {
		t.Helper()
		return string(pipelineRequest(t, h, "GET", path, "", want))
	}
	old := string(pipelineRequest(t, h, "POST", path, `{"msisdn":"79161234567","imsi":"123","profile":"business"}`, 201))
	pipelineRequest(t, h, "POST", path, `{"msisdn":"79161234568","imsi":"456"}`, 201)
	service := postgres.ServiceRuns{DatabaseURL: dsn}
	worker := mediation.Importer{Input: t.TempDir(), Output: t.TempDir(), Subscribers: "missing.csv"}
	cfg := generator.Config{Seed: 42, Clean: true, VoiceCount: 50, UseCatalog: true, Period: &generator.Period{StartDate: "2026-04-01", Days: 30}}
	start := func(key string) int64 {
		t.Helper()
		id, attempt, err := service.Start(ctx, key, cfg)
		if err != nil || attempt != 1 {
			t.Fatal("start", key, err)
		}
		return id
	}
	finish := func(id int64) {
		t.Helper()
		cfg.OutputDir = filepath.Join(worker.Input, fmt.Sprintf("run-%d", id))
		if err := service.Execute(ctx, id, 1, cfg); err != nil {
			t.Fatal(err)
		}
		if err := worker.Scan(ctx, dsn); err != nil {
			t.Fatal(err)
		}
	}
	first := start("first")
	same := start("same")
	if w := removeSubscriber(h, number+"?scope=catalog"); w.Code != 204 || w.Body.Len() != 0 {
		t.Fatal("delete", w.Code, w.Body.String())
	}
	get(address+"?scope=catalog", 404)
	pipelineRequest(t, h, "DELETE", address, "", 404)
	next := start("next")
	if w := removeSubscriber(h, "79161234568"); w.Code != 204 {
		t.Fatal("deleting last subscriber", w.Code)
	}
	finish(first)
	if get(address+"?scope=latest", 200) != old {
		t.Fatal("old subscriber missing from successful run")
	}
	report := fmt.Sprintf("/api/v1/udr/%s?run_id=%d", number, first)
	monthly := fmt.Sprintf("/api/v1/udr?month=2026-04&run_id=%d", first)
	one, all := get(report, 200), get(monthly, 200)
	if !strings.Contains(all, number) {
		t.Fatal("subscriber missing from monthly UDR")
	}
	pipelineRequest(t, h, "POST", path, `{"msisdn":"79161234567","imsi":"123","profile":"roamer"}`, 201)
	finish(same)
	finish(next)
	get(fmt.Sprintf("/api/v1/udr/%s?run_id=%d", number, next), 404)
	get(address+"?scope=latest", 404)
	if get(report, 200) != one || get(monthly, 200) != all {
		t.Fatal("historical report changed after subscriber reuse")
	}
	if !strings.Contains(get(address+"?scope=catalog", 200), "roamer") {
		t.Fatal("recreated subscriber not visible")
	}
	// Startup must not repopulate the legacy directory from clean CDRs.
	sql, err := os.ReadFile("../../db/init/007-run-subscribers.sql")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, string(sql)); err != nil {
		t.Fatal(err)
	}
	var ok bool
	err = pool.QueryRow(ctx, `SELECT NOT EXISTS(SELECT FROM cdr_run_subscribers)
	    AND (SELECT count(*) FROM cdr_subscriber_history)=2
	    AND EXISTS (SELECT FROM cdr_clean WHERE run_id=$1 AND served_msisdn=$2)
	    AND EXISTS (SELECT FROM cdr_subscribers_for_run($3) WHERE msisdn=$2 AND profile='business')
	    AND NOT EXISTS (SELECT FROM cdr_generated_records WHERE run_id=$4 AND served_msisdn=$2)`,
		first, number, same, next).Scan(&ok)
	if err != nil || !ok {
		t.Fatal("unexpected copies, history or participants", err)
	}
}
