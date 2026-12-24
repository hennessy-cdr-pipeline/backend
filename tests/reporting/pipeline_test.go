package reporting_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/hennessy-cdr-pipeline/backend/internal/generator"
	gensvc "github.com/hennessy-cdr-pipeline/backend/internal/generator/service"
	medsvc "github.com/hennessy-cdr-pipeline/backend/internal/mediation/service"
	"github.com/hennessy-cdr-pipeline/backend/internal/postgres"
	"github.com/hennessy-cdr-pipeline/backend/internal/reporting"
	gen "github.com/hennessy-cdr-pipeline/backend/proto/generator/v1"
	med "github.com/hennessy-cdr-pipeline/backend/proto/mediation/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
)

func pipelineRequest(t *testing.T, h http.Handler, method, path, body string, want int) []byte {
	t.Helper()
	r := httptest.NewRequest(method, path, strings.NewReader(body))
	r.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != want || !json.Valid(w.Body.Bytes()) || w.Header().Get("Content-Type") != "application/json" {
		t.Fatalf("%s %s: got %d %s, want %d JSON", method, path, w.Code, w.Body.String(), want)
	}
	return w.Body.Bytes()
}

func TestPipelineSubscribers(t *testing.T) {
	f := setupReports(t)
	h := reporting.Handler(f.pool)
	const path = "/api/v1/subscribers"
	const number = "79161234567"
	get := func(suffix string, status int) []byte {
		t.Helper()
		return pipelineRequest(t, h, "GET", path+suffix, "", status)
	}
	scan := func() {
		t.Helper()
		if err := f.importer.Scan(f.ctx, f.url); err != nil {
			t.Fatal(err)
		}
	}
	get("/bad", 400)
	get("", 409)
	get("/"+number, 409)

	f.importer.Subscribers = filepath.Join("..", "..", "data", "subscribers.csv")
	first := f.createRun(t, "partial.csv")
	scan()
	var list struct{ Items []map[string]string }
	if err := json.Unmarshal(get("", 200), &list); err != nil || len(list.Items) != 10 {
		t.Fatalf("subscriber list: %v, %v", list, err)
	}
	for i, item := range list.Items {
		if i > 0 && list.Items[i-1]["msisdn"] >= item["msisdn"] {
			t.Fatal("expected ascending msisdn order")
		}
		var single map[string]string
		if err := json.Unmarshal(get("/"+item["msisdn"], 200), &single); err != nil {
			t.Fatal(err)
		}
		for _, k := range []string{"msisdn", "imsi", "mcc", "mnc", "registration_date", "profile"} {
			if single[k] == "" || single[k] != item[k] {
				t.Fatalf("field %s: %v vs %v", k, item, single)
			}
		}
	}
	get("/79999999999", 404)

	// A pending run cannot replace the last successful directory.
	before := get("/"+number, 200)
	f.createRun(t, "partial.csv")
	if string(get("/"+number, 200)) != string(before) {
		t.Fatal("pending run changed the directory")
	}
	csvPath := filepath.Join(t.TempDir(), "directory.csv")
	const directory = "msisdn,imsi,mcc,mnc,registration_date,profile\n" +
		"79161234567,250011234567890,250,01,2024-02-29,roamer\n"
	if err := os.WriteFile(csvPath, []byte(directory), 0600); err != nil {
		t.Fatal(err)
	}
	f.importer.Subscribers = csvPath
	scan()
	if err := os.Remove(csvPath); err != nil {
		t.Fatal(err)
	}
	var current map[string]string
	if err := json.Unmarshal(get("/"+number, 200), &current); err != nil ||
		current["registration_date"] != "2024-02-29" || current["profile"] != "roamer" {
		t.Fatalf("expected the new database snapshot, got %v (%v)", current, err)
	}
	get("/79161234568", 404)
	if err := json.Unmarshal(get("", 200), &list); err != nil || len(list.Items) != 1 {
		t.Fatalf("expected one subscriber, got %v (%v)", list, err)
	}

	saved := postgres.MediationAttempt{Store: f.db, RunID: first}
	subs, err := saved.RunSubscribers(f.ctx, func() (map[string]postgres.Subscriber, error) {
		return nil, fmt.Errorf("unexpected CSV reload")
	})
	if err != nil {
		t.Fatal(err)
	}
	old := subs[number]
	if !old.RegistrationDate.Valid || old.RegistrationDate.Time.Format(time.DateOnly) != "2024-03-12" ||
		!old.Profile.Valid || old.Profile.String != "private" {
		t.Fatalf("old directory changed: %+v", old)
	}
}

func TestPipelineSubscribersLegacy(t *testing.T) {
	f := setupReports(t)
	f.createRun(t, "partial.csv")
	if err := f.importer.Scan(f.ctx, f.url); err != nil {
		t.Fatal(err)
	}
	h := reporting.Handler(f.pool)
	pipelineRequest(t, h, "GET", "/api/v1/subscribers", "", 409)
	pipelineRequest(t, h, "GET", "/api/v1/subscribers/79161234567", "", 409)
	pipelineRequest(t, h, "GET", "/api/v1/udr/79161234567", "", 200)
}

func TestPipelineInvalidRuns(t *testing.T) {
	h := reporting.Handler(nil)
	for _, body := range []string{
		`{}`, `null`, `{"config":{}}`, `{} {}`,
		`{"config":{"start_date":"2026-02-29","voice_count":2,"sms_count":1}}`,
		`{"config":{"start_date":"2026-01-01","voice_count":-2,"sms_count":1}}`,
		`{"config":{"start_date":"2026-01-01","voice_count":2}}`,
		`{"config":{"start_date":"2026-01-01","voice_count":2,"sms_count":0,"days":1}}`,
	} {
		pipelineRequest(t, h, "POST", "/api/v1/runs", body, 400)
	}
	pipelineRequest(t, h, "GET", "/api/v1/runs/0", "", 400)
	pipelineRequest(t, h, "GET", "/api/v1/runs/bad/manifest", "", 400)
	pipelineRequest(t, h, "POST", "/api/v1/runs/1/retry", `{"stage":"bad"}`, 400)
}

// Make the first cancellation deterministic, then use the real generator on retry.
type pausedFirstRun struct{ postgres.ServiceRuns }

func (b pausedFirstRun) Execute(ctx context.Context, id int64, attempt int, cfg generator.Config) error {
	if attempt == 1 {
		<-ctx.Done()
	}
	return b.ServiceRuns.Execute(ctx, id, attempt, cfg)
}

func TestPipelineRunsPostgres(t *testing.T) {
	f := setupReports(t)
	ctx, cancel := context.WithCancel(f.ctx)
	dir := t.TempDir()
	// The catalog must work without the original subscriber CSV.
	g := gensvc.New(ctx, pausedFirstRun{postgres.ServiceRuns{DatabaseURL: f.url}}, dir, filepath.Join(dir, "missing.csv"))
	server := grpc.NewServer()
	gen.RegisterGeneratorServiceServer(server, g)
	med.RegisterMediationServiceServer(server, medsvc.New(postgres.MediationControl{DatabaseURL: f.url}))
	listener := bufconn.Listen(1 << 20)
	go server.Serve(listener)
	key := fmt.Sprintf("reporting-test-%d", f.seed)
	defer func() {
		cancel()
		server.Stop()
		g.Wait()
		cleanup, stop := context.WithTimeout(context.Background(), 5*time.Second)
		defer stop()
		if _, err := f.pool.Exec(cleanup, "DELETE FROM cdr_generation_runs WHERE request_id=$1", key); err != nil {
			t.Error(err)
		}
	}()
	conn, err := grpc.NewClient("passthrough:///pipeline",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return listener.DialContext(ctx)
		}))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	h := reporting.HandlerWithPipeline(f.pool, reporting.Pipeline{
		Generator: gen.NewGeneratorServiceClient(conn), Mediation: med.NewMediationServiceClient(conn),
		OutputDir: dir,
	})
	const base = "/api/v1/runs"
	post := func(path, body string, want int) []byte {
		t.Helper()
		return pipelineRequest(t, h, "POST", path, body, want)
	}
	get := func(path string, want int) []byte {
		t.Helper()
		return pipelineRequest(t, h, "GET", path, "", want)
	}

	get(base+"/9223372036854775807", 404)
	body := fmt.Sprintf(`{"request_id":%q,"config":{"seed":%d,"start_date":"2026-04-01","days":30,"voice_count":5,"sms_count":2,"clean":false,
	"load_profile":{"monday":[{"from":"11:00","to":"24:00","increase_percent":20},{"from":"08:00","to":"11:00","increase_percent":0}],"sunday":[]},
	"defects":{"failed_attempts_percent":100,"duplicates_percent":100,"partial_records_percent":0,"late_records_percent":0}}}`, key, f.seed)
	var empty bool
	if err := f.pool.QueryRow(ctx, "SELECT NOT EXISTS(SELECT FROM cdr_subscribers)").Scan(&empty); err != nil {
		t.Fatal(err)
	}
	if empty {
		post(base, body, 409)
	}
	addSubscriber := func() string {
		t.Helper()
		var extra struct{ MSISDN string }
		if err := json.Unmarshal(post("/api/v1/subscribers", `{"profile":"roamer"}`, 201), &extra); err != nil || extra.MSISDN == "" {
			t.Fatal("create subscriber", err)
		}
		t.Cleanup(func() {
			if _, err := f.pool.Exec(context.Background(), "DELETE FROM cdr_subscribers WHERE msisdn=$1", extra.MSISDN); err != nil {
				t.Error(err)
			}
		})
		return extra.MSISDN
	}
	initial := addSubscriber()
	var created struct {
		ID     int64 `json:"run_id"`
		Status string
	}
	if err := json.Unmarshal(post(base, body, 202), &created); err != nil || created.ID <= 0 || created.Status != "running" {
		t.Fatalf("create: %+v, %v", created, err)
	}
	path := fmt.Sprintf("%s/%d", base, created.ID)
	get(path+"/manifest", 409)
	post(base, strings.Replace(body, `"sms_count":2`, `"sms_count":3`, 1), 409)
	post(base, strings.Replace(body, `"increase_percent":20`, `"increase_percent":25`, 1), 409)
	post(path+"/cancel", "", 202)
	g.Wait()

	// Adding a subscriber between attempts must not mutate the snapshot.
	addedLater := addSubscriber()
	post(path+"/retry", `{"stage":"generation"}`, 202)
	g.Wait()

	var restored bool
	err = f.pool.QueryRow(ctx, `SELECT
		(SELECT count(*) FROM cdr_generated_records WHERE run_id=$1)=14
		AND (SELECT count(*) FROM cdr_generated_records WHERE run_id=$1 AND cause_for_term='UNSUCCESSFUL_ATTEMPT')=10
		AND NOT EXISTS(SELECT FROM cdr_run_subscribers WHERE run_id=$1)
		AND EXISTS(SELECT FROM cdr_subscribers_for_run($1) WHERE msisdn=$3 AND profile='roamer')
		AND NOT EXISTS(SELECT FROM cdr_subscribers_for_run($1) WHERE msisdn=$2)`, created.ID, addedLater, initial).Scan(&restored)
	if err != nil || !restored {
		t.Fatalf("retry lost options or changed catalog: %v", err)
	}
	var manifest struct {
		Seed  int64
		Files []struct{ Records int }
	}
	if err := json.Unmarshal(get(path+"/manifest", 200), &manifest); err != nil || manifest.Seed != f.seed || len(manifest.Files) == 0 {
		t.Fatalf("manifest: %+v, %v", manifest, err)
	}
	var repeat struct {
		ID     int64 `json:"run_id"`
		Status string
	}
	if err := json.Unmarshal(post(base, body, 202), &repeat); err != nil || repeat.ID != created.ID || repeat.Status != "succeeded" {
		t.Fatalf("repeated request: %+v, %v", repeat, err)
	}
	post(path+"/retry", `{"stage":"generation"}`, 409)
	if attempt, _, err := f.db.ClaimMediation(ctx, created.ID); err != nil || attempt == 0 {
		t.Fatalf("claim mediation: %d %v", attempt, err)
	}
	post(path+"/cancel", "", 202)
	post(path+"/retry", `{"stage":"mediation"}`, 202)
	post(path+"/cancel", "", 409)
	var details struct {
		RequestID string `json:"request_id"`
		Config    struct {
			Voice   int                    `json:"voice_count"`
			SMS     int                    `json:"sms_count"`
			Start   string                 `json:"start_date"`
			Profile generator.LoadProfile  `json:"load_profile"`
			Defects generator.DefectConfig `json:"defects"`
		}
		Stages []struct {
			Stage, Status string
			Attempt       int
		}
	}
	if err := json.Unmarshal(get(path, 200), &details); err != nil || details.RequestID != key ||
		details.Config.Voice != 5 || details.Config.SMS != 2 || details.Config.Start != "2026-04-01" ||
		len(details.Stages) != 2 || details.Stages[0].Status != "succeeded" || details.Stages[0].Attempt != 2 ||
		details.Stages[1].Status != "pending" {
		t.Fatalf("details: %+v, %v", details, err)
	}
	if peaks := details.Config.Profile["monday"]; len(peaks) != 2 || peaks[0].IncreasePercent == nil || *peaks[0].IncreasePercent != 20 ||
		details.Config.Profile["sunday"] == nil || details.Config.Defects.LateRecords == nil || *details.Config.Defects.LateRecords != 0 {
		t.Fatalf("missing saved options: %+v", details.Config)
	}
	var list struct{ Items []json.RawMessage }
	if err := json.Unmarshal(get(base, 200), &list); err != nil || len(list.Items) != 1 {
		t.Fatalf("list: %s, %v", list.Items, err)
	}
}
