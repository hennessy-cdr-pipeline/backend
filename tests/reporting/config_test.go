package reporting_test

import (
	"flag"
	"strings"
	"testing"

	"github.com/hennessy-cdr-pipeline/backend/internal/reporting"
)

func TestParseConfig(t *testing.T) {
	const db = "postgres://localhost/cdr_test"
	for _, tt := range []struct {
		name, listen, database string
		args                   []string
		wantAddr, wantErr      string
	}{
		{"environment", "localhost:8090", db, nil, "localhost:8090", ""},
		{"flag only", "", db, []string{"-listen", "localhost:8091"}, "localhost:8091", ""},
		{"flag overrides environment", "localhost:8090", db, []string{"-listen=:9000"}, ":9000", ""},
		{"missing address", "", db, nil, "", "CDR_REPORTING_LISTEN"},
		{"missing database", "localhost:8090", "", nil, "", "CDR_DATABASE_URL"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv("CDR_REPORTING_LISTEN", tt.listen)
			t.Setenv("CDR_DATABASE_URL", tt.database)
			cfg, err := reporting.ParseConfig(flag.NewFlagSet("reporting", flag.ContinueOnError), tt.args)
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("want error mentioning %s, got %v", tt.wantErr, err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if cfg.ListenAddr != tt.wantAddr || cfg.DatabaseURL != tt.database {
				t.Error("unexpected Reporting configuration")
			}
		})
	}
}
