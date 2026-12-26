package generator

import "testing"

func TestCounterpartyNumberAfterTenMillion(t *testing.T) {
	served := subscriber{msisdn: "79161234567"}
	for _, tt := range []struct {
		sequence int
		want     string
	}{
		{1, "79000000001"},
		{9_999_999, "79009999999"},
		{10_000_000, "79010000000"},
		{10_000_001, "79010000001"},
		{30_000_000, "79030000000"},
		{999_999_999, "79999999999"},
		{1_000_000_000, "70000000000"},
	} {
		for _, kind := range []string{"MOC", "MTC", "SMS_MO", "SMS_MT"} {
			calling, called := fieldCallingNumber(kind, served, tt.sequence), fieldCalledNumber(kind, served, tt.sequence)
			wantCalling, wantCalled := served.msisdn, tt.want
			if kind == "MTC" || kind == "SMS_MT" {
				wantCalling, wantCalled = tt.want, served.msisdn
			}
			if calling != wantCalling || called != wantCalled {
				t.Errorf("%s at %d: calling=%q called=%q, want %q and %q", kind, tt.sequence, calling, called, wantCalling, wantCalled)
			}
		}
	}
}
