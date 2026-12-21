package mediation

import (
	"os"
	"path/filepath"
	"testing"
)

func TestSubscriberDetails(t *testing.T) {
	const number = "79161234567"
	const base = "79161234567,250011234567890"
	const header = "msisdn,imsi,registration_date,profile\n"
	for _, tt := range []struct {
		name, data    string
		valid, legacy bool
	}{
		{"full", header + base + ",2024-02-29,private", true, false},
		{"short", "msisdn,imsi\n" + base, true, true},
		{"bad date", header + base + ",2025-02-29,private", false, false},
		{"bad profile", header + base + ",2024-02-29,unknown", false, false},
		{"missing column", header + base + ",2024-02-29", false, false},
		{"conflicting data", header + base + ",2024-01-01,private\n" + base + ",2024-01-01,roamer", false, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "subscribers.csv")
			if err := os.WriteFile(path, []byte(tt.data+"\n"), 0600); err != nil {
				t.Fatal(err)
			}
			subs, err := loadSubscribers(path)
			if (err == nil) != tt.valid {
				t.Fatalf("valid=%v, error=%v", tt.valid, err)
			}
			if err != nil {
				return
			}
			sub, ok := subs[number]
			if !ok || sub.Profile.Valid == tt.legacy || sub.RegistrationDate.Valid == tt.legacy {
				t.Fatalf("unexpected subscriber: %+v", sub)
			}
			if !tt.legacy && (sub.Profile.String != "private" || sub.RegistrationDate.Time.Format("2006-01-02") != "2024-02-29") {
				t.Fatalf("unexpected metadata: %+v", sub)
			}
		})
	}
}
