package generator_test

import (
	"encoding/csv"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/hennessy-cdr-pipeline/backend/internal/generator"
)

func TestGeneratorPlansRoamingTrips(t *testing.T) {
	const days = 30
	start := time.Date(2028, time.February, 14, 0, 0, 0, 0, time.FixedZone("MSK", 3*60*60))
	for _, tc := range []struct {
		name                            string
		subscribers, roamers, travelers int
		travelersWithRoamerProfile      int
	}{
		{"default roster", 10, 2, 2, 2},
		{"below minimum", 11, 1, 2, 1},
		{"no roaming profiles", 10, 0, 1, 0},
		{"above maximum", 10, 6, 2, 2},
		{"smallest possible roster", 5, 1, 1, 1},
		{"too few subscribers", 4, 4, 0, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			type activity struct {
				profile string
				flags   [days]string
			}
			bySubscriber := make(map[string]*activity, tc.subscribers)
			var registry strings.Builder
			registry.WriteString("msisdn,imsi,mcc,mnc,registration_date,profile\n")
			for i := range tc.subscribers {
				profile := "private"
				if i < tc.roamers {
					profile = "roamer"
				}
				msisdn := fmt.Sprintf("791600000%02d", i)
				bySubscriber[msisdn] = &activity{profile: profile}
				fmt.Fprintf(&registry, "%s,2620112345678%02d,262,01,2024-03-12,%s\n", msisdn, i, profile)
			}

			dir := t.TempDir()
			cfg := generator.Config{
				OutputPath:      filepath.Join(dir, "cdr.csv"),
				SubscribersPath: filepath.Join(dir, "subscribers.csv"),
				Seed:            42,
				VoiceCount:      3000,
				SMSCount:        3000,
				Period:          &generator.Period{StartDate: start.Format(time.DateOnly), Days: days},
			}
			if err := os.WriteFile(cfg.SubscribersPath, []byte(registry.String()), 0o644); err != nil {
				t.Fatal(err)
			}
			if err := generator.GenerateCSV(cfg); err != nil {
				t.Fatal(err)
			}

			file, err := os.Open(cfg.OutputPath)
			if err != nil {
				t.Fatal(err)
			}
			defer file.Close()
			rows, err := csv.NewReader(file).ReadAll()
			if err != nil {
				t.Fatal(err)
			}
			if len(rows) != 1+cfg.VoiceCount+cfg.SMSCount {
				t.Fatalf("got %d CSV rows, want %d", len(rows), 1+cfg.VoiceCount+cfg.SMSCount)
			}
			columns := make(map[string]int, len(rows[0]))
			for i, name := range rows[0] {
				columns[name] = i
			}
			for _, name := range []string{"served_msisdn", "start_time", "roaming_flag", "mcc", "mnc", "partner_plmn"} {
				if _, ok := columns[name]; !ok {
					t.Fatalf("CSV header is missing %q", name)
				}
			}
			end := start.AddDate(0, 0, days)
			for _, row := range rows[1:] {
				msisdn := row[columns["served_msisdn"]]
				subscriber := bySubscriber[msisdn]
				if subscriber == nil {
					t.Fatalf("unexpected subscriber %s", msisdn)
				}
				at, err := time.Parse(time.RFC3339, row[columns["start_time"]])
				if err != nil || at.Before(start) || !at.Before(end) {
					t.Fatalf("invalid start_time %q for period [%s, %s)", row[columns["start_time"]], start, end)
				}
				day := at.Sub(start) / (24 * time.Hour)
				flag := row[columns["roaming_flag"]]
				if previous := subscriber.flags[day]; previous != "" && previous != flag {
					t.Fatalf("subscriber %s has mixed roaming flags on %s", msisdn, at.Format(time.DateOnly))
				}
				subscriber.flags[day] = flag

				wantMNC, wantPartner := "01", ""
				switch flag {
				case "true":
					wantMNC, wantPartner = "02", "26202"
				case "false":
				default:
					t.Fatalf("invalid roaming_flag %q", flag)
				}
				if mcc, mnc, partner := row[columns["mcc"]], row[columns["mnc"]], row[columns["partner_plmn"]]; mcc != "262" || mnc != wantMNC || partner != wantPartner {
					t.Fatalf("roaming=%s has MCC/MNC %s/%s and partner %q, want 262/%s and %q", flag, mcc, mnc, partner, wantMNC, wantPartner)
				}
			}

			travelers, preferred := 0, 0
			for msisdn, subscriber := range bySubscriber {
				roamingDays, lastRoamingDay := 0, -1
				for day, flag := range subscriber.flags {
					if flag == "" {
						t.Fatalf("test sample has no records for %s on day %d", msisdn, day+1)
					}
					if flag == "true" {
						if lastRoamingDay >= 0 && day != lastRoamingDay+1 {
							t.Errorf("subscriber %s has non-consecutive roaming days", msisdn)
						}
						roamingDays++
						lastRoamingDay = day
					}
				}
				if roamingDays == 0 {
					continue
				}
				if roamingDays < 3 || roamingDays > 14 {
					t.Errorf("subscriber %s has %d roaming days, want 3 to 14", msisdn, roamingDays)
				}
				travelers++
				if subscriber.profile == "roamer" {
					preferred++
				}
			}
			if travelers != tc.travelers || preferred != tc.travelersWithRoamerProfile {
				t.Errorf("got %d travelers (%d with roamer profile), want %d (%d with roamer profile)",
					travelers, preferred, tc.travelers, tc.travelersWithRoamerProfile)
			}
		})
	}
}
