package generator_test

import (
	"encoding/csv"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/hennessy-cdr-pipeline/backend/internal/generator"
)

func TestGeneratorUsesSeasonalityInConfiguredPeriod(t *testing.T) {
	outputPath := filepath.Join(t.TempDir(), "cdr.csv")
	cmd := exec.Command("go", "run", "./cmd/generator",
		"-start-date", "2028-02-14", "-days", "30", "-count", "10000", "-seed", "42", "-clean", "-out", outputPath)
	cmd.Dir = filepath.Join("..", "..")
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("generator failed: %v\n%s", err, output)
	}

	file, err := os.Open(outputPath)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	rows, err := csv.NewReader(file).ReadAll()
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 10001 {
		t.Fatalf("got %d CSV rows, want 10001", len(rows))
	}
	ingestColumn := slices.Index(rows[0], "ingest_time")
	typeColumn := slices.Index(rows[0], "record_type")
	if ingestColumn < 0 || typeColumn < 0 {
		t.Fatal("CSV header is missing ingest_time or record_type")
	}

	type hourlyCounts struct {
		weekday, weekend [24]int
	}
	var voice, sms hourlyCounts
	moscow := time.FixedZone("MSK", 3*60*60)
	start := time.Date(2028, time.February, 14, 0, 0, 0, 0, moscow)
	end := time.Date(2028, time.March, 15, 0, 0, 0, 0, moscow)
	var seenDays [30]bool
	for _, row := range rows[1:] {
		at := simulatedStartFromIngest(t, row[ingestColumn])
		if _, offset := at.Zone(); offset != 3*60*60 || at.Before(start) || !at.Before(end) {
			t.Fatalf("simulated start %s is outside [%s, %s) or has an unexpected offset", at, start, end)
		}
		seenDays[at.Sub(start)/(24*time.Hour)] = true

		counts := &voice
		switch row[typeColumn] {
		case "MOC", "MTC":
		case "SMS_MO", "SMS_MT":
			counts = &sms
		default:
			t.Fatalf("unexpected record type %q", row[typeColumn])
		}
		if at.Weekday() == time.Saturday || at.Weekday() == time.Sunday {
			counts.weekend[at.Hour()]++
		} else {
			counts.weekday[at.Hour()]++
		}
	}
	for i, seen := range seenDays {
		if !seen {
			t.Errorf("no events on %s", start.AddDate(0, 0, i).Format(time.DateOnly))
		}
	}

	sum := func(hours []int) int {
		total := 0
		for _, count := range hours {
			total += count
		}
		return total
	}
	for _, stream := range []struct {
		name string
		hourlyCounts
	}{{"voice", voice}, {"SMS", sms}} {
		t.Run(stream.name, func(t *testing.T) {
			morning := sum(stream.weekday[8:10])
			midday := sum(stream.weekday[12:14])
			evening := sum(stream.weekday[18:20])
			if morning <= midday || evening <= midday {
				t.Errorf("weekday morning (%d) and evening (%d) should exceed midday (%d)", morning, evening, midday)
			}
			weekendMorning, weekendMidday := sum(stream.weekend[8:10]), sum(stream.weekend[12:14])
			if weekendMidday <= weekendMorning {
				t.Errorf("weekend midday (%d) should exceed weekend morning (%d)", weekendMidday, weekendMorning)
			}
			weekdayAverage := float64(sum(stream.weekday[:])) / 22
			weekendAverage := float64(sum(stream.weekend[:])) / 8
			if weekendAverage >= weekdayAverage {
				t.Errorf("average weekend activity %.1f should be below weekday activity %.1f", weekendAverage, weekdayAverage)
			}
		})
	}
}

func TestGeneratorRejectsInvalidPeriod(t *testing.T) {
	for _, tc := range []struct {
		name, date string
		days       int
		wantError  string
	}{
		{"invalid date", "2026-02-29", 30, "некорректная дата начала"},
		{"date before RFC3339 range after skew", "0000-01-01", 30, "выходит за пределы формата RFC3339"},
		{"zero days", "2026-01-01", 0, "от 30 до 365 дней"},
		{"too short", "2026-01-01", 29, "от 30 до 365 дней"},
		{"too long", "2026-01-01", 366, "от 30 до 365 дней"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			out := filepath.Join(t.TempDir(), "cdr.csv")
			err := generator.GenerateCSV(generator.Config{
				Period:          &generator.Period{StartDate: tc.date, Days: tc.days},
				SubscribersPath: filepath.Join("..", "..", "data", "subscribers.csv"),
				OutputPath:      out,
			})
			if err == nil || !strings.Contains(err.Error(), tc.wantError) {
				t.Fatalf("error = %v, want it to contain %q", err, tc.wantError)
			}
			if _, err := os.Stat(out); !os.IsNotExist(err) {
				t.Fatalf("expected no output file, stat returned %v", err)
			}
		})
	}
}
