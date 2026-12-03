package generator_test

import (
	"encoding/csv"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"testing"

	"github.com/hennessy-cdr-pipeline/backend/internal/generator"
)

func TestGeneratorCallDurationDistribution(t *testing.T) {
	const voiceCount, smsCount = 20_000, 100
	cfg := generator.Config{
		OutputPath:      filepath.Join(t.TempDir(), "cdr.csv"),
		SubscribersPath: filepath.Join("..", "..", "data", "subscribers.csv"),
		Seed:            42,
		Clean:           true,
		VoiceCount:      voiceCount,
		SMSCount:        smsCount,
	}
	if err := generator.GenerateCSV(cfg); err != nil {
		t.Fatal(err)
	}
	file, err := os.Open(cfg.OutputPath)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	reader := csv.NewReader(file)
	header, err := reader.Read()
	if err != nil {
		t.Fatal(err)
	}
	typeColumn := slices.Index(header, "record_type")
	durationColumn := slices.Index(header, "duration_sec")
	if typeColumn < 0 || durationColumn < 0 {
		t.Fatal("CSV header is missing record_type or duration_sec")
	}

	durations := make([]int, 0, voiceCount)
	longCalls, messages := 0, 0
	for {
		row, err := reader.Read()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		duration, err := strconv.Atoi(row[durationColumn])
		if err != nil {
			t.Fatalf("invalid duration_sec %q: %v", row[durationColumn], err)
		}
		switch row[typeColumn] {
		case "MOC", "MTC":
			if duration < 1 || duration > 7200 {
				t.Fatalf("call duration %d is outside [1, 7200] seconds", duration)
			}
			durations = append(durations, duration)
			if duration >= 3600 {
				longCalls++
			}
		case "SMS_MO", "SMS_MT":
			messages++
			if duration != 0 {
				t.Fatalf("SMS duration = %d, want 0", duration)
			}
		default:
			t.Fatalf("unexpected record type %q", row[typeColumn])
		}
	}
	if len(durations) != voiceCount || messages != smsCount {
		t.Fatalf("got %d calls and %d SMS, want %d and %d", len(durations), messages, voiceCount, smsCount)
	}

	slices.Sort(durations)
	for _, tc := range []struct {
		percentile, minSeconds, maxSeconds int
	}{
		{10, 10, 25},
		{50, 60, 120},
		{90, 450, 650},
		{99, 1750, 2800},
	} {
		got := durations[len(durations)*tc.percentile/100-1]
		t.Logf("P%d = %d seconds", tc.percentile, got)
		if got < tc.minSeconds || got > tc.maxSeconds {
			t.Errorf("P%d = %d seconds, want [%d, %d]", tc.percentile, got, tc.minSeconds, tc.maxSeconds)
		}
	}
	t.Logf("%d calls lasted at least one hour", longCalls)
	if longCalls == 0 || longCalls > voiceCount/100 {
		t.Errorf("%d calls lasted at least one hour, want a positive count up to 1%%", longCalls)
	}
}
