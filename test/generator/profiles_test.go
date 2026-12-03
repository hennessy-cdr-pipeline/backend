package generator_test

import (
	"encoding/csv"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/hennessy-cdr-pipeline/backend/internal/generator"
)

func TestGeneratorUsesSubscriberProfileWeights(t *testing.T) {
	subscribers := []struct {
		profile    string
		voice, sms int
	}{
		{profile: "private", voice: 4, sms: 4},
		{profile: "business", voice: 8, sms: 5},
		{profile: "light_user", voice: 1, sms: 1},
		{profile: "roamer", voice: 3, sms: 2},
		{profile: "heavy_user", voice: 2, sms: 3},
		{profile: "business", voice: 8, sms: 5},
		{profile: "custom", voice: 4, sms: 4},
	}
	var registry strings.Builder
	registry.WriteString("msisdn,imsi,mcc,mnc,registration_date,profile\n")
	for i, s := range subscribers {
		fmt.Fprintf(&registry, "791612345%02d,2500112345678%02d,250,01,2024-03-12,%s\n", i, i, s.profile)
	}

	dir := t.TempDir()
	const voiceCount, smsCount = 3000, 2400
	cfg := generator.Config{
		SubscribersPath: filepath.Join(dir, "subscribers.csv"),
		OutputPath:      filepath.Join(dir, "cdr.csv"),
		Seed:            42,
		Clean:           true,
		VoiceCount:      voiceCount,
		SMSCount:        smsCount,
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
	if len(rows) != 1+voiceCount+smsCount {
		t.Fatalf("got %d CSV rows, want %d", len(rows), 1+voiceCount+smsCount)
	}

	voiceBySubscriber, smsBySubscriber := make(map[string]int), make(map[string]int)
	voiceTotal, smsTotal := 0, 0
	for _, row := range rows[1:] {
		const recordType, servedMSISDN = 1, 3
		switch row[recordType] {
		case "MOC", "MTC":
			voiceBySubscriber[row[servedMSISDN]]++
			voiceTotal++
		case "SMS_MO", "SMS_MT":
			smsBySubscriber[row[servedMSISDN]]++
			smsTotal++
		default:
			t.Fatalf("unexpected record type %q", row[recordType])
		}
	}
	if voiceTotal != voiceCount || smsTotal != smsCount {
		t.Fatalf("got %d calls and %d SMS, want %d and %d", voiceTotal, smsTotal, voiceCount, smsCount)
	}

	assertShare := func(profile, msisdn, stream string, count, total, weight, totalWeight int) {
		t.Helper()
		got, want := float64(count)/float64(total), float64(weight)/float64(totalWeight)
		const tolerance = 0.025
		if math.Abs(got-want) > tolerance {
			t.Errorf("%s (%s) %s share = %.1f%%, want %.1f%% ± %.1f percentage points", profile, msisdn, stream, 100*got, 100*want, 100*tolerance)
		}
	}
	voiceWeightTotal, smsWeightTotal := 0, 0
	for _, s := range subscribers {
		voiceWeightTotal += s.voice
		smsWeightTotal += s.sms
	}
	for i, s := range subscribers {
		msisdn := fmt.Sprintf("791612345%02d", i)
		assertShare(s.profile, msisdn, "voice", voiceBySubscriber[msisdn], voiceCount, s.voice, voiceWeightTotal)
		assertShare(s.profile, msisdn, "SMS", smsBySubscriber[msisdn], smsCount, s.sms, smsWeightTotal)
	}
}
