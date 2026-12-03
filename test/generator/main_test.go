package generator_test

import (
	"bytes"
	"encoding/csv"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"testing"
)

func TestGeneratorWritesValidRoamingCalls(t *testing.T) {
	_, sourceFile, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("could not locate test source file")
	}
	backendDir := filepath.Clean(filepath.Join(filepath.Dir(sourceFile), "../.."))
	dir := t.TempDir()
	outputPath := filepath.Join(dir, "cdr.csv")
	subscribersPath := filepath.Join(dir, "subscribers.csv")
	registry := "msisdn,imsi,mcc,mnc,registration_date,profile\n79161234570,250011234567893,250,01,2022-08-14,roamer\n"
	if err := os.WriteFile(subscribersPath, []byte(registry), 0o644); err != nil {
		t.Fatal(err)
	}

	cmd := exec.Command("go", "run", "./cmd/generator",
		"-count", "20",
		"-out", outputPath,
		"-subscribers", subscribersPath,
		"-seed", "42",
	)
	cmd.Dir = backendDir
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("generator failed: %v\n%s", err, output)
	}

	file, err := os.Open(outputPath)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()

	reader := csv.NewReader(file)
	rows, err := reader.ReadAll()
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 21 { // header + 20 records
		t.Fatalf("CSV has %d rows, want 21", len(rows))
	}
	columns := make(map[string]int, len(rows[0]))
	for i, name := range rows[0] {
		columns[name] = i
	}
	for _, name := range []string{"record_type", "served_msisdn", "calling_number", "called_number", "duration_sec", "mcc", "mnc", "partial_type", "sequence_number", "roaming_flag", "partner_plmn"} {
		if _, ok := columns[name]; !ok {
			t.Fatalf("CSV header is missing %q", name)
		}
	}

	roamingCalls := 0
	for _, row := range rows[1:] {
		value := func(name string) string { return row[columns[name]] }
		typ := value("record_type")
		if typ == "MOC" || typ == "SMS_MO" {
			if value("calling_number") != value("served_msisdn") {
				t.Errorf("%s calling_number does not match served_msisdn", typ)
			}
		} else if value("called_number") != value("served_msisdn") {
			t.Errorf("%s called_number does not match served_msisdn", typ)
		}
		duration, err := strconv.Atoi(value("duration_sec"))
		if err != nil || duration < 0 {
			t.Errorf("invalid duration_sec %q", value("duration_sec"))
		}
		if (typ == "MOC" || typ == "MTC") && duration == 0 {
			t.Errorf("voice call has zero duration")
		}
		if (typ == "SMS_MO" || typ == "SMS_MT") && duration != 0 {
			t.Errorf("%s duration = %d, want 0", typ, duration)
		}
		if value("partial_type") == "NONE" && value("sequence_number") != "1" {
			t.Errorf("NONE partial has sequence_number %q, want 1", value("sequence_number"))
		}
		if value("roaming_flag") == "true" {
			roamingCalls++
			if typ != "MOC" && typ != "MTC" {
				t.Errorf("SMS record %s unexpectedly marked as roaming", typ)
			}
			if value("mcc") != "262" || value("mnc") != "01" {
				t.Errorf("roaming record uses PLMN %s/%s, want 262/01", value("mcc"), value("mnc"))
			}
			if value("partner_plmn") == "" {
				t.Error("roaming record has empty partner_plmn")
			}
		} else if value("partner_plmn") != "" {
			t.Errorf("non-roaming record has partner_plmn %q", value("partner_plmn"))
		}
	}
	if roamingCalls != 10 {
		t.Fatalf("got %d roaming voice calls, want 10", roamingCalls)
	}
}

func TestGeneratorSeedReproducibility(t *testing.T) {
	_, sourceFile, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("could not locate test source file")
	}
	backendDir := filepath.Clean(filepath.Join(filepath.Dir(sourceFile), "../.."))
	run := func(seed string) []byte {
		t.Helper()
		outputPath := filepath.Join(t.TempDir(), "cdr.csv")
		cmd := exec.Command("go", "run", "./cmd/generator",
			"-voice-count", "13", "-sms-count", "7", "-out", outputPath,
			"-start-date", "2028-02-14", "-days", "30",
			"-subscribers", "data/subscribers.csv", "-seed", seed)
		cmd.Dir = backendDir
		if output, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("generator failed: %v\n%s", err, output)
		}
		data, err := os.ReadFile(outputPath)
		if err != nil {
			t.Fatal(err)
		}
		return data
	}

	first := run("42")
	second := run("42")
	if !bytes.Equal(first, second) {
		t.Fatal("same seed produced different CSV output")
	}
	if bytes.Equal(first, run("43")) {
		t.Fatal("different seeds produced identical CSV output")
	}
}

func TestGeneratorStreamCounts(t *testing.T) {
	_, sourceFile, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("could not locate test source file")
	}
	backendDir := filepath.Clean(filepath.Join(filepath.Dir(sourceFile), "../.."))

	cases := []struct {
		name       string
		voiceCount int
		smsCount   int
	}{
		{name: "mixed", voiceCount: 7, smsCount: 13},
		{name: "voice only", voiceCount: 5},
		{name: "SMS only", smsCount: 5},
		{name: "empty"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			outputPath := filepath.Join(t.TempDir(), "cdr.csv")
			cmd := exec.Command("go", "run", "./cmd/generator",
				"-voice-count", strconv.Itoa(tc.voiceCount),
				"-sms-count", strconv.Itoa(tc.smsCount),
				"-out", outputPath,
			)
			cmd.Dir = backendDir
			if output, err := cmd.CombinedOutput(); err != nil {
				t.Fatalf("generator failed: %v\n%s", err, output)
			}

			data, err := os.ReadFile(outputPath)
			if err != nil {
				t.Fatal(err)
			}
			rows, err := csv.NewReader(bytes.NewReader(data)).ReadAll()
			if err != nil {
				t.Fatal(err)
			}
			if len(rows) == 0 {
				t.Fatal("CSV header is missing")
			}
			typeColumn := slices.Index(rows[0], "record_type")
			if typeColumn < 0 {
				t.Fatal("CSV header is missing record_type")
			}
			voiceCount, smsCount := 0, 0
			for _, row := range rows[1:] {
				switch row[typeColumn] {
				case "MOC", "MTC":
					voiceCount++
				case "SMS_MO", "SMS_MT":
					smsCount++
				default:
					t.Errorf("unexpected record type %q", row[typeColumn])
				}
			}
			if voiceCount != tc.voiceCount || smsCount != tc.smsCount {
				t.Errorf("got %d calls and %d SMS, want %d calls and %d SMS",
					voiceCount, smsCount, tc.voiceCount, tc.smsCount)
			}
		})
	}
}
