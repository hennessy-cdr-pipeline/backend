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

func TestGeneratorWritesHomeAndRoamingRecords(t *testing.T) {
	_, sourceFile, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("could not locate test source file")
	}
	backendDir := filepath.Clean(filepath.Join(filepath.Dir(sourceFile), "../.."))
	outputPath := filepath.Join(t.TempDir(), "cdr.csv")

	cmd := exec.Command("go", "run", "./cmd/generator",
		"-count", "6000",
		"-clean",
		"-days", "30",
		"-out", outputPath,
		"-subscribers", "data/subscribers.csv",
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
	if len(rows) != 6001 { // header + 6000 records
		t.Fatalf("CSV has %d rows, want 6001", len(rows))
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

	type counts struct{ homeCalls, homeSMS, roamingCalls, roamingSMS int }
	roamers := map[string]*counts{"79161234570": {}, "79161234575": {}}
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
		isSMS := typ == "SMS_MO" || typ == "SMS_MT"
		traveler := roamers[value("served_msisdn")]
		switch value("roaming_flag") {
		case "true":
			if traveler == nil {
				t.Fatalf("unexpected roaming subscriber %s", value("served_msisdn"))
			}
			if isSMS {
				traveler.roamingSMS++
			} else {
				traveler.roamingCalls++
			}
			if value("mcc") != "262" || value("mnc") != "01" {
				t.Errorf("roaming record uses PLMN %s/%s, want 262/01", value("mcc"), value("mnc"))
			}
			if value("partner_plmn") != "26201" {
				t.Errorf("roaming record has partner_plmn %q, want 26201", value("partner_plmn"))
			}
		case "false":
			if value("mcc") != "250" || value("mnc") != "01" || value("partner_plmn") != "" {
				t.Errorf("home record has MCC/MNC %s/%s and partner_plmn %q", value("mcc"), value("mnc"), value("partner_plmn"))
			}
			if traveler != nil {
				if isSMS {
					traveler.homeSMS++
				} else {
					traveler.homeCalls++
				}
			}
		default:
			t.Fatalf("invalid roaming_flag %q", value("roaming_flag"))
		}
	}
	for msisdn, traveler := range roamers {
		if traveler.homeCalls == 0 || traveler.homeSMS == 0 || traveler.roamingCalls == 0 || traveler.roamingSMS == 0 {
			t.Errorf("subscriber %s should have both home and roaming calls and SMS, got %+v", msisdn, *traveler)
		}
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
			"-voice-count", "3000", "-sms-count", "3000", "-out", outputPath,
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
				"-clean",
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
