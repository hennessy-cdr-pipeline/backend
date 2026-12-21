package mediation

import (
	"encoding/csv"
	"errors"
	"fmt"
	"io"
	"os"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/hennessy-cdr-pipeline/backend/internal/postgres"
)

var (
	offsetPattern = regexp.MustCompile(`(Z|[+-]([01][0-9]|2[0-3]):[0-5][0-9])$`)
	mccPattern    = regexp.MustCompile("^[0-9]{3}$")
	mncPattern    = regexp.MustCompile("^[0-9]{2,3}$")
	plmnPattern   = regexp.MustCompile("^[0-9]{3}-?[0-9]{2,3}$")
)

var validTypes = map[string]bool{"MOC": true, "MTC": true, "SMS_MO": true, "SMS_MT": true}
var validCauses = map[string]bool{"NORMAL_RELEASE": true, "UNSUCCESSFUL_ATTEMPT": true, "ABNORMAL_RELEASE": true, "PARTIAL_RECORD": true}
var validPartialTypes = map[string]bool{"NONE": true, "FIRST": true, "INTERMEDIATE": true, "LAST": true}

func loadSubscribers(path string) (map[string]postgres.Subscriber, error) {
	if path == "" {
		return nil, fmt.Errorf("subscriber reference path is required")
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("open subscriber reference: %w", err)
	}
	defer f.Close()
	r := csv.NewReader(f)
	r.FieldsPerRecord = -1
	h, err := r.Read()
	if err != nil {
		return nil, err
	}
	idx := map[string]int{}
	for i, c := range h {
		key := strings.TrimSpace(strings.TrimPrefix(c, "\ufeff"))
		if _, ok := idx[key]; ok {
			return nil, fmt.Errorf("duplicate subscriber column %q", key)
		}
		idx[key] = i
	}
	mi, mok := idx["msisdn"]
	ii, iok := idx["imsi"]
	if !mok || !iok {
		return nil, fmt.Errorf("subscriber reference must contain msisdn and imsi columns")
	}
	mcc, hasMCC := idx["mcc"]
	mnc, hasMNC := idx["mnc"]
	date, hasDate := idx["registration_date"]
	profile, hasProfile := idx["profile"]
	subs := map[string]postgres.Subscriber{}
	for n := 2; ; n++ {
		row, err := r.Read()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("subscriber reference row %d: %w", n, err)
		}
		if mi >= len(row) || ii >= len(row) {
			return nil, fmt.Errorf("subscriber reference row %d has missing fields", n)
		}
		msisdn, err := normalizeNumber(row[mi])
		if err != nil {
			return nil, fmt.Errorf("subscriber reference row %d: %w", n, err)
		}
		imsi := strings.TrimSpace(row[ii])
		if imsi == "" {
			return nil, fmt.Errorf("subscriber reference row %d has empty imsi", n)
		}
		sub := postgres.Subscriber{IMSI: imsi, MCC: "250", MNC: "01"}
		if hasMCC || hasMNC {
			if !hasMCC || !hasMNC || mcc >= len(row) || mnc >= len(row) {
				return nil, fmt.Errorf("subscriber reference row %d has missing home PLMN", n)
			}
			sub.MCC, sub.MNC = strings.TrimSpace(row[mcc]), strings.TrimSpace(row[mnc])
			if !mccPattern.MatchString(sub.MCC) || !mncPattern.MatchString(sub.MNC) {
				return nil, fmt.Errorf("subscriber reference row %d has invalid home PLMN", n)
			}
		}
		if hasDate {
			if date >= len(row) {
				return nil, fmt.Errorf("subscriber reference row %d has missing registration_date", n)
			}
			d, err := time.Parse(time.DateOnly, strings.TrimSpace(row[date]))
			if err != nil || d.Year() < 1 {
				return nil, fmt.Errorf("subscriber reference row %d has invalid registration_date", n)
			}
			sub.RegistrationDate.Time, sub.RegistrationDate.Valid = d, true
		}
		if hasProfile {
			if profile >= len(row) {
				return nil, fmt.Errorf("subscriber reference row %d has missing profile", n)
			}
			value := strings.TrimSpace(row[profile])
			switch value {
			case "private", "business", "light_user", "roamer", "heavy_user":
				sub.Profile.String, sub.Profile.Valid = value, true
			default:
				return nil, fmt.Errorf("subscriber reference row %d has invalid profile", n)
			}
		}
		if old, ok := subs[msisdn]; ok && old != sub {
			return nil, fmt.Errorf("subscriber reference row %d has conflicting subscriber data", n)
		}
		subs[msisdn] = sub
	}
	return subs, nil
}

func normalizeValidate(r map[string]string, subs map[string]postgres.Subscriber) string {
	for _, key := range columns {
		if key == "partner_plmn" || key == "roaming_flag" {
			continue
		}
		if r[key] == "" {
			return "required field " + key + " is empty"
		}
	}
	if !validTypes[r["record_type"]] {
		return "unsupported record_type"
	}
	if !validCauses[r["cause_for_term"]] {
		return "unsupported cause_for_term"
	}
	if !validPartialTypes[r["partial_type"]] {
		return "unsupported partial_type"
	}
	for _, key := range []string{"start_time", "ingest_time"} {
		t, err := time.Parse(time.RFC3339, r[key])
		if err != nil || !offsetPattern.MatchString(r[key]) || t.UTC().Year() < 1 || t.UTC().Year() > 9999 {
			return key + " must be ISO 8601 with offset"
		}
		// PostgreSQL stores timestamps at microsecond precision.
		r[key] = t.UTC().Truncate(time.Microsecond).Format(time.RFC3339Nano)
	}
	duration, err := strconv.Atoi(r["duration_sec"])
	if err != nil || duration < 0 {
		return "duration_sec must be an integer >= 0"
	}
	if (r["record_type"] == "MOC" || r["record_type"] == "MTC") && r["cause_for_term"] == "NORMAL_RELEASE" && duration == 0 {
		return "voice with NORMAL_RELEASE must have positive duration"
	}
	seq, err := strconv.Atoi(r["sequence_number"])
	if err != nil || seq < 1 {
		return "sequence_number must be an integer >= 1"
	}
	if r["partial_type"] == "NONE" && seq != 1 {
		return "partial_type NONE requires sequence_number 1"
	}
	for _, key := range []string{"served_msisdn", "calling_number", "called_number"} {
		normalized, err := normalizeNumber(r[key])
		if err != nil {
			return key + ": " + err.Error()
		}
		r[key] = normalized
	}
	if r["record_type"] == "MOC" || r["record_type"] == "SMS_MO" {
		if r["calling_number"] != r["served_msisdn"] {
			return "calling_number must equal served_msisdn for MO record"
		}
	} else if r["called_number"] != r["served_msisdn"] {
		return "called_number must equal served_msisdn for MT record"
	}
	sub, ok := subs[r["served_msisdn"]]
	if !ok {
		return "unknown served_msisdn"
	} else if sub.IMSI != r["served_imsi"] {
		return "served_imsi does not match subscriber reference"
	}
	if !mccPattern.MatchString(r["mcc"]) {
		return "mcc must contain 3 digits"
	}
	if !mncPattern.MatchString(r["mnc"]) {
		return "mnc must contain 2 or 3 digits"
	}
	if plmn := r["partner_plmn"]; plmn != "" {
		if !plmnPattern.MatchString(plmn) {
			return "invalid partner_plmn"
		}
		r["partner_plmn"] = strings.ReplaceAll(plmn, "-", "")
	}
	roaming := r["roaming_flag"]
	if roaming == "" {
		roaming = strconv.FormatBool(r["mcc"] != "250" || r["mnc"] != "01")
	} else {
		b, err := strconv.ParseBool(roaming)
		if err != nil {
			return "roaming_flag must be true or false"
		}
		roaming = strconv.FormatBool(b)
	}
	r["roaming_flag"] = roaming
	r["sequence_number"] = strconv.Itoa(seq)
	r["duration_sec"] = strconv.Itoa(duration)
	if roaming == "true" && r["partner_plmn"] == "" {
		return "partner_plmn is required for roaming record"
	}
	return ""
}

func normalizeNumber(value string) (string, error) {
	s := strings.TrimSpace(value)
	s = strings.TrimPrefix(s, "+")
	s = strings.ReplaceAll(s, "-", "")
	s = strings.ReplaceAll(s, " ", "")
	for _, c := range s {
		if c < '0' || c > '9' {
			return "", fmt.Errorf("must contain digits only (optional +, spaces, hyphens)")
		}
	}
	if len(s) == 10 {
		s = "7" + s
	}
	if len(s) != 11 || s[0] != '7' {
		return "", fmt.Errorf("must normalize to 7XXXXXXXXXX")
	}
	return s, nil
}
