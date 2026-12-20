package main

import (
	"cmp"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"
)

type totals struct {
	counts   map[string]int
	partners map[string]bool
}

type part struct {
	row
	seq, seconds int
	at           time.Time
	late         bool
}

func parsePart(r row) (part, error) {
	var p part
	p.row = r
	var err error
	if p.at, err = time.Parse(time.RFC3339, r["start_time"]); err != nil {
		return p, err
	}
	ingest, err := time.Parse(time.RFC3339, r["ingest_time"])
	if err != nil {
		return p, err
	}
	p.late = ingest.Sub(p.at) > 6*time.Hour
	if p.seq, err = strconv.Atoi(r["sequence_number"]); err != nil || p.seq < 1 {
		return p, fmt.Errorf("invalid sequence for %s", r["record_id"])
	}
	if p.seconds, err = strconv.Atoi(r["duration_sec"]); err != nil || p.seconds < 0 {
		return p, fmt.Errorf("invalid duration for %s", r["record_id"])
	}
	return p, nil
}

func (u totals) add(parts []part, copies map[string]int) {
	c := u.counts
	first := parts[0].row
	kind := strings.ToLower(first["record_type"])
	c[kind]++
	partial := first["partial_type"] != "NONE"
	incomplete := partial && len(parts) < 2
	seconds := 0
	for i, p := range parts {
		c["source_record_count"]++
		c["duplicates_skipped"] += copies[p.row["record_id"]]
		if p.late {
			c["late_records_included"]++
		}
		seconds += p.seconds
		if partial {
			expectedType := "INTERMEDIATE"
			if i == 0 {
				expectedType = "FIRST"
			} else if i == len(parts)-1 {
				expectedType = "LAST"
			}
			if p.seq != i+1 || p.row["partial_type"] != expectedType {
				incomplete = true
			}
		}
	}
	if partial && len(parts) > 1 {
		c["partial_records_merged"] += len(parts)
	}
	if incomplete {
		c["partials_incomplete"] = 1
	}
	if kind == "moc" || kind == "mtc" {
		if !incomplete && parts[len(parts)-1].row["cause_for_term"] == "UNSUCCESSFUL_ATTEMPT" {
			c["failed_attempts"]++
			seconds = 0
		}
		c[kind+"_seconds"] += seconds
	} else {
		seconds = 0
	}
	if first["roaming_flag"] == "true" {
		c["roaming_events"]++
		c["roaming_seconds"] += seconds
		code := strings.ReplaceAll(first["partner_plmn"], "-", "")
		u.partners[code[:3]+"-"+code[3:]] = true
	}
}

func aggregate(rows []row, subs map[string]row) (map[string]totals, map[string]totals, error) {
	full, month := map[string]totals{}, map[string]totals{}
	for n := range subs {
		full[n] = totals{map[string]int{}, map[string]bool{}}
		month[n] = totals{map[string]int{}, map[string]bool{}}
	}
	seen := map[string]row{}
	copies := map[string]int{}
	groups := map[string][]part{}
	for _, r := range rows {
		id, n := r["record_id"], r["served_msisdn"]
		if id == "" || subs[n] == nil {
			return nil, nil, fmt.Errorf("invalid record %q or subscriber %q", id, n)
		}
		if prior := seen[id]; prior != nil {
			if !maps.Equal(prior, r) {
				return nil, nil, fmt.Errorf("conflicting record %s", id)
			}
			copies[id]++
			continue
		}
		seen[id] = r
		p, err := parsePart(r)
		if err != nil {
			return nil, nil, err
		}
		switch r["record_type"] {
		case "MOC", "MTC", "SMS_MO", "SMS_MT":
		default:
			return nil, nil, fmt.Errorf("unknown service for %s", id)
		}
		if r["roaming_flag"] == "true" {
			code := strings.ReplaceAll(r["partner_plmn"], "-", "")
			if len(code) != 5 && len(code) != 6 {
				return nil, nil, fmt.Errorf("invalid partner PLMN for %s", id)
			}
		} else if r["roaming_flag"] != "false" {
			return nil, nil, fmt.Errorf("missing or invalid roaming flag for %s", id)
		}
		key := "record:" + id
		if r["partial_type"] != "NONE" {
			if r["charging_id"] == "" {
				return nil, nil, fmt.Errorf("missing charging ID for %s", id)
			}
			key = "call:" + r["charging_id"]
		}
		groups[key] = append(groups[key], p)
	}
	for key, parts := range groups {
		slices.SortFunc(parts, func(a, b part) int { return cmp.Compare(a.seq, b.seq) })
		n := parts[0].row["served_msisdn"]
		for i, p := range parts {
			if p.row["served_msisdn"] != n || (i > 0 && p.seq == parts[i-1].seq) {
				return nil, nil, fmt.Errorf("ambiguous chain %s", key)
			}
		}
		full[n].add(parts, copies)
		if at := parts[0].at; !at.Before(start) && at.Before(end) {
			month[n].add(parts, copies)
		}
	}
	return full, month, nil
}
