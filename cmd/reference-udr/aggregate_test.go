package main

import (
	"maps"
	"testing"
)

func TestAprilUTC(t *testing.T) {
	subs := map[string]row{"1": {}, "2": {}}
	first := row{
		"record_id": "a", "record_type": "MOC", "served_msisdn": "1",
		"charging_id": "call", "partial_type": "FIRST", "sequence_number": "1",
		"start_time": "2026-04-30T23:59:50Z", "ingest_time": "2026-05-01T05:59:50Z",
		"duration_sec": "10", "roaming_flag": "true", "partner_plmn": "26201",
	}
	last := maps.Clone(first)
	last["record_id"], last["partial_type"], last["sequence_number"] = "b", "LAST", "2"
	last["start_time"], last["ingest_time"] = "2026-05-01T00:00:00Z", "2026-05-01T06:00:01Z"
	last["duration_sec"] = "20"
	march := maps.Clone(first)
	march["record_id"], march["partial_type"] = "c", "NONE"
	march["start_time"], march["ingest_time"] = "2026-04-01T02:59:59+03:00", "2026-04-01T00:00:00Z"
	full, month, err := aggregate([]row{last, march, first, last}, subs)
	if err != nil {
		t.Fatal(err)
	}
	c := month["1"].counts
	if full["1"].counts["moc"] != 2 || c["moc"] != 1 || c["moc_seconds"] != 30 ||
		c["source_record_count"] != 2 || c["duplicates_skipped"] != 1 ||
		c["late_records_included"] != 1 || c["partial_records_merged"] != 2 ||
		c["partials_incomplete"] != 0 || !month["1"].partners["262-01"] || len(month) != 2 {
		t.Fatalf("unexpected totals: %+v", month)
	}
}

func TestFailedAndIncomplete(t *testing.T) {
	failed := row{
		"record_id": "f", "record_type": "MTC", "served_msisdn": "1",
		"partial_type": "NONE", "sequence_number": "1", "cause_for_term": "UNSUCCESSFUL_ATTEMPT",
		"start_time": "2026-04-01T00:00:00Z", "ingest_time": "2026-04-01T00:05:00Z",
		"duration_sec": "7", "roaming_flag": "false",
	}
	part := maps.Clone(failed)
	part["record_id"], part["charging_id"], part["partial_type"] = "p", "call", "FIRST"
	part["duration_sec"], part["cause_for_term"] = "10", "PARTIAL_RECORD"
	_, month, err := aggregate([]row{failed, part}, map[string]row{"1": {}})
	if err != nil {
		t.Fatal(err)
	}
	c := month["1"].counts
	if c["mtc"] != 2 || c["mtc_seconds"] != 10 || c["failed_attempts"] != 1 || c["partials_incomplete"] != 1 {
		t.Fatalf("unexpected totals: %+v", c)
	}
}
