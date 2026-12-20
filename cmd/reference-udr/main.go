package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"
)

const expected = "reference/expected"

var start = time.Date(2026, 4, 1, 0, 0, 0, 0, time.UTC)
var end = start.AddDate(0, 1, 0)

const header = "msisdn,period_from,period_to,home_mcc,home_mnc,moc,moc_seconds,mtc,mtc_seconds,sms_mo,sms_mt,failed_attempts,roaming_events,roaming_seconds,partner_plmns,source_record_count,duplicates_skipped,partial_records_merged,partials_incomplete,late_records_included"

type row map[string]string

func readRows(data []byte) ([]row, error) {
	grid, err := csv.NewReader(bytes.NewReader(data)).ReadAll()
	if err != nil {
		return nil, err
	}
	if len(grid) < 2 {
		return nil, errors.New("empty CSV")
	}
	var rows []row
	for _, cells := range grid[1:] {
		r := row{}
		for i, key := range grid[0] {
			r[key] = cells[i]
		}
		rows = append(rows, r)
	}
	return rows, nil
}

func table(path string) ([]row, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	return readRows(data)
}

func load(name string, summary row) ([]row, error) {
	dir := filepath.Join("reference", name)
	data, err := os.ReadFile(filepath.Join(dir, "manifest.json"))
	if err != nil {
		return nil, err
	}
	var m struct {
		Seed   int
		Config struct {
			Start string `json:"start_date"`
			Days  int
			Clean bool
		}
		Files []struct {
			Name, SHA256 string
			Records      int
		}
	}
	if err := json.Unmarshal(data, &m); err != nil {
		return nil, err
	}
	if m.Seed != 42 || m.Config.Start != "2026-04-01" || m.Config.Days != 30 ||
		m.Config.Clean != (name == "clean") || strconv.Itoa(len(m.Files)) != summary["files"] {
		return nil, fmt.Errorf("unexpected manifest for %s", name)
	}
	var all []row
	for _, f := range m.Files {
		if filepath.Base(f.Name) != f.Name || filepath.Ext(f.Name) != ".csv" {
			return nil, fmt.Errorf("invalid file name %q", f.Name)
		}
		data, err := os.ReadFile(filepath.Join(dir, f.Name))
		if err != nil {
			return nil, err
		}
		if fmt.Sprintf("%x", sha256.Sum256(data)) != f.SHA256 {
			return nil, fmt.Errorf("checksum mismatch: %s", f.Name)
		}
		rows, err := readRows(data)
		if err != nil || len(rows) != f.Records {
			return nil, fmt.Errorf("invalid CSV or record count: %s", f.Name)
		}
		all = append(all, rows...)
	}
	return all, nil
}

func index(rows []row, key string) (map[string]row, error) {
	out := map[string]row{}
	for _, r := range rows {
		k := r[key]
		if k == "" || out[k] != nil {
			return nil, fmt.Errorf("missing or repeated %s: %q", key, k)
		}
		out[k] = r
	}
	return out, nil
}

func build(name string, subs map[string]row, summary row) ([]byte, error) {
	rows, err := load(name, summary)
	if err != nil {
		return nil, err
	}
	full, month, err := aggregate(rows, subs)
	if err != nil {
		return nil, err
	}
	controls, err := table(filepath.Join(expected, "mediation-"+name+".csv"))
	if err != nil {
		return nil, err
	}
	want, err := index(controls, "msisdn")
	if err != nil || len(want) != len(subs) {
		return nil, fmt.Errorf("%s: invalid control table", name)
	}
	var buf bytes.Buffer
	w := csv.NewWriter(&buf)
	fields := strings.Split(header, ",")
	if err := w.Write(fields); err != nil {
		return nil, err
	}
	accepted, duplicates := 0, 0
	for _, number := range slices.Sorted(maps.Keys(subs)) {
		if want[number] == nil {
			return nil, fmt.Errorf("missing subscriber %s", number)
		}
		// Mediation counts cover the entire run, not just the UTC month.
		for key, value := range want[number] {
			if key != "msisdn" && strconv.Itoa(full[number].counts[key]) != value {
				return nil, fmt.Errorf("%s %s %s: got %d, want %s", name, number, key, full[number].counts[key], value)
			}
		}
		accepted += full[number].counts["source_record_count"]
		duplicates += full[number].counts["duplicates_skipped"]
		sub, u := subs[number], month[number]
		record := []string{number, start.Format(time.RFC3339), end.Format(time.RFC3339), sub["mcc"], sub["mnc"]}
		for _, field := range fields[5:] {
			if field == "partner_plmns" {
				record = append(record, strings.Join(slices.Sorted(maps.Keys(u.partners)), "|"))
			} else {
				record = append(record, strconv.Itoa(u.counts[field]))
			}
		}
		if err := w.Write(record); err != nil {
			return nil, err
		}
	}
	if strconv.Itoa(len(rows)) != summary["raw"] || strconv.Itoa(accepted) != summary["accepted"] ||
		strconv.Itoa(duplicates) != summary["duplicates"] || accepted+duplicates != len(rows) {
		return nil, fmt.Errorf("%s: ingestion totals differ", name)
	}
	w.Flush()
	return buf.Bytes(), w.Error()
}

func run() error {
	rows, err := table("data/subscribers.csv")
	if err != nil {
		return err
	}
	subs, err := index(rows, "msisdn")
	if err != nil || len(subs) != 10 {
		return errors.New("expected 10 distinct subscribers")
	}
	rows, err = table(filepath.Join(expected, "ingestion-summary.csv"))
	if err != nil {
		return err
	}
	summaries, err := index(rows, "dataset")
	if err != nil {
		return err
	}
	pending := map[string][]byte{}
	for _, name := range []string{"clean", "dirty"} {
		data, err := build(name, subs, summaries[name])
		if err != nil {
			return err
		}
		path := filepath.Join(expected, "udr-"+name+".csv")
		old, err := os.ReadFile(path)
		switch {
		case errors.Is(err, os.ErrNotExist):
			pending[path] = data
		case err != nil:
			return err
		case !bytes.Equal(bytes.ReplaceAll(old, []byte("\r\n"), []byte("\n")), data):
			return fmt.Errorf("%s differs from calculated values; file left unchanged", path)
		default:
			fmt.Println("verified", path)
		}
	}
	for _, path := range slices.Sorted(maps.Keys(pending)) {
		f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0644)
		if err != nil {
			return err
		}
		_, writeErr := f.Write(pending[path])
		if err := errors.Join(writeErr, f.Close()); err != nil {
			os.Remove(path)
			return err
		}
		fmt.Println("created", path)
	}
	return nil
}

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}
