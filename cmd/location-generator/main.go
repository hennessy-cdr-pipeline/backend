package main

import (
	"encoding/csv"
	"flag"
	"fmt"
	"log"
	"math/rand"
	"os"
	"strconv"
	"time"
)

var csvHeader = []string{
	"lac",
	"cell_id",
	"recording_entity",
	"charging_id",
	"source_file",
	"ingest_time",
	"time_zone",
}

type timeZone struct {
	name   string
	offset int
}

func main() {
	output := flag.String("out", "locations.csv", "путь к CSV-файлу местоположений")
	count := flag.Int("count", 10000, "количество строк")
	seed := flag.Int64("seed", 42, "seed генератора случайных чисел")
	flag.Parse()
	if *count < 0 {
		log.Fatal("количество строк не может быть отрицательным")
	}

	rng := rand.New(rand.NewSource(*seed))
	if err := generateLocations(*output, *count, rng); err != nil {
		log.Fatal(err)
	}
	fmt.Printf("Создан CSV-файл с %d местоположениями: %s\n", *count, *output)
}

func generateLocations(path string, count int, rng *rand.Rand) error {
	f, err := os.Create(path)
	if err != nil {
		return fmt.Errorf("создать файл %q: %w", path, err)
	}
	defer f.Close()

	w := csv.NewWriter(f)
	if err := w.Write(csvHeader); err != nil {
		return fmt.Errorf("записать CSV-заголовок: %w", err)
	}
	for i := 1; i <= count; i++ {
		row := newLocationRow(i, rng)
		if err := w.Write(row); err != nil {
			return fmt.Errorf("записать строку %d: %w", i, err)
		}
	}
	w.Flush()
	if err := w.Error(); err != nil {
		return fmt.Errorf("сбросить CSV-буфер: %w", err)
	}
	return nil
}

func newLocationRow(sequence int, rng *rand.Rand) []string {
	entities := [...]string{
		"MSC-MSK-01", "MSC-MSK-02", "MSC-SPB-01", "MSC-SPB-02",
		"MSC-KZN-01", "MSC-EKB-01", "MSC-NVS-01", "MSC-VVO-01",
	}
	timeZones := [...]timeZone{
		{name: "UTC+02:00", offset: 2 * 60 * 60},
		{name: "UTC+03:00", offset: 3 * 60 * 60},
		{name: "UTC+04:00", offset: 4 * 60 * 60},
		{name: "UTC+05:00", offset: 5 * 60 * 60},
		{name: "UTC+06:00", offset: 6 * 60 * 60},
		{name: "UTC+07:00", offset: 7 * 60 * 60},
		{name: "UTC+08:00", offset: 8 * 60 * 60},
		{name: "UTC+09:00", offset: 9 * 60 * 60},
		{name: "UTC+10:00", offset: 10 * 60 * 60},
		{name: "UTC+11:00", offset: 11 * 60 * 60},
		{name: "UTC+12:00", offset: 12 * 60 * 60},
	}

	entity := entities[rng.Intn(len(entities))]
	zone := timeZones[rng.Intn(len(timeZones))]
	location := time.FixedZone(zone.name, zone.offset)
	ingestTime := time.Date(2026, 1, 1, 0, 0, 0, 0, location).
		Add(time.Duration(rng.Intn(365*24*60)) * time.Minute)

	return []string{
		strconv.Itoa(1 + rng.Intn(65535)),
		fmt.Sprintf("0x%04X", rng.Intn(65536)),
		entity,
		fmt.Sprintf("charge-%08d", sequence),
		fmt.Sprintf("%s_%s.csv", entity, ingestTime.Format("20060102_15")),
		ingestTime.Format(time.RFC3339),
		zone.name,
	}
}
