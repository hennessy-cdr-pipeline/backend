package main

import (
	"flag"
	"fmt"
	"log"

	"github.com/hennessy-cdr-pipeline/backend/internal/generator"
)

const defaultCount = 10

func main() {
	count := flag.Int("count", defaultCount, "общее количество CDR-записей при стандартном распределении")
	cfg := generator.Config{}
	flag.StringVar(&cfg.OutputPath, "out", "cdr_report.csv", "путь к выходному CDR CSV-файлу")
	flag.StringVar(&cfg.SubscribersPath, "subscribers", "data/subscribers.csv", "путь к справочнику абонентов")
	flag.Int64Var(&cfg.Seed, "seed", 42, "seed генератора случайных чисел")
	flag.IntVar(&cfg.VoiceCount, "voice-count", defaultCount/2, "количество звонков")
	flag.IntVar(&cfg.SMSCount, "sms-count", defaultCount/2, "количество SMS")
	flag.Parse()

	var countSet, streamCountSet bool
	flag.Visit(func(f *flag.Flag) {
		switch f.Name {
		case "count":
			countSet = true
		case "voice-count", "sms-count":
			streamCountSet = true
		}
	})
	if countSet && streamCountSet {
		log.Fatal("-count нельзя сочетать с -voice-count или -sms-count")
	}
	if !streamCountSet {
		cfg.SMSCount = *count / 2
		cfg.VoiceCount = *count - cfg.SMSCount
	}

	if err := generator.GenerateCSV(cfg); err != nil {
		log.Fatal(err)
	}
	fmt.Printf("Создан CSV-файл с %d CDR-записями: %s\n", cfg.VoiceCount+cfg.SMSCount, cfg.OutputPath)
}
