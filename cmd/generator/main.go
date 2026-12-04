package main

import (
	"context"
	"flag"
	"fmt"
	"iter"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/hennessy-cdr-pipeline/backend/internal/generator"
	"github.com/hennessy-cdr-pipeline/backend/internal/generator/postgres"
)

const defaultCount = 10

func main() {
	count := flag.Int("count", defaultCount, "общее количество событий при стандартном распределении")
	period := generator.Period{}
	cfg := generator.Config{Period: &period}
	flag.StringVar(&cfg.OutputDir, "out-dir", "", "каталог для часовых CDR-файлов (по умолчанию cdr_reports)")
	flag.StringVar(&cfg.OutputPath, "out", "", "путь для выгрузки в один CSV вместо каталога")
	flag.StringVar(&cfg.SubscribersPath, "subscribers", "data/subscribers.csv", "путь к справочнику абонентов")
	flag.Int64Var(&cfg.Seed, "seed", 42, "seed генератора случайных чисел")
	flag.IntVar(&cfg.VoiceCount, "voice-count", defaultCount/2, "количество звонков")
	flag.IntVar(&cfg.SMSCount, "sms-count", defaultCount/2, "количество SMS")
	flag.BoolVar(&cfg.Clean, "clean", false, "отключить неуспешные попытки, частичные записи, дубли и опоздания")
	flag.StringVar(&period.StartDate, "start-date", generator.DefaultStartDate, "первый день периода в формате YYYY-MM-DD (MSK)")
	flag.IntVar(&period.Days, "days", generator.DefaultDays, "длительность периода в днях (30–365)")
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
	if cfg.OutputDir == "" && cfg.OutputPath == "" {
		cfg.OutputDir = "cdr_reports"
	}
	var runID int64
	if databaseURL := os.Getenv("CDR_DATABASE_URL"); databaseURL != "" {
		ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer cancel()
		cfg.Persist = func(records iter.Seq[generator.CDRRecord]) error {
			var err error
			runID, err = postgres.SaveRun(ctx, databaseURL, cfg.Seed, records)
			return err
		}
	}

	if err := generator.GenerateCSV(cfg); err != nil {
		log.Fatal(err)
	}
	if cfg.OutputDir != "" {
		fmt.Printf("Смоделировано событий: %d. Каталог CDR: %s\n", cfg.VoiceCount+cfg.SMSCount, cfg.OutputDir)
	} else {
		fmt.Printf("Смоделировано событий: %d. CSV-файл: %s\n", cfg.VoiceCount+cfg.SMSCount, cfg.OutputPath)
	}
	if runID != 0 {
		fmt.Printf("Прогон PostgreSQL: %d\n", runID)
	}
}
