package main

import (
	"bytes"
	"flag"
	"fmt"
	"log"
	"os"
	"path/filepath"

	"github.com/hennessy-cdr-pipeline/backend/internal/generator"
)

func main() {
	outDir := flag.String("out-dir", "reference", "каталог для эталонных наборов clean и dirty")
	flag.Parse()
	if err := generateReference(*outDir); err != nil {
		log.Fatal(err)
	}
	fmt.Printf("Эталонные наборы clean и dirty воспроизведены в %s\n", *outDir)
}

func generateReference(outDir string) error {
	if err := os.MkdirAll(outDir, 0o755); err != nil {
		return err
	}
	stage, err := os.MkdirTemp(outDir, ".reference-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(stage)

	subscribers, err := os.ReadFile(filepath.Join("data", "subscribers.csv"))
	if err != nil {
		return err
	}
	subscribersPath := filepath.Join(stage, "subscribers.csv")
	// Existing checkouts may still have CRLF from before the LF attribute was added.
	if err := os.WriteFile(subscribersPath, bytes.ReplaceAll(subscribers, []byte("\r\n"), []byte("\n")), 0o600); err != nil {
		return err
	}

	period := generator.Period{StartDate: "2026-04-01", Days: 30}
	datasets := [...]struct {
		name      string
		perStream int
		clean     bool
	}{
		{name: "clean", perStream: 150, clean: true},
		{name: "dirty", perStream: 1600},
	}
	var missing []string
	for _, dataset := range datasets {
		generated := filepath.Join(stage, dataset.name)
		cfg := generator.Config{
			OutputDir:       generated,
			SubscribersPath: subscribersPath,
			Seed:            42,
			VoiceCount:      dataset.perStream,
			SMSCount:        dataset.perStream,
			Period:          &period,
			Clean:           dataset.clean,
		}
		if err := generator.GenerateCSV(cfg); err != nil {
			return fmt.Errorf("сгенерировать набор %s: %w", dataset.name, err)
		}
		destination := filepath.Join(outDir, dataset.name)
		if _, err := os.Lstat(destination); os.IsNotExist(err) {
			missing = append(missing, dataset.name)
		} else if err != nil {
			return err
		} else if err := compareDataset(destination, generated); err != nil {
			return fmt.Errorf("сверить набор %q: %w. Для новой выгрузки укажите другой -out-dir", destination, err)
		}
	}

	for _, name := range missing {
		if err := os.Rename(filepath.Join(stage, name), filepath.Join(outDir, name)); err != nil {
			return err
		}
	}
	return nil
}

func compareDataset(existing, generated string) error {
	want, err := os.ReadDir(generated)
	if err != nil {
		return err
	}
	got, err := os.ReadDir(existing)
	if err != nil {
		return err
	}
	if len(got) != len(want) {
		return fmt.Errorf("найдено %d файлов, ожидалось %d", len(got), len(want))
	}
	for i, entry := range want {
		name := entry.Name()
		if got[i].Name() != name || !got[i].Type().IsRegular() {
			return fmt.Errorf("найдено %q, ожидался файл %q", got[i].Name(), name)
		}
		expected, err := os.ReadFile(filepath.Join(generated, name))
		if err != nil {
			return err
		}
		actual, err := os.ReadFile(filepath.Join(existing, name))
		if err != nil {
			return err
		}
		if !bytes.Equal(actual, expected) {
			return fmt.Errorf("отличается содержимое файла %q", name)
		}
	}
	return nil
}
