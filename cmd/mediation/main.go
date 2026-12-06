package main

import (
	"flag"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strings"

	"github.com/hennessy-cdr-pipeline/backend/internal/mediation"
)

func main() {
	input := flag.String("input", "cdr_reports", "CSV-файл или каталог входящих CDR-файлов")
	subscribers := flag.String("subscribers", "data/subscribers.csv", "справочник абонентов")
	accepted := flag.String("accepted-dir", filepath.Join("mediation_result", "clean"), "каталог нормализованных записей")
	rejected := flag.String("rejected-dir", filepath.Join("mediation_result", "rejected"), "каталог отклонённых записей")
	flag.Parse()
	info, err := os.Stat(*input)
	if err != nil {
		log.Fatal(err)
	}
	files := []string{}
	if info.IsDir() {
		entries, err := os.ReadDir(*input)
		if err != nil {
			log.Fatal(err)
		}
		for _, entry := range entries {
			if !entry.IsDir() && strings.EqualFold(filepath.Ext(entry.Name()), ".csv") {
				files = append(files, filepath.Join(*input, entry.Name()))
			}
		}
	} else if strings.EqualFold(filepath.Ext(*input), ".csv") {
		files = append(files, *input)
	} else {
		log.Fatalf("input must be a .csv file or directory: %s", *input)
	}
	for _, file := range files {
		result, err := mediation.ProcessFile(file, mediation.Options{SubscribersPath: *subscribers, AcceptedDir: *accepted, RejectedDir: *rejected})
		if err != nil {
			log.Printf("%s: %v", file, err)
			continue
		}
		if result.SkippedDuplicate {
			fmt.Printf("%s: пропущен (такой файл уже обработан), checksum=%s\n", result.File, result.Checksum)
			continue
		}
		fmt.Printf("%s: принято=%d отклонено=%d checksum=%s\n", result.File, result.Accepted, result.Rejected, result.Checksum)
	}
}
