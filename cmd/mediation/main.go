package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/hennessy-cdr-pipeline/backend/internal/mediation"
	"github.com/hennessy-cdr-pipeline/backend/internal/mediation/service"
	"github.com/hennessy-cdr-pipeline/backend/internal/postgres"
	mediationv1 "github.com/hennessy-cdr-pipeline/backend/proto/mediation/v1"
	"google.golang.org/grpc"
)

func main() {
	input := flag.String("input", "cdr_reports", "CSV-файл или каталог входящих CDR-файлов")
	subscribers := flag.String("subscribers", "data/subscribers.csv", "справочник абонентов")
	accepted := flag.String("accepted-dir", filepath.Join("mediation_result", "clean"), "каталог нормализованных записей")
	rejected := flag.String("rejected-dir", filepath.Join("mediation_result", "rejected"), "каталог отклонённых записей")
	watch := flag.String("watch", "", "общий каталог прогонов генератора")
	output := flag.String("result-dir", "mediation_result", "каталог результатов автоматического приёма")
	interval := flag.Duration("interval", 5*time.Second, "интервал между проверками каталога")
	listen := flag.String("listen", "127.0.0.1:50052", "адрес gRPC-сервера в режиме -watch")
	flag.Parse()
	if *watch != "" {
		url := os.Getenv("CDR_DATABASE_URL")
		if url == "" || *interval <= 0 {
			log.Fatal("-watch requires CDR_DATABASE_URL and a positive -interval")
		}
		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer stop()
		listener, err := net.Listen("tcp", *listen)
		if err != nil {
			log.Fatal(err)
		}
		server := grpc.NewServer()
		mediationv1.RegisterMediationServiceServer(server, service.New(postgres.MediationControl{DatabaseURL: url}))
		served := make(chan error, 1)
		go func() {
			served <- server.Serve(listener)
			stop()
		}()
		log.Printf("Mediation Service gRPC: %s", listener.Addr())
		worker := mediation.Importer{Input: *watch, Output: *output, Subscribers: *subscribers}
		for ctx.Err() == nil {
			if err := worker.Scan(ctx, url); err != nil {
				log.Print(err)
			}
			select {
			case <-ctx.Done():
			case <-time.After(*interval):
			}
		}
		server.GracefulStop()
		if err := <-served; err != nil && err != grpc.ErrServerStopped {
			log.Fatal(err)
		}
		return
	}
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
	failed := false
	for _, file := range files {
		result, err := mediation.ProcessFile(file, mediation.Options{SubscribersPath: *subscribers, AcceptedDir: *accepted, RejectedDir: *rejected})
		if err != nil {
			failed = true
			log.Printf("%s: %v", file, err)
			continue
		}
		if result.SkippedDuplicate {
			fmt.Printf("%s: пропущен (такой файл уже обработан), checksum=%s\n", result.File, result.Checksum)
			continue
		}
		fmt.Printf("%s: принято=%d отклонено=%d checksum=%s\n", result.File, result.Accepted, result.Rejected, result.Checksum)
	}
	if failed {
		os.Exit(1)
	}
}
