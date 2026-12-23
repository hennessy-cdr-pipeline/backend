package main

import (
	"context"
	"flag"
	"log"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/hennessy-cdr-pipeline/backend/internal/generator/service"
	"github.com/hennessy-cdr-pipeline/backend/internal/postgres"
	generatorv1 "github.com/hennessy-cdr-pipeline/backend/proto/generator/v1"
	"google.golang.org/grpc"
)

func main() {
	addr := flag.String("listen", "127.0.0.1:50051", "адрес gRPC-сервера")
	outDir := flag.String("out-dir", "cdr_output", "корневой каталог CDR-файлов")
	subscribers := flag.String("subscribers", "data/subscribers.csv", "путь к справочнику абонентов")
	flag.Parse()
	databaseURL := os.Getenv("CDR_DATABASE_URL")
	if databaseURL == "" {
		log.Fatal("укажите CDR_DATABASE_URL")
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	startupCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	owner, err := postgres.Open(startupCtx, databaseURL)
	if err != nil {
		log.Fatal(err)
	}
	defer owner.Close(context.Background())
	if err := owner.LockGeneratorService(startupCtx); err != nil {
		log.Fatal(err)
	}
	if err := owner.SeedCatalog(startupCtx, *subscribers); err != nil {
		log.Fatal(err)
	}
	cancel()

	listener, err := net.Listen("tcp", *addr)
	if err != nil {
		log.Fatal(err)
	}
	server := grpc.NewServer()
	generator := service.New(ctx, postgres.ServiceRuns{DatabaseURL: databaseURL}, *outDir, *subscribers)
	generatorv1.RegisterGeneratorServiceServer(server, generator)
	stopped := make(chan struct{})
	go func() {
		<-ctx.Done()
		server.GracefulStop()
		close(stopped)
	}()
	log.Printf("Generator Service gRPC: %s", listener.Addr())
	err = server.Serve(listener)
	stop()
	<-stopped
	generator.Wait()
	if err != nil && err != grpc.ErrServerStopped {
		log.Print(err)
		os.Exit(1)
	}
}
