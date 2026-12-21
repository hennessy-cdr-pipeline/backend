package main

import (
	"context"
	"errors"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/hennessy-cdr-pipeline/backend/internal/reporting"
	gen "github.com/hennessy-cdr-pipeline/backend/proto/generator/v1"
	med "github.com/hennessy-cdr-pipeline/backend/proto/mediation/v1"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func setting(name, fallback string) string {
	if value := os.Getenv(name); value != "" {
		return value
	}
	return fallback
}

func main() {
	cfg, err := reporting.ParseConfig(flag.CommandLine, os.Args[1:])
	if err != nil {
		log.Fatal(err)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	db, err := pgxpool.New(ctx, cfg.DatabaseURL)
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()
	transport := grpc.WithTransportCredentials(insecure.NewCredentials())
	g, err := grpc.NewClient(setting("CDR_GENERATOR_ADDR", "127.0.0.1:50051"), transport)
	if err != nil {
		log.Fatal(err)
	}
	defer g.Close()
	m, err := grpc.NewClient(setting("CDR_MEDIATION_ADDR", "127.0.0.1:50052"), transport)
	if err != nil {
		log.Fatal(err)
	}
	defer m.Close()
	pipeline := reporting.Pipeline{
		Generator: gen.NewGeneratorServiceClient(g),
		Mediation: med.NewMediationServiceClient(m),
		OutputDir: setting("CDR_OUTPUT_DIR", "cdr_output"),
	}
	srv := &http.Server{
		Addr:              cfg.ListenAddr,
		Handler:           reporting.HandlerWithPipeline(db, pipeline),
		ReadHeaderTimeout: 5 * time.Second,
		WriteTimeout:      20 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	done := make(chan error, 1)
	go func() { done <- srv.ListenAndServe() }()
	log.Printf("Reporting HTTP: %s", srv.Addr)
	select {
	case err := <-done:
		if !errors.Is(err, http.ErrServerClosed) {
			log.Fatal(err)
		}
	case <-ctx.Done():
		shutdown, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		if err := srv.Shutdown(shutdown); err != nil {
			log.Print(err)
		}
	}
}
