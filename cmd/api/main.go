package main

import (
	"context"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/altf4ples/jobplatform/internal/httpapi"
	"github.com/altf4ples/jobplatform/internal/outbox"
	"github.com/altf4ples/jobplatform/internal/queue"
	"github.com/altf4ples/jobplatform/internal/storage"
)

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	// --- PostgreSQL ---
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		log.Error("DATABASE_URL is not set")
		os.Exit(1)
	}

	db, err := pgxpool.New(ctx, dsn)
	if err != nil {
		log.Error("pg connect", "err", err)
		os.Exit(1)
	}
	defer db.Close()

	pingCtx, cancelPing := context.WithTimeout(ctx, 5*time.Second)
	if err := db.Ping(pingCtx); err != nil {
		log.Error("pg ping", "err", err)
		cancelPing()
		os.Exit(1)
	}
	cancelPing()

	brokers := []string{os.Getenv("KAFKA_BROKERS")}
	if brokers[0] == "" {
		brokers = []string{"localhost:9092"}
	}
	producer := queue.NewKafkaProducer(brokers)
	defer func() {
		if err := producer.Close(); err != nil {
			log.Error("producer close", "err", err)
		}
	}()

	relay := outbox.NewRelay(db, producer, log)
	go relay.Run(ctx)

	h := httpapi.NewJobsHandler(storage.NewJobs(db))

	mux := http.NewServeMux()
	mux.HandleFunc("POST /jobs", h.Create)
	mux.HandleFunc("GET /jobs/{id}", h.Get)
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})

	srv := &http.Server{Addr: ":8080", Handler: mux}

	go func() {
		log.Info("api listening", "addr", srv.Addr)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Error("listen", "err", err)
		}
	}()

	<-ctx.Done()
	log.Info("shutting down api")

	shutdownCtx, cancelShutdown := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancelShutdown()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		log.Error("http shutdown", "err", err)
	}
	log.Info("api stopped")
}