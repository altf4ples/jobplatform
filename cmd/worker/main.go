package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/altf4ples/jobplatform/internal/queue"
	"github.com/altf4ples/jobplatform/internal/storage"
	"github.com/altf4ples/jobplatform/internal/worker"
	"github.com/altf4ples/jobplatform/internal/worker/handlers"
)

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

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

	jobsStore := storage.NewJobs(db)

	reg := worker.NewRegistry()
	reg.Register("email.send", handlers.EmailSend(log))

	brokers := []string{os.Getenv("KAFKA_BROKERS")}
	if brokers[0] == "" {
		brokers = []string{"localhost:9092"}
	}
	consumer := queue.NewKafkaConsumer(brokers, "jobs", "job-workers")
	defer func() {
		if err := consumer.Close(); err != nil {
			log.Error("consumer close", "err", err)
		}
	}()

	handler := func(ctx context.Context, msg queue.Message) error {
		jobID, err := uuid.Parse(string(msg.Key))
		if err != nil {
			return fmt.Errorf("bad message key: %w", err)
		}

		job, err := jobsStore.GetByID(ctx, jobID)
		if err != nil {
			return fmt.Errorf("get job %s: %w", jobID, err)
		}

		h, err := reg.Get(job.Type)
		if err != nil {
			return fmt.Errorf("unknown type %q: %w", job.Type, err)
		}

		log := log.With("job_id", job.ID, "type", job.Type)
		log.Info("job received")

		execErr := func() (err error) {
			defer func() {
				if r := recover(); r != nil {
					err = fmt.Errorf("panic in handler: %v", r)
				}
			}()
			return h(ctx, job.Payload)
		}()

		if execErr != nil {
			log.Warn("job failed", "err", execErr)
			return execErr 
		}

		if err := jobsStore.MarkDone(ctx, job.ID); err != nil {
			log.Error("mark done", "err", err)
			return err 
		}

		log.Info("job done")
		return nil
	}

	log.Info("worker started", "brokers", brokers, "group", "job-workers")
	if err := consumer.Consume(ctx, "jobs", "job-workers", handler); err != nil {
		log.Error("consume", "err", err)
	}
	log.Info("worker stopped")
}