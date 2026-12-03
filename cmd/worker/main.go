package main

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"

	"github.com/altf4ples/jobplatform/internal/backoff"
	"github.com/altf4ples/jobplatform/internal/domain"
	"github.com/altf4ples/jobplatform/internal/idempotency"
	"github.com/altf4ples/jobplatform/internal/observability"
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
	metrics := &observability.Metrics{}
	metricsMux := http.NewServeMux()
	metricsMux.Handle("GET /metrics", metrics.Handler())
	metricsMux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	metricsServer := &http.Server{Addr: ":9090", Handler: metrics.Middleware(metricsMux), ReadHeaderTimeout: 5 * time.Second}
	go func() {
		if err := metricsServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Error("worker metrics server", "err", err)
		}
	}()

	redisURL := os.Getenv("REDIS_URL")
	if redisURL == "" {
		redisURL = "redis://localhost:6379/0"
	}
	redisOptions, err := redis.ParseURL(redisURL)
	if err != nil {
		log.Error("invalid REDIS_URL", "err", err)
		os.Exit(1)
	}
	rdb := redis.NewClient(redisOptions)
	defer func() {
		if err := rdb.Close(); err != nil {
			log.Error("redis close", "err", err)
		}
	}()

	rpingCtx, cancelRping := context.WithTimeout(ctx, 5*time.Second)
	if err := rdb.Ping(rpingCtx).Err(); err != nil {
		log.Warn("redis unavailable; continuing without cache", "err", err)
	}
	cancelRping()

	idem := idempotency.NewStore(rdb)

	reg := worker.NewRegistry()
	reg.Register("email.send", handlers.EmailSend(log))
	reg.Register("email.flaky", handlers.FlakySend(log))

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
			log.Error("bad message key, skipping", "key", string(msg.Key), "err", err)
			return nil
		}

		job, err := jobsStore.GetByID(ctx, jobID)
		if err != nil {
			return fmt.Errorf("get job %s: %w", jobID, err)
		}

		log := log.With("job_id", job.ID, "type", job.Type, "attempt", job.Attempts+1)

		if job.Status == domain.StatusDone || job.Status == domain.StatusDead {
			log.Info("skip: terminal status", "status", job.Status)
			return nil
		}

		if done, rErr := idem.IsProcessed(ctx, job.ID.String()); rErr == nil && done {
			log.Info("skip: already processed (redis)")
			return nil
		}

		if job.ScheduledAt != nil && job.ScheduledAt.After(time.Now()) {
			log.Info("skip: premature delivery", "scheduled_at", job.ScheduledAt)
			return nil
		}

		h, hErr := reg.Get(job.Type)
		if hErr != nil {
			if mErr := jobsStore.MarkDead(ctx, job.ID, "unknown job type: "+job.Type); mErr != nil {
				return fmt.Errorf("mark dead %s: %w", job.ID, mErr)
			}
			metrics.JobsDead.Add(1)
			log.Error("unknown job type, marked dead")
			return nil
		}

		if err := jobsStore.MarkRunning(ctx, job.ID); err != nil {
			return fmt.Errorf("mark running %s: %w", job.ID, err)
		}
		log.Info("job starting")

		execErr := func() (err error) {
			defer func() {
				if r := recover(); r != nil {
					err = fmt.Errorf("panic in handler: %v", r)
				}
			}()
			jobCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
			defer cancel()
			return h(jobCtx, job.Payload)
		}()

		if execErr != nil {
			if job.Attempts+1 >= job.MaxAttempts {
				if mErr := jobsStore.MarkDead(ctx, job.ID, execErr.Error()); mErr != nil {
					return fmt.Errorf("mark dead %s: %w", job.ID, mErr)
				}
				metrics.JobsDead.Add(1)
				log.Error("job dead (retries exhausted)", "err", execErr)
				return nil
			}

			nextAt := time.Now().Add(backoff.Exponential(job.Attempts + 1))
			if sErr := jobsStore.ScheduleRetry(ctx, job.ID, nextAt, execErr.Error()); sErr != nil {
				return fmt.Errorf("schedule retry %s: %w", job.ID, sErr)
			}
			metrics.JobsRetried.Add(1)
			log.Warn("job failed, retry scheduled", "err", execErr, "next_at", nextAt)
			return nil
		}

		if mErr := jobsStore.MarkDone(ctx, job.ID); mErr != nil {
			return fmt.Errorf("mark done %s: %w", job.ID, mErr)
		}
		if rErr := idem.MarkProcessed(ctx, job.ID.String(), 24*time.Hour); rErr != nil {
			log.Warn("mark processed (redis)", "err", rErr)
		}

		metrics.JobsSucceeded.Add(1)
		log.Info("job done")
		return nil
	}

	log.Info("worker started", "brokers", brokers, "group", "job-workers")
	if err := consumer.Consume(ctx, "jobs", "job-workers", handler); err != nil {
		log.Error("consume", "err", err)
	}
	shutdownCtx, cancelMetrics := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancelMetrics()
	if err := metricsServer.Shutdown(shutdownCtx); err != nil {
		log.Error("worker metrics shutdown", "err", err)
	}
	log.Info("worker stopped")
}
