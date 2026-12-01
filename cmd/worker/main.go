package main

import (
    "context"
    "log/slog"
    "os"
    "os/signal"
    "syscall"

    "github.com/jackc/pgx/v5/pgxpool"

    "github.com/altf4ples/jobplatform/internal/storage"
    "github.com/altf4ples/jobplatform/internal/worker"
    "github.com/altf4ples/jobplatform/internal/worker/handlers"
)

func main() {
    log := slog.New(slog.NewJSONHandler(os.Stdout, nil))

    ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
    defer stop()

    db, err := pgxpool.New(ctx, os.Getenv("DATABASE_URL"))
    if err != nil {
        log.Error("pg connect", "err", err)
        os.Exit(1)
    }
    defer db.Close()

    reg := worker.NewRegistry()
    reg.Register("email.send", handlers.EmailSend(log))

    pool := worker.NewPool(storage.NewJobs(db), reg, log, 5)
    if err := pool.Run(ctx); err != nil {
        log.Error("pool run", "err", err)
    }
    log.Info("worker stopped")
}