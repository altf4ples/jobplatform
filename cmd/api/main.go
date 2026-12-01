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
    "github.com/altf4ples/jobplatform/internal/storage"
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

    h := httpapi.NewJobsHandler(storage.NewJobs(db))

    mux := http.NewServeMux()
    mux.HandleFunc("POST /jobs", h.Create)
    mux.HandleFunc("GET /jobs/{id}", h.Get)
    mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(200) })

    srv := &http.Server{Addr: ":8080", Handler: mux}

    go func() {
        log.Info("api listening", "addr", srv.Addr)
        if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
            log.Error("listen", "err", err)
        }
    }()

    <-ctx.Done()
    shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
    defer cancel()
    _ = srv.Shutdown(shutdownCtx)
}