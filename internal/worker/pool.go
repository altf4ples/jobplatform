package worker

import (
    "context"
    "fmt"
    "log/slog"
    "sync"
    "time"

    "github.com/altf4ples/jobplatform/internal/domain"
    "github.com/altf4ples/jobplatform/internal/storage"
)

type Pool struct {
    concurrency int
    pollEvery   time.Duration
    handlerTTL  time.Duration

    jobs     *storage.Jobs
    registry *Registry
    log      *slog.Logger
}

func NewPool(jobs *storage.Jobs, reg *Registry, log *slog.Logger, concurrency int) *Pool {
    return &Pool{
        concurrency: concurrency,
        pollEvery:   500 * time.Millisecond,
        handlerTTL:  30 * time.Second,
        jobs:        jobs,
        registry:    reg,
        log:         log,
    }
}

func (p *Pool) Run(ctx context.Context) error {
    sem := make(chan struct{}, p.concurrency)
    var wg sync.WaitGroup

    ticker := time.NewTicker(p.pollEvery)
    defer ticker.Stop()

    for {
        select {
        case <-ctx.Done():
            p.log.Info("worker shutting down, waiting for in-flight jobs")
            wg.Wait()
            return nil
        case <-ticker.C:
        }

        free := p.concurrency - len(sem)
        if free <= 0 {
            continue
        }

        jobs, err := p.jobs.ClaimPending(ctx, free)
        if err != nil {
            p.log.Error("claim jobs", "err", err)
            continue
        }

        for _, job := range jobs {
            sem <- struct{}{}
            wg.Add(1)
            go func(j *domain.Job) {
                defer wg.Done()
                defer func() { <-sem }()
                p.handle(ctx, j)
            }(job)
        }
    }
}

func (p *Pool) handle(ctx context.Context, job *domain.Job) {
    log := p.log.With("job_id", job.ID, "type", job.Type)

    handler, err := p.registry.Get(job.Type)
    if err != nil {
        log.Error("no handler", "err", err)
        p.fail(ctx, job, err)
        return
    }

    hctx, cancel := context.WithTimeout(ctx, p.handlerTTL)
    defer cancel()

    execErr := func() (err error) {
        defer func() {
            if r := recover(); r != nil {
                err = fmt.Errorf("panic: %v", r)
            }
        }()
        return handler(hctx, job.Payload)
    }()

    if execErr != nil {
        log.Warn("job failed", "err", execErr)
        p.fail(ctx, job, execErr)
        return
    }

    if err := p.jobs.MarkDone(context.WithoutCancel(ctx), job.ID); err != nil {
        log.Error("mark done", "err", err)
        return
    }
    log.Info("job done")
}

func (p *Pool) fail(ctx context.Context, job *domain.Job, err error) {
    if mErr := p.jobs.MarkFailed(context.WithoutCancel(ctx), job.ID, err.Error()); mErr != nil {
        p.log.Error("mark failed", "job_id", job.ID, "err", mErr)
    }
}