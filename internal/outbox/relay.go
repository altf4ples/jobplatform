package outbox

import (
    "context"
    "log/slog"
    "time"

    "github.com/google/uuid"
    "github.com/jackc/pgx/v5/pgxpool"

    "github.com/altf4ples/jobplatform/internal/queue"
)

const TopicJobs = "jobs"

type Relay struct {
    db       *pgxpool.Pool
    producer queue.Producer
    log      *slog.Logger
    interval time.Duration
}

func NewRelay(db *pgxpool.Pool, producer queue.Producer, log *slog.Logger) *Relay {
    return &Relay{
        db:       db,
        producer: producer,
        log:      log,
        interval: 500 * time.Millisecond,
    }
}

func (r *Relay) Run(ctx context.Context) {
    ticker := time.NewTicker(r.interval)
    defer ticker.Stop()

    for {
        select {
        case <-ctx.Done():
            return
        case <-ticker.C:
            if err := r.processBatch(ctx); err != nil {
                r.log.Error("outbox relay batch", "err", err)
            }
        }
    }
}

func (r *Relay) processBatch(ctx context.Context) error {
    rows, err := r.db.Query(ctx, `
        SELECT id, aggregate_id, event_type, payload, attempts
        FROM outbox
        WHERE published_at IS NULL
        ORDER BY created_at
        LIMIT 50
        FOR UPDATE SKIP LOCKED
    `)
    if err != nil {
        return err
    }
    defer rows.Close()

    type outboxRow struct {
        ID          uuid.UUID
        AggregateID uuid.UUID
        EventType   string
        Payload     []byte
        Attempts    int
    }

    var batch []outboxRow
    for rows.Next() {
        var row outboxRow
        if err := rows.Scan(&row.ID, &row.AggregateID, &row.EventType, &row.Payload, &row.Attempts); err != nil {
            return err
        }
        batch = append(batch, row)
    }
    if err := rows.Err(); err != nil {
        return err
    }
    rows.Close()

    for _, row := range batch {
        msg := queue.Message{
            Key:   []byte(row.AggregateID.String()),
            Value: row.Payload,
            Headers: map[string]string{
                "event_type": row.EventType,
                "outbox_id":  row.ID.String(),
            },
        }

        if err := r.producer.Publish(ctx, TopicJobs, msg); err != nil {
            _, _ = r.db.Exec(ctx, `
                UPDATE outbox
                SET attempts = attempts + 1, last_error = $2
                WHERE id = $1
            `, row.ID, err.Error())
            r.log.Warn("outbox publish failed", "outbox_id", row.ID, "err", err)
            continue
        }

        if _, err := r.db.Exec(ctx, `
            UPDATE outbox SET published_at = NOW() WHERE id = $1
        `, row.ID); err != nil {
            r.log.Error("mark outbox published", "outbox_id", row.ID, "err", err)
        }
    }

    return nil
}