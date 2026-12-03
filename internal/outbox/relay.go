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
const batchSize = 50

type Relay struct {
	db       *pgxpool.Pool
	producer queue.Producer
	log      *slog.Logger
	interval time.Duration
}

func NewRelay(db *pgxpool.Pool, producer queue.Producer, log *slog.Logger) *Relay {
	return &Relay{db: db, producer: producer, log: log, interval: 500 * time.Millisecond}
}

func (r *Relay) Run(ctx context.Context) {
	ticker := time.NewTicker(r.interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := r.processBatch(ctx); err != nil && ctx.Err() == nil {
				r.log.Error("outbox relay batch", "err", err)
			}
		}
	}
}

type outboxRow struct {
	ID          uuid.UUID
	AggregateID uuid.UUID
	EventType   string
	Payload     []byte
}

func (r *Relay) processBatch(ctx context.Context) error {
	tx, err := r.db.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	rows, err := tx.Query(ctx, `
		SELECT id, aggregate_id, event_type, payload
		FROM outbox
		WHERE published_at IS NULL AND delayed_until <= NOW()
		ORDER BY delayed_until, created_at
		LIMIT $1
		FOR UPDATE SKIP LOCKED`, batchSize)
	if err != nil {
		return err
	}
	var batch []outboxRow
	for rows.Next() {
		var row outboxRow
		if err := rows.Scan(&row.ID, &row.AggregateID, &row.EventType, &row.Payload); err != nil {
			rows.Close()
			return err
		}
		batch = append(batch, row)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return err
	}
	rows.Close()

	for _, row := range batch {
		msg := queue.Message{Key: []byte(row.AggregateID.String()), Value: row.Payload,
			Headers: map[string]string{"event_type": row.EventType, "outbox_id": row.ID.String()}}
		if err := r.producer.Publish(ctx, TopicJobs, msg); err != nil {
			if _, dbErr := tx.Exec(ctx, `UPDATE outbox SET attempts = attempts + 1, last_error = $2, delayed_until = NOW() + LEAST(INTERVAL '5 minutes', INTERVAL '1 second' * power(2, LEAST(attempts, 8))) WHERE id = $1`, row.ID, err.Error()); dbErr != nil {
				return dbErr
			}
			r.log.Warn("outbox publish failed", "outbox_id", row.ID, "err", err)
			continue
		}
		if _, err := tx.Exec(ctx, `UPDATE outbox SET published_at = NOW(), last_error = NULL WHERE id = $1`, row.ID); err != nil {
			return err
		}
	}
	return tx.Commit(ctx)
}
