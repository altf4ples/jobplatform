package storage

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/altf4ples/jobplatform/internal/domain"
)

type Jobs struct {
    db *pgxpool.Pool
}

func NewJobs(db *pgxpool.Pool) *Jobs { return &Jobs{db: db} }

func (r *Jobs) Create(ctx context.Context, j *domain.Job) error {
    _, err := r.db.Exec(ctx, `
        INSERT INTO jobs (id, type, payload, status, max_attempts, created_at, updated_at)
        VALUES ($1, $2, $3, $4, $5, $6, $7)
    `, j.ID, j.Type, j.Payload, j.Status, j.MaxAttempts, j.CreatedAt, j.UpdatedAt)
    return err
}

func (r *Jobs) ClaimPending(ctx context.Context, limit int) ([]*domain.Job, error) {
    rows, err := r.db.Query(ctx, `
        UPDATE jobs
        SET status = 'running',
            started_at = NOW(),
            updated_at = NOW()
        WHERE id IN (
            SELECT id FROM jobs
            WHERE status = 'pending'
               OR (status = 'running' AND started_at < NOW() - INTERVAL '5 minutes')
            ORDER BY created_at
            LIMIT $1
            FOR UPDATE SKIP LOCKED
        )
        RETURNING id, type, payload, status, attempts, max_attempts,
                  last_error, created_at, updated_at, started_at, finished_at
    `, limit)
    if err != nil {
        return nil, err
    }
    return scanJobs(rows)
}

func (r *Jobs) MarkDone(ctx context.Context, id uuid.UUID) error {
    _, err := r.db.Exec(ctx, `
        UPDATE jobs
        SET status = 'done', finished_at = NOW(), updated_at = NOW()
        WHERE id = $1
    `, id)
    return err
}

func (r *Jobs) MarkFailed(ctx context.Context, id uuid.UUID, errMsg string) error {
    _, err := r.db.Exec(ctx, `
        UPDATE jobs
        SET status = 'failed',
            attempts = attempts + 1,
            last_error = $2,
            finished_at = NOW(),
            updated_at = NOW()
        WHERE id = $1
    `, id, errMsg)
    return err
}

func (r *Jobs) GetByID(ctx context.Context, id uuid.UUID) (*domain.Job, error) {
    rows, err := r.db.Query(ctx, `
        SELECT id, type, payload, status, attempts, max_attempts,
               last_error, created_at, updated_at, started_at, finished_at
        FROM jobs WHERE id = $1
    `, id)
    if err != nil {
        return nil, err
    }
    jobs, err := scanJobs(rows)
    if err != nil {
        return nil, err
    }
    if len(jobs) == 0 {
        return nil, pgx.ErrNoRows
    }
    return jobs[0], nil
}

func scanJobs(rows pgx.Rows) ([]*domain.Job, error) {
    defer rows.Close()
    var out []*domain.Job
    for rows.Next() {
        var j domain.Job
        if err := rows.Scan(
            &j.ID, &j.Type, &j.Payload, &j.Status, &j.Attempts, &j.MaxAttempts,
            &j.LastError, &j.CreatedAt, &j.UpdatedAt, &j.StartedAt, &j.FinishedAt,
        ); err != nil {
            return nil, err
        }
        out = append(out, &j)
    }
    return out, rows.Err()
}

func (r *Jobs) CreateWithOutbox(ctx context.Context, j *domain.Job) error {
	return pgx.BeginFunc(ctx, r.db, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `
			INSERT INTO jobs (id, type, payload, status, max_attempts, created_at, updated_at)
			VALUES ($1, $2, $3, $4, $5, $6, $7)
		`, j.ID, j.Type, j.Payload, j.Status, j.MaxAttempts, j.CreatedAt, j.UpdatedAt)
		if err != nil {
			return err
		}
		outboxPayload, err := json.Marshal(j)
		if err != nil {
			return err
		}

		_, err = tx.Exec(ctx, `
			INSERT INTO outbox (id, aggregate_id, event_type, payload)
			VALUES ($1, $2, $3, $4)
		`, uuid.New(), j.ID, "job.created", outboxPayload)
		return err
	})
}

var _ = errors.New