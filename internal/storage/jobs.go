package storage

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/altf4ples/jobplatform/internal/domain"
)

type Jobs struct {
	db *pgxpool.Pool
}

func NewJobs(db *pgxpool.Pool) *Jobs { return &Jobs{db: db} }

func (r *Jobs) MarkRunning(ctx context.Context, id uuid.UUID) error {
	tag, err := r.db.Exec(ctx, `
		UPDATE jobs SET status = 'running', started_at = NOW(), updated_at = NOW()
		WHERE id = $1 AND (status = 'pending' OR (status = 'running' AND started_at < NOW() - INTERVAL '2 minutes'))
	`, id)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("job %s is not runnable", id)
	}
	return nil
}

func (r *Jobs) MarkDone(ctx context.Context, id uuid.UUID) error {
	_, err := r.db.Exec(ctx, `
        UPDATE jobs
        SET status = 'done', last_error = NULL, scheduled_at = NULL, finished_at = NOW(), updated_at = NOW()
        WHERE id = $1
    `, id)
	return err
}

func (r *Jobs) GetByID(ctx context.Context, id uuid.UUID) (*domain.Job, error) {
	rows, err := r.db.Query(ctx, `
        SELECT id, type, payload, status, attempts, max_attempts,
               last_error, created_at, updated_at, started_at, finished_at, scheduled_at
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
			&j.LastError, &j.CreatedAt, &j.UpdatedAt, &j.StartedAt, &j.FinishedAt, &j.ScheduledAt,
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

func (r *Jobs) ScheduleRetry(ctx context.Context, id uuid.UUID, nextAt time.Time, errMsg string) error {
	return pgx.BeginFunc(ctx, r.db, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `
            UPDATE jobs
            SET status = 'pending',
                attempts = attempts + 1,
                scheduled_at = $2,
                last_error = $3,
                started_at = NULL,
                finished_at = NULL,
                updated_at = NOW()
            WHERE id = $1 AND status = 'running'
        `, id, nextAt, errMsg)
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 {
			return fmt.Errorf("job %s is not running; retry transition rejected", id)
		}

		rows, err := tx.Query(ctx, `
            SELECT id, type, payload, status, attempts, max_attempts,
                   last_error, created_at, updated_at, started_at, finished_at, scheduled_at
            FROM jobs WHERE id = $1
        `, id)
		if err != nil {
			return err
		}
		jobs, err := scanJobs(rows)
		if err != nil {
			return err
		}
		if len(jobs) == 0 {
			return fmt.Errorf("job %s not found after update", id)
		}
		payload, err := json.Marshal(jobs[0])
		if err != nil {
			return err
		}

		_, err = tx.Exec(ctx, `
            INSERT INTO outbox (id, aggregate_id, event_type, payload, delayed_until)
            VALUES ($1, $2, $3, $4, $5)
        `, uuid.New(), id, "job.retry", payload, nextAt)
		return err
	})
}

func (r *Jobs) MarkDead(ctx context.Context, id uuid.UUID, errMsg string) error {
	return pgx.BeginFunc(ctx, r.db, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `
			UPDATE jobs
			SET status = 'dead', attempts = attempts + 1, last_error = $2,
				finished_at = NOW(), updated_at = NOW()
			WHERE id = $1 AND status NOT IN ('dead', 'done')
		`, id, errMsg)
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 {
			return nil
		}
		_, err = tx.Exec(ctx, `
			INSERT INTO dead_letters (id, job_id, job_type, payload, attempts, max_attempts, reason)
			SELECT $1, id, type, payload, attempts, max_attempts, $2
			FROM jobs WHERE id = $3
			ON CONFLICT (job_id) DO NOTHING
		`, uuid.New(), errMsg, id)
		return err
	})
}
