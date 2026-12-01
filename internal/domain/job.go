package domain

import (
    "encoding/json"
    "time"

    "github.com/google/uuid"
)

type Status string

const (
    StatusPending Status = "pending"
    StatusRunning Status = "running"
    StatusDone    Status = "done"
    StatusFailed  Status = "failed"
)

type Job struct {
    ID          uuid.UUID       `json:"id"`
    Type        string          `json:"type"`
    Payload     json.RawMessage `json:"payload"`
    Status      Status          `json:"status"`
    Attempts    int             `json:"attempts"`
    MaxAttempts int             `json:"max_attempts"`
    LastError   *string         `json:"last_error,omitempty"`
    CreatedAt   time.Time       `json:"created_at"`
    UpdatedAt   time.Time       `json:"updated_at"`
    StartedAt   *time.Time      `json:"started_at,omitempty"`
    FinishedAt  *time.Time      `json:"finished_at,omitempty"`
}

func NewJob(jobType string, payload json.RawMessage, maxAttempts int) *Job {
    now := time.Now().UTC()
    return &Job{
        ID:          uuid.New(),
        Type:        jobType,
        Payload:     payload,
        Status:      StatusPending,
        MaxAttempts: maxAttempts,
        CreatedAt:   now,
        UpdatedAt:   now,
    }
}