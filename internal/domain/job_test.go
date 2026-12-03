package domain

import (
	"encoding/json"
	"testing"

	"github.com/google/uuid"
)

func TestNewJobDefaults(t *testing.T) {
	payload := json.RawMessage(`{"to":"worker@example.com"}`)
	job := NewJob("email.send", payload, 3)
	if job.ID == uuid.Nil {
		t.Fatal("expected generated id")
	}
	if job.Type != "email.send" || job.Status != StatusPending || job.MaxAttempts != 3 {
		t.Fatalf("unexpected job: %+v", job)
	}
	if string(job.Payload) != string(payload) {
		t.Fatalf("payload changed: %s", job.Payload)
	}
	if job.CreatedAt.IsZero() || !job.CreatedAt.Equal(job.UpdatedAt) {
		t.Fatal("timestamps should be initialized equally")
	}
}
