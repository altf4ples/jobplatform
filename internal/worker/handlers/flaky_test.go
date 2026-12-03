package handlers

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"testing"
)

func TestFlakySendFailsTwiceThenSucceeds(t *testing.T) {
	h := FlakySend(slog.New(slog.NewTextHandler(io.Discard, nil)))
	for i := 1; i <= 2; i++ {
		if err := h(context.Background(), json.RawMessage(`{}`)); err == nil {
			t.Fatalf("attempt %d: expected simulated failure", i)
		}
	}
	if err := h(context.Background(), json.RawMessage(`{}`)); err != nil {
		t.Fatalf("third attempt should succeed: %v", err)
	}
}
