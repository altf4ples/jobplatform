package handlers

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"strings"
	"testing"
)

func TestEmailSendRejectsInvalidPayload(t *testing.T) {
	h := EmailSend(slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err := h(context.Background(), json.RawMessage(`{`)); err == nil || !strings.Contains(err.Error(), "bad payload") {
		t.Fatalf("expected bad payload error, got %v", err)
	}
}

func TestEmailSendRequiresRecipient(t *testing.T) {
	h := EmailSend(slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err := h(context.Background(), json.RawMessage(`{"subject":"hello"}`)); err == nil || err.Error() != "empty recipient" {
		t.Fatalf("expected empty recipient error, got %v", err)
	}
}
