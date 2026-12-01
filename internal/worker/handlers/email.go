package handlers

import (
    "context"
    "encoding/json"
    "fmt"
    "log/slog"
    "time"
)

type EmailPayload struct {
    To      string `json:"to"`
    Subject string `json:"subject"`
    Body    string `json:"body"`
}

func EmailSend(log *slog.Logger) func(ctx context.Context, payload json.RawMessage) error {
    return func(ctx context.Context, payload json.RawMessage) error {
        var p EmailPayload
        if err := json.Unmarshal(payload, &p); err != nil {
            return fmt.Errorf("bad payload: %w", err)
        }
        if p.To == "" {
            return fmt.Errorf("empty recipient")
        }

        select {
        case <-time.After(20 * time.Second):
        case <-ctx.Done():
            return ctx.Err()
        }
        log.Info("email sent", "to", p.To, "subject", p.Subject)
        return nil
    }
}