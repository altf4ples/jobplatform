package handlers

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"sync"
)

func FlakySend(log *slog.Logger) func(ctx context.Context, payload json.RawMessage) error {
	var (
		attempts int
		mu       sync.Mutex
	)
	return func(ctx context.Context, payload json.RawMessage) error {
		mu.Lock()
		attempts++
		n := attempts
		mu.Unlock()

		if n <= 2 {
			log.Warn("flaky: simulate failure", "attempt", n)
			return fmt.Errorf("flaky failure %d", n)
		}
		log.Info("flaky: success", "attempt", n)
		return nil
	}
}
