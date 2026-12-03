package backoff

import (
	"testing"
	"time"
)

func TestExponentialIsPositiveAndIncreasingWithinJitterBounds(t *testing.T) {
	for attempt := 1; attempt <= 8; attempt++ {
		got := Exponential(attempt)
		base := 5 * time.Second * time.Duration(1<<(attempt-1))
		if base > 5*time.Minute {
			base = 5 * time.Minute
		}
		if got < time.Duration(float64(base)*0.8) || got > time.Duration(float64(base)*1.2) {
			t.Fatalf("attempt %d: duration %s outside jitter bounds for %s", attempt, got, base)
		}
	}
}

func TestExponentialClampsInvalidAttemptAndMaximum(t *testing.T) {
	for _, attempt := range []int{-10, 0, 1} {
		got := Exponential(attempt)
		if got < 4*time.Second || got > 6*time.Second {
			t.Fatalf("attempt %d: got %s", attempt, got)
		}
	}
	got := Exponential(100)
	if got < 4*time.Minute || got > 6*time.Minute {
		t.Fatalf("max backoff got %s", got)
	}
}
