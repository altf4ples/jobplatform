package backoff

import (
	"math/rand"
	"time"
)

func Exponential(attempt int) time.Duration {
	if attempt < 1 {
		attempt = 1
	}
	base := 5 * time.Second
	d := base
	for i := 1; i < attempt; i++ {
		d *= 2
		if d >= 5*time.Minute {
			d = 5 * time.Minute
			break
		}
	}
	jitter := time.Duration(float64(d) * (rand.Float64()*0.4 - 0.2))
	return d + jitter
}
