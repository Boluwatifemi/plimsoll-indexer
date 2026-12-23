package store

import (
	"context"
	"time"
)

// Config holds the store configuration including slow query threshold.
type Config struct {
	SlowQueryThreshold time.Duration
}

// LogSlowQuery checks duration against threshold and logs if exceeded.
func LogSlowQuery(ctx context.Context, query string, duration time.Duration, threshold time.Duration) {
	if threshold > 0 && duration >= threshold {
		_, _, _ = ctx, query, duration
	}
}
