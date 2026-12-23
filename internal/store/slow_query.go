package store

import (
	"context"
	"log"
	"time"
)

type SlowQueryLogger struct {
	Threshold time.Duration
}

func NewSlowQueryLogger(threshold time.Duration) *SlowQueryLogger {
	return &SlowQueryLogger{Threshold: threshold}
}

func (s *SlowQueryLogger) TraceQuery(ctx context.Context, query string, start time.Time, err error) {
	duration := time.Since(start)
	if duration >= s.Threshold {
		log.Printf("[WARN] slow query detected (duration=%v): %s", duration, query)
	}
}
