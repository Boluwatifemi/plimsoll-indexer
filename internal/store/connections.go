package store

import (
	"context"
	"fmt"
	"time"
)

// ConnectionStats describes the Postgres connection pool.
type ConnectionStats struct {
	Max   int32
	Open  int32
	InUse int32
	Idle  int32
}

// ConnectionHealth is the result of one CheckConnection.
type ConnectionHealth struct {
	// Latency is how long the check took, including any wait for a free
	// connection.
	Latency time.Duration
	// Pool is the pool as it was before the check took a connection.
	Pool ConnectionStats
}

// CheckConnection runs a query on a pooled connection (#362). The result is
// filled in on failure too: a full pool explains a timeout.
func (s *Store) CheckConnection(ctx context.Context) (ConnectionHealth, error) {
	defer measureQuery("check_connection")()
	st := s.pool.Stat()
	h := ConnectionHealth{Pool: ConnectionStats{
		Max:   st.MaxConns(),
		Open:  st.TotalConns(),
		InUse: st.AcquiredConns(),
		Idle:  st.IdleConns(),
	}}
	start := time.Now()
	var one int
	err := s.pool.QueryRow(ctx, `SELECT 1`).Scan(&one)
	h.Latency = time.Since(start)
	if err != nil {
		return h, fmt.Errorf("check database connection: %w", err)
	}
	return h, nil
}
