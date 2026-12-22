package api

import (
	"context"
	"net/http"
	"time"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/store"
)

// connectionCheckTimeout bounds one check, so a database that accepts
// connections but never answers is reported instead of hanging the probe.
const connectionCheckTimeout = 2 * time.Second

// connectionChecker is optional on Reader: a store without it answers 501.
type connectionChecker interface {
	CheckConnection(ctx context.Context) (store.ConnectionHealth, error)
}

type poolJSON struct {
	Max   int32 `json:"max_connections"`
	Open  int32 `json:"open_connections"`
	InUse int32 `json:"in_use_connections"`
	Idle  int32 `json:"idle_connections"`
}

// connectionHealth reports whether Postgres answers, and nothing else: unlike
// /healthz it does not depend on ingest progress (#362).
func (s *Server) connectionHealth(w http.ResponseWriter, r *http.Request) {
	checker, ok := s.Store.(connectionChecker)
	if !ok {
		writeError(w, http.StatusNotImplemented, codeUnsupportedByStore, "connection checks are not supported by the configured store")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), connectionCheckTimeout)
	defer cancel()
	h, err := checker.CheckConnection(ctx)
	latency := float64(h.Latency.Microseconds()) / 1000
	pool := poolJSON(h.Pool)
	w.Header().Set("Cache-Control", "no-store")
	if err != nil {
		// The cause can name the database host, so it is logged, not returned.
		s.Log.Error("database connection check failed", "err", err)
		writeErrorDetails(w, http.StatusServiceUnavailable, codeDBUnavailable, "database is unavailable",
			map[string]any{"latency_ms": latency, "pool": pool})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"status": "ok", "latency_ms": latency, "pool": pool})
}
