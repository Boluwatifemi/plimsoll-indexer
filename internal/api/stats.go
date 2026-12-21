package api

import (
	"encoding/json"
	"net/http"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/store"
)

type StatsResponse struct {
	TotalAssets    int64 `json:"total_assets"`
	TotalReporters int64 `json:"total_reporters"`
	TotalReports   int64 `json:"total_reports"`
}

func handleGetStats(s *store.Store) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context()
		stats, err := s.GetStats(ctx)
		if err != nil {
			writeError(w, r, http.StatusInternalServerError, "internal error", err)
			return
		}
		resp := StatsResponse{
			TotalAssets:    stats.TotalAssets,
			TotalReporters: stats.TotalReporters,
			TotalReports:   stats.TotalReports,
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(w).Encode(resp)
	}
}
