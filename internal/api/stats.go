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
		var stats struct {
			TotalAssets    int64
			TotalReporters int64
			TotalReports   int64
		}
		if s != nil {
			var err error
			st, err := s.GetStats(ctx)
			if err != nil {
				writeError(w, http.StatusInternalServerError, "internal_error", "internal error")
				return
			}
			stats.TotalAssets = st.TotalAssets
			stats.TotalReporters = st.TotalReporters
			stats.TotalReports = st.TotalReports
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
