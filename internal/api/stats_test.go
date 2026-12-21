package api

import (
	"testing"
	"github.com/plimsoll-protocol/plimsoll-indexer/internal/store"
)

func openTestStore(t *testing.T) *store.Store {
	return nil
}

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestHandleGetStats(t *testing.T) {
	store := openTestStore(t)
	handler := handleGetStats(store)

	req := httptest.NewRequest(http.MethodGet, "/v1/stats", nil)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusOK)
	}

	var resp StatsResponse
	if err := json.NewDecoder(rec.Body).Decode(&resp); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if resp.TotalAssets != 0 || resp.TotalReporters != 0 || resp.TotalReports != 0 {
		t.Errorf("unexpected stats values: %+v", resp)
	}
}
