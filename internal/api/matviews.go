package api

import (
	"context"
	"errors"
	"net/http"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/store"
)

// Materialized view administration for operators.

type materializedViewAdmin interface {
	MaterializedViews(ctx context.Context) ([]store.MaterializedView, error)
	RefreshMaterializedView(ctx context.Context, name string, concurrently bool, trigger string) (store.ViewRefresh, error)
}

const (
	codeInvalidConcurrently          = "invalid_concurrently"
	codeOpsNotConfigured             = "ops_not_configured"
	codeViewNotFound                 = "materialized_view_not_found"
	codeRefreshInProgress            = "refresh_in_progress"
	codeConcurrentRefreshUnsupported = "concurrent_refresh_unsupported"
)

// refreshTrigger is what an API-requested rebuild is recorded as.
const refreshTrigger = "api"

// requireOpsAdmin admits operations requests carrying the administrator
// bearer token (WEBHOOK_ADMIN_TOKEN). It writes the refusal itself.
func (s *Server) requireOpsAdmin(w http.ResponseWriter, r *http.Request) bool {
	if s.WebhookAdminToken == "" {
		writeError(w, http.StatusServiceUnavailable, codeOpsNotConfigured, "operations endpoints need WEBHOOK_ADMIN_TOKEN to be set")
		return false
	}
	token, ok := bearerToken(r)
	if !ok || !sameToken(token, s.WebhookAdminToken) {
		w.Header().Set("WWW-Authenticate", "Bearer")
		writeError(w, http.StatusUnauthorized, codeUnauthorized, "unauthorized")
		return false
	}
	return true
}

// listMaterializedViews reports each materialized view with its size, whether
// it can be refreshed concurrently, and its last manual rebuild.
func (s *Server) listMaterializedViews(w http.ResponseWriter, r *http.Request) {
	if !s.requireOpsAdmin(w, r) {
		return
	}
	admin, ok := s.Store.(materializedViewAdmin)
	if !ok {
		s.notImplemented(w)
		return
	}
	views, err := admin.MaterializedViews(r.Context())
	if err != nil {
		s.fail(w, err)
		return
	}
	if views == nil {
		views = []store.MaterializedView{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"materialized_views": views})
}

// refreshMaterializedView rebuilds one materialized view on demand, for when
// an operator has changed the underlying rows outside ingestion (a manual fix,
// a restore) and does not want to wait for the next ingest batch.
func (s *Server) refreshMaterializedView(w http.ResponseWriter, r *http.Request) {
	if !s.requireOpsAdmin(w, r) {
		return
	}
	admin, ok := s.Store.(materializedViewAdmin)
	if !ok {
		s.notImplemented(w)
		return
	}
	concurrently, ok := parseOptionalBool(w, r, "concurrently", codeInvalidConcurrently)
	if !ok {
		return
	}
	name := r.PathValue("name")
	refresh, err := admin.RefreshMaterializedView(r.Context(), name, concurrently != nil && *concurrently, refreshTrigger)
	switch {
	case errors.Is(err, store.ErrNotFound):
		writeErrorDetails(w, http.StatusNotFound, codeViewNotFound,
			"no materialized view with that name", map[string]any{"name": name})
		return
	case errors.Is(err, store.ErrRefreshInProgress):
		writeError(w, http.StatusConflict, codeRefreshInProgress, "a refresh of this view is already running")
		return
	case errors.Is(err, store.ErrConcurrentRefreshUnsupported):
		writeError(w, http.StatusBadRequest, codeConcurrentRefreshUnsupported,
			"this view has no unique index or is not populated; refresh it without concurrently=true")
		return
	case err != nil:
		s.fail(w, err)
		return
	}
	if s.Log != nil {
		s.Log.Info("materialized view refreshed", "view", refresh.View,
			"concurrently", refresh.Concurrently, "duration_ms", refresh.DurationMs)
	}
	writeJSON(w, http.StatusOK, refresh)
}
