package api

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/store"
)

func authed(req *http.Request, token string) *http.Request {
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	return req
}

func TestMaterializedViewAuth(t *testing.T) {
	for _, tc := range []struct {
		name, configured, sent string
		status                 int
		code                   string
	}{
		{"not configured", "", extToken, http.StatusServiceUnavailable, codeOpsNotConfigured},
		{"no token", extToken, "", http.StatusUnauthorized, codeUnauthorized},
		{"wrong token", extToken, "nope", http.StatusUnauthorized, codeUnauthorized},
	} {
		for _, req := range []*http.Request{
			httptest.NewRequest("GET", "/v1/admin/materialized-views", nil),
			httptest.NewRequest("POST", "/v1/admin/materialized-views/latest_coverage/refresh", nil),
		} {
			t.Run(tc.name+" "+req.Method, func(t *testing.T) {
				f := &extStore{}
				rec := extServe(t, &Server{Store: f, WebhookAdminToken: tc.configured}, authed(req, tc.sent))
				if rec.Code != tc.status || errorCode(t, rec) != tc.code {
					t.Fatalf("status %d body %s", rec.Code, rec.Body)
				}
				if f.gotView != "" {
					t.Fatal("refresh ran without authorization")
				}
			})
		}
	}
}

func TestListMaterializedViews(t *testing.T) {
	f := &extStore{views: []store.MaterializedView{{
		Name: "latest_coverage", Populated: true, HasUniqueIndex: true, SizeBytes: 8192,
		LastRefresh: &store.ViewRefresh{View: "latest_coverage", Trigger: "api",
			StartedAt: time.Date(2026, 12, 16, 8, 0, 0, 0, time.UTC), DurationMs: 3},
	}}}
	rec := extServe(t, &Server{Store: f, WebhookAdminToken: extToken},
		authed(httptest.NewRequest("GET", "/v1/admin/materialized-views", nil), extToken))
	if rec.Code != http.StatusOK {
		t.Fatalf("status %d: %s", rec.Code, rec.Body)
	}
	views := decodeBody(t, rec)["materialized_views"].([]any)
	v := views[0].(map[string]any)
	last := v["last_refresh"].(map[string]any)
	if len(views) != 1 || v["name"] != "latest_coverage" || v["concurrent_refresh_supported"] != true ||
		v["size_bytes"] != float64(8192) || last["started_at"] != "2026-12-16T08:00:00Z" {
		t.Errorf("views = %v", views)
	}
}

func TestRefreshMaterializedView(t *testing.T) {
	for _, tc := range []struct {
		query string
		want  bool
	}{{"", false}, {"?concurrently=true", true}, {"?concurrently=false", false}} {
		t.Run(tc.query, func(t *testing.T) {
			f := &extStore{}
			rec := extServe(t, &Server{Store: f, WebhookAdminToken: extToken},
				authed(httptest.NewRequest("POST", "/v1/admin/materialized-views/latest_coverage/refresh"+tc.query, nil), extToken))
			if rec.Code != http.StatusOK {
				t.Fatalf("status %d: %s", rec.Code, rec.Body)
			}
			if f.gotView != "latest_coverage" || f.gotConcurrently != tc.want || f.gotTrigger != "api" {
				t.Errorf("store got view %q concurrently %v trigger %q", f.gotView, f.gotConcurrently, f.gotTrigger)
			}
			body := decodeBody(t, rec)
			if body["view"] != "latest_coverage" || body["concurrently"] != tc.want ||
				body["duration_ms"] != float64(12) || body["started_at"] != "2026-12-16T09:00:00Z" {
				t.Errorf("body = %v", body)
			}
		})
	}
}

func TestRefreshMaterializedViewErrors(t *testing.T) {
	for _, tc := range []struct {
		name   string
		err    error
		query  string
		status int
		code   string
	}{
		{"unknown view", store.ErrNotFound, "", http.StatusNotFound, codeViewNotFound},
		{"in progress", store.ErrRefreshInProgress, "", http.StatusConflict, codeRefreshInProgress},
		{"no unique index", store.ErrConcurrentRefreshUnsupported, "?concurrently=true", http.StatusBadRequest, codeConcurrentRefreshUnsupported},
		{"store error", errors.New("boom"), "", http.StatusInternalServerError, codeInternal},
		{"bad concurrently", nil, "?concurrently=maybe", http.StatusBadRequest, codeInvalidConcurrently},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := &extStore{refreshErr: tc.err}
			rec := extServe(t, &Server{Store: f, WebhookAdminToken: extToken},
				authed(httptest.NewRequest("POST", "/v1/admin/materialized-views/nope/refresh"+tc.query, nil), extToken))
			if rec.Code != tc.status || errorCode(t, rec) != tc.code {
				t.Fatalf("status %d body %s", rec.Code, rec.Body)
			}
		})
	}
	rec := extServe(t, &Server{Store: bareStore{}, WebhookAdminToken: extToken},
		authed(httptest.NewRequest("POST", "/v1/admin/materialized-views/latest_coverage/refresh", nil), extToken))
	if rec.Code != http.StatusNotImplemented {
		t.Fatalf("unsupported store: status %d", rec.Code)
	}
}
