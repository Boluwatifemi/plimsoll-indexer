package api

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/store"
)

type reporterSuspensionFake struct {
	address string
	until   time.Time
	err     error
}

func (f *reporterSuspensionFake) SuspendReporter(_ context.Context, address string, until time.Time) error {
	f.address, f.until = address, until
	return f.err
}

func TestSuspendReporterRequiresAdminAndFutureExpiry(t *testing.T) {
	now := time.Date(2026, 12, 21, 12, 0, 0, 0, time.UTC)
	fake := &reporterSuspensionFake{}
	server := (&Server{
		ReporterSuspensions: fake,
		WebhookAdminToken:   "admin-secret",
		Now:                 func() time.Time { return now },
	}).Handler()
	address := "GDACI55IMI5DDZWMZ2EAXWK57AV75VE4626YYBAHQJYDV7QFPNNFK6HJ"

	request := func(token, body string) *httptest.ResponseRecorder {
		t.Helper()
		req := httptest.NewRequest(http.MethodPost, "/v1/admin/reporter/"+address+"/suspend", strings.NewReader(body))
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		rec := httptest.NewRecorder()
		server.ServeHTTP(rec, req)
		return rec
	}

	if got := request("", `{"suspended_until":"2026-12-22T12:00:00Z"}`).Code; got != http.StatusUnauthorized {
		t.Fatalf("missing token status = %d, want 401", got)
	}
	if got := request("admin-secret", `{"suspended_until":"2026-12-21T11:00:00Z"}`).Code; got != http.StatusBadRequest {
		t.Fatalf("expired suspension status = %d, want 400", got)
	}
	if fake.address != "" {
		t.Fatal("invalid request reached the store")
	}
	rec := request("admin-secret", `{"suspended_until":"2026-12-22T12:00:00+02:00"}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("valid suspension status = %d, body %s", rec.Code, rec.Body.String())
	}
	if fake.address != address || !fake.until.Equal(now.Add(22*time.Hour)) {
		t.Fatalf("stored suspension = %q until %s", fake.address, fake.until)
	}
}

func TestSuspendReporterMapsMissingReporter(t *testing.T) {
	fake := &reporterSuspensionFake{err: store.ErrNotFound}
	server := (&Server{
		ReporterSuspensions: fake,
		WebhookAdminToken:   "admin-secret",
		Now:                 time.Now,
	}).Handler()
	address := "GDACI55IMI5DDZWMZ2EAXWK57AV75VE4626YYBAHQJYDV7QFPNNFK6HJ"
	req := httptest.NewRequest(http.MethodPost, "/v1/admin/reporter/"+address+"/suspend",
		strings.NewReader(`{"suspended_until":"`+time.Now().Add(time.Hour).UTC().Format(time.RFC3339)+`"}`))
	req.Header.Set("Authorization", "Bearer admin-secret")
	rec := httptest.NewRecorder()
	server.ServeHTTP(rec, req)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("missing reporter status = %d, want 404: %s", rec.Code, rec.Body.String())
	}
}

func TestSuspendReporterSurfacesStoreErrors(t *testing.T) {
	fake := &reporterSuspensionFake{err: errors.New("database unavailable")}
	server := (&Server{
		ReporterSuspensions: fake,
		WebhookAdminToken:   "admin-secret",
		Now:                 time.Now,
		Log:                 slog.Default(),
	}).Handler()
	address := "GDACI55IMI5DDZWMZ2EAXWK57AV75VE4626YYBAHQJYDV7QFPNNFK6HJ"
	req := httptest.NewRequest(http.MethodPost, "/v1/admin/reporter/"+address+"/suspend",
		strings.NewReader(`{"suspended_until":"`+time.Now().Add(time.Hour).UTC().Format(time.RFC3339)+`"}`))
	req.Header.Set("Authorization", "Bearer admin-secret")
	rec := httptest.NewRecorder()
	server.ServeHTTP(rec, req)
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("store error status = %d, want 500: %s", rec.Code, rec.Body.String())
	}
}
