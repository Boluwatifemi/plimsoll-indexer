package api

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

type apiKeyValidatorFunc func(context.Context, string) (bool, error)

func (f apiKeyValidatorFunc) ValidateAPIKey(ctx context.Context, key string) (bool, error) {
	return f(ctx, key)
}

func TestAPIKeyMiddleware(t *testing.T) {
	handler := APIKeyMiddleware(apiKeyValidatorFunc(func(_ context.Context, key string) (bool, error) {
		return key == "valid", nil
	}), slog.New(slog.NewTextHandler(io.Discard, nil)), http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))

	for _, test := range []struct {
		name string
		key  string
		want int
	}{
		{name: "missing", want: http.StatusUnauthorized},
		{name: "invalid", key: "invalid", want: http.StatusUnauthorized},
		{name: "valid", key: "valid", want: http.StatusNoContent},
	} {
		t.Run(test.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, "/v1/reports", nil)
			if test.key != "" {
				req.Header.Set("X-Api-Key", test.key)
			}
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)
			if rec.Code != test.want {
				t.Fatalf("status = %d, want %d", rec.Code, test.want)
			}
		})
	}
}

func TestPremiumRoutesRequireAPIKeyWhenEnabled(t *testing.T) {
	s := &Server{
		Store:             newFake(),
		Log:               slog.New(slog.NewTextHandler(io.Discard, nil)),
		Now:               func() time.Time { return now },
		APIKeyAuthEnabled: true,
		APIKeyValidator: apiKeyValidatorFunc(func(_ context.Context, key string) (bool, error) {
			return key == "valid-key", nil
		}),
	}
	srv := httptest.NewServer(s.Handler())
	defer srv.Close()

	for _, tc := range []struct {
		name, key string
		want      int
	}{
		{name: "missing", want: http.StatusUnauthorized},
		{name: "invalid", key: "wrong-key", want: http.StatusUnauthorized},
		{name: "valid", key: "valid-key", want: http.StatusOK},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req, err := http.NewRequest(http.MethodGet, srv.URL+"/v1/stats", nil)
			if err != nil {
				t.Fatal(err)
			}
			if tc.key != "" {
				req.Header.Set("X-Api-Key", tc.key)
			}
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			defer resp.Body.Close()
			if resp.StatusCode != tc.want {
				t.Fatalf("status = %d, want %d", resp.StatusCode, tc.want)
			}
		})
	}

	// Public routes stay open without a key.
	req, err := http.NewRequest(http.MethodGet, srv.URL+"/v1/network", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("public route status = %d, want %d", resp.StatusCode, http.StatusOK)
	}
}

func TestPremiumRoutesOpenWhenAuthDisabled(t *testing.T) {
	s := &Server{Store: newFake(), Log: slog.New(slog.NewTextHandler(io.Discard, nil)), Now: func() time.Time { return now }}
	srv := httptest.NewServer(s.Handler())
	defer srv.Close()
	resp, err := http.Get(srv.URL + "/v1/stats")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want %d when auth is disabled", resp.StatusCode, http.StatusOK)
	}
}

func TestPremiumRoutesFailClosedWithoutValidator(t *testing.T) {
	s := &Server{
		Store: newFake(), Log: slog.New(slog.NewTextHandler(io.Discard, nil)), Now: func() time.Time { return now },
		APIKeyAuthEnabled: true,
	}
	srv := httptest.NewServer(s.Handler())
	defer srv.Close()
	resp, err := http.Get(srv.URL + "/v1/stats")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want %d without a validator", resp.StatusCode, http.StatusServiceUnavailable)
	}
}

func TestAPIKeyMiddlewareSurfacesValidatorErrors(t *testing.T) {
	handler := APIKeyMiddleware(apiKeyValidatorFunc(func(context.Context, string) (bool, error) {
		return false, errors.New("database unavailable")
	}), slog.New(slog.NewTextHandler(io.Discard, nil)), http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		t.Fatal("downstream handler called for failed validation")
	}))

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/reports", nil))
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusInternalServerError)
	}
}
