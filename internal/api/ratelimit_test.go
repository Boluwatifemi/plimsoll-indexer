package api

import (
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"
)

func rateLimitedServer(t *testing.T, cfg RateLimitConfig) *httptest.Server {
	t.Helper()
	s := &Server{
		Store:     newFake(),
		Network:   NetworkInfo{NetworkPassphrase: "test"},
		CORS:      []string{"*"},
		Log:       slog.New(slog.NewTextHandler(io.Discard, nil)),
		RateLimit: NewRateLimiter(cfg),
	}
	return httptest.NewServer(s.Handler())
}

func TestRateLimitPerIPReturns429AndHeaders(t *testing.T) {
	srv := rateLimitedServer(t, RateLimitConfig{PerIP: 2, PerKey: 10, Window: time.Minute})
	defer srv.Close()

	for i := 1; i <= 2; i++ {
		resp, err := http.Get(srv.URL + "/v1/network")
		if err != nil {
			t.Fatal(err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("request %d: status %d, want 200", i, resp.StatusCode)
		}
		if got := resp.Header.Get("RateLimit-Limit"); got != "2" {
			t.Errorf("request %d: RateLimit-Limit = %q, want 2", i, got)
		}
		if got := resp.Header.Get("RateLimit-Remaining"); got != strconv.Itoa(2-i) {
			t.Errorf("request %d: RateLimit-Remaining = %q, want %d", i, got, 2-i)
		}
		if got := resp.Header.Get("X-RateLimit-Limit"); got != "2" {
			t.Errorf("request %d: X-RateLimit-Limit = %q, want 2", i, got)
		}
		if resp.Header.Get("RateLimit-Reset") == "" || resp.Header.Get("X-RateLimit-Reset") == "" {
			t.Errorf("request %d: missing reset headers", i)
		}
	}

	resp, err := http.Get(srv.URL + "/v1/network")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var body errorBody
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("over limit: status %d, want 429", resp.StatusCode)
	}
	if body.Code != "rate_limited" || body.Message == "" {
		t.Fatalf("over limit body = %+v, want rate_limited", body)
	}
	if resp.Header.Get("Retry-After") == "" {
		t.Error("429 response has no Retry-After header")
	}
	if resp.Header.Get("RateLimit-Remaining") != "0" {
		t.Errorf("429 RateLimit-Remaining = %q, want 0", resp.Header.Get("RateLimit-Remaining"))
	}
}

func TestRateLimitAPIKeysAreIndependent(t *testing.T) {
	now := time.Date(2026, 10, 5, 12, 0, 0, 0, time.UTC)
	srv := rateLimitedServer(t, RateLimitConfig{
		PerIP: 1, PerKey: 2, Window: time.Minute,
		Now: func() time.Time { return now },
	})
	defer srv.Close()

	do := func(key, ip string) int {
		t.Helper()
		req, err := http.NewRequest(http.MethodGet, srv.URL+"/v1/network", nil)
		if err != nil {
			t.Fatal(err)
		}
		if key != "" {
			req.Header.Set("X-Api-Key", key)
		}
		if ip != "" {
			req.Header.Set("X-Forwarded-For", ip)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		return resp.StatusCode
	}

	if got := do("key-a", "198.51.100.1"); got != http.StatusOK {
		t.Fatalf("key-a request 1 = %d, want 200", got)
	}
	if got := do("key-a", "198.51.100.2"); got != http.StatusOK {
		t.Fatalf("key-a request 2 = %d, want 200", got)
	}
	if got := do("key-a", "198.51.100.3"); got != http.StatusTooManyRequests {
		t.Fatalf("key-a request 3 = %d, want 429", got)
	}
	// Another key and unauthenticated traffic have separate quotas even from
	// the same client address.
	if got := do("key-b", "198.51.100.1"); got != http.StatusOK {
		t.Fatalf("key-b request = %d, want 200", got)
	}
	if got := do("", "198.51.100.1"); got != http.StatusOK {
		t.Fatalf("anonymous request = %d, want 200", got)
	}
	if got := do("", "198.51.100.1"); got != http.StatusTooManyRequests {
		t.Fatalf("anonymous request over per-IP limit = %d, want 429", got)
	}
	if got := do("", "198.51.100.2"); got != http.StatusOK {
		t.Fatalf("anonymous request from another IP = %d, want 200", got)
	}
}

func TestRateLimitWindowResets(t *testing.T) {
	now := time.Date(2026, 10, 5, 12, 0, 0, 0, time.UTC)
	srv := rateLimitedServer(t, RateLimitConfig{
		PerIP: 1, PerKey: 0, Window: time.Minute,
		Now: func() time.Time { return now },
	})
	defer srv.Close()

	get := func() int {
		resp, err := http.Get(srv.URL + "/v1/network")
		if err != nil {
			t.Fatal(err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		return resp.StatusCode
	}
	if got := get(); got != http.StatusOK {
		t.Fatalf("first request = %d, want 200", got)
	}
	if got := get(); got != http.StatusTooManyRequests {
		t.Fatalf("same-window request = %d, want 429", got)
	}
	now = now.Add(time.Minute)
	if got := get(); got != http.StatusOK {
		t.Fatalf("next-window request = %d, want 200", got)
	}
}

func TestRateLimitDisabledWhenLimitsZero(t *testing.T) {
	srv := rateLimitedServer(t, RateLimitConfig{PerIP: 0, PerKey: 0})
	defer srv.Close()
	for i := 0; i < 5; i++ {
		resp, err := http.Get(srv.URL + "/v1/network")
		if err != nil {
			t.Fatal(err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("request %d = %d, want 200 with limiting disabled", i, resp.StatusCode)
		}
	}
}
