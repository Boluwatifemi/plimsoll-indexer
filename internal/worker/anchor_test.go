package worker

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/coverage"
	"github.com/plimsoll-protocol/plimsoll-indexer/internal/horizon"
	"github.com/plimsoll-protocol/plimsoll-indexer/internal/stellartoml"
)

const (
	anchorAccount  = "GBIE3ANCRVCBWETUZXWYKRMP27LQVJHX757XXAQUT3LYHVTNFPPPXEY4"
	anchorContract = "CCHPT4TEJDPZQDSUVW3NP6A35ROGV4WEFZKT45SKWYCFZSUB7R5HIM7S"
)

type anchorHorizon struct {
	domain string
	err    error
	calls  int
}

func (h *anchorHorizon) HomeDomain(context.Context, string) (string, error) {
	h.calls++
	return h.domain, h.err
}

type anchorTestStore struct {
	due          []string
	stale, retry time.Time
	saved        map[string]coverage.ReporterAnchor
}

func (s *anchorTestStore) ReportersDueAnchorCheck(_ context.Context, stale, retry time.Time, _ int) ([]string, error) {
	s.stale, s.retry = stale, retry
	return s.due, nil
}

func (s *anchorTestStore) SaveReporterAnchor(_ context.Context, address string, a coverage.ReporterAnchor) error {
	s.saved[address] = a
	return nil
}

func anchorFixture(t *testing.T, address, domain, toml string, status int) (*AnchorVerifier, *anchorTestStore, *anchorHorizon, *[]string) {
	t.Helper()
	var asked []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(status)
		_, _ = io.WriteString(w, toml)
	}))
	t.Cleanup(srv.Close)
	fetcher := stellartoml.NewFetcher()
	fetcher.URLFor = func(domain string) string {
		asked = append(asked, domain)
		return srv.URL
	}
	st := &anchorTestStore{due: []string{address}, saved: map[string]coverage.ReporterAnchor{}}
	hz := &anchorHorizon{domain: domain}
	return &AnchorVerifier{
		Horizon: hz, Fetcher: fetcher, Store: st, MaxAge: 24 * time.Hour,
		Log: slog.New(slog.NewTextHandler(io.Discard, nil)),
		Now: func() time.Time { return time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC) },
	}, st, hz, &asked
}

func TestAnchorVerifier(t *testing.T) {
	listing := fmt.Sprintf("ACCOUNTS = [\"GOTHER\", %q]\n", anchorAccount)
	for name, tc := range map[string]struct {
		address, domain, toml string
		status                int
		want, wantDomain      string
		wantFetch             bool
	}{
		"both sides agree":     {anchorAccount, "Acme.example", listing, 200, coverage.AnchorVerified, "acme.example", true},
		"domain omits account": {anchorAccount, "acme.example", "ACCOUNTS = [\"GOTHER\"]\n", 200, coverage.AnchorNotListed, "acme.example", true},
		"no home domain":       {anchorAccount, "", listing, 200, coverage.AnchorNoHomeDomain, "", false},
		"contract reporter":    {anchorContract, "acme.example", listing, 200, coverage.AnchorNoHomeDomain, "", false},
		"toml missing":         {anchorAccount, "acme.example", listing, 404, coverage.AnchorError, "acme.example", true},
		"toml invalid":         {anchorAccount, "acme.example", "ACCOUNTS = [", 200, coverage.AnchorError, "acme.example", true},
		"path smuggled in":     {anchorAccount, "victim.example/me?", listing, 200, coverage.AnchorError, "", false},
	} {
		t.Run(name, func(t *testing.T) {
			v, st, _, asked := anchorFixture(t, tc.address, tc.domain, tc.toml, tc.status)
			if err := v.Run(context.Background()); err != nil {
				t.Fatal(err)
			}
			got, ok := st.saved[tc.address]
			if !ok || got.Status != tc.want || got.HomeDomain != tc.wantDomain || !got.CheckedAt.Equal(v.Now()) {
				t.Fatalf("anchor = %+v, want %s at %q", got, tc.want, tc.wantDomain)
			}
			if (got.VerifiedAt != nil) != (tc.want == coverage.AnchorVerified) || (got.Error != "") != (tc.want == coverage.AnchorError) {
				t.Errorf("anchor = %+v: verified_at or error does not match the status", got)
			}
			if (len(*asked) > 0) != tc.wantFetch {
				t.Errorf("fetched from %v, want a fetch: %t", *asked, tc.wantFetch)
			}
			if !st.stale.Equal(v.Now().Add(-24*time.Hour)) || !st.retry.Equal(v.Now().Add(-anchorRetryAfter)) {
				t.Errorf("due bounds = %v, %v", st.stale, st.retry)
			}
		})
	}
}

// An unfunded account is a fact about the reporter; Horizon being down is not.
func TestAnchorVerifierHorizonErrors(t *testing.T) {
	v, st, hz, _ := anchorFixture(t, anchorAccount, "", "", 200)
	hz.err = fmt.Errorf("load: %w", horizon.ErrAccountNotFound)
	if err := v.Run(context.Background()); err != nil || st.saved[anchorAccount].Status != coverage.AnchorNoHomeDomain {
		t.Fatalf("missing account: %+v, %v", st.saved, err)
	}

	v, st, hz, _ = anchorFixture(t, anchorAccount, "", "", 200)
	st.due = []string{anchorAccount, anchorAccount}
	hz.err = errors.New("horizon 503")
	if err := v.Run(context.Background()); err == nil || len(st.saved) != 0 || hz.calls != 2 {
		t.Fatalf("horizon down: err=%v saved=%+v calls=%d; want an error, nothing saved, both tried", err, st.saved, hz.calls)
	}
}

func TestValidHomeDomain(t *testing.T) {
	for _, d := range []string{"acme.example", "a.b.co", "reserves.acme-corp.io", "ACME.example", "x.xn--p1ai"} {
		if !validHomeDomain(d) {
			t.Errorf("%q rejected", d)
		}
	}
	for _, d := range []string{"localhost", "127.0.0.1", "acme.example:8443", "a@b.example", "a.example/x", "a.example?x", "a.example#x", "-a.example", "a..example", "a.example.", " a.example"} {
		if validHomeDomain(d) {
			t.Errorf("%q accepted", d)
		}
	}
}

// The fetcher the indexer runs with refuses hosts on its own network.
func TestAnchorFetcherRefusesPrivateHosts(t *testing.T) {
	reached := false
	srv := httptest.NewTLSServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { reached = true }))
	defer srv.Close()
	f := NewAnchorFetcher()
	f.URLFor = func(string) string { return srv.URL }
	_, err := f.FetchRawSnapshot(context.Background(), "acme.example", "", "")
	if err == nil || !strings.Contains(err.Error(), "private address") || reached {
		t.Fatalf("err = %v, reached = %t; want the connection refused", err, reached)
	}
}
