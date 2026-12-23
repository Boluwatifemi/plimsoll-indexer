package worker

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/coverage"
	"github.com/plimsoll-protocol/plimsoll-indexer/internal/stellartoml"
)

type tomlTestHorizon struct{}

func (tomlTestHorizon) HomeDomain(context.Context, string) (string, error) {
	return "issuer.example", nil
}

type tomlTestStore struct {
	assets       []coverage.Asset
	hashes       map[string]string
	contents     map[string]string
	changed      int
	attestations []string
	lastBody     []byte
	lastErr      string
}

func (s *tomlTestStore) ListAssets(context.Context) ([]coverage.Asset, error) {
	return s.assets, nil
}

func (s *tomlTestStore) SaveToml(_ context.Context, _ string, body []byte, errText string, _ time.Time) error {
	s.lastBody = append([]byte(nil), body...)
	s.lastErr = errText
	return nil
}

func (s *tomlTestStore) RecordAttestation(_ context.Context, sac, url, hash string, _ time.Time) error {
	s.attestations = append(s.attestations, sac+" "+url+" "+hash)
	return nil
}

func (s *tomlTestStore) SaveIssuerTomlSnapshotWithContent(_ context.Context, issuer, _, hash, content string, _ time.Time) (string, bool, error) {
	old := s.hashes[issuer]
	if old == hash {
		s.contents[issuer] = content
		return old, false, nil
	}
	s.hashes[issuer] = hash
	s.contents[issuer] = content
	s.changed++
	return old, old != "", nil
}

type tomlTestNotifier struct {
	changes [][4]string
}

func (n *tomlTestNotifier) TOMLChanged(_ context.Context, issuer, domain, oldHash, newHash string) error {
	n.changes = append(n.changes, [4]string{issuer, domain, oldHash, newHash})
	return nil
}

type tomlTestFetcher struct {
	snap stellartoml.Snapshot
	err  error
}

func (f tomlTestFetcher) FetchRawSnapshot(context.Context, string, string, string) (stellartoml.Snapshot, error) {
	return f.snap, f.err
}

type tomlTestAttestation struct {
	calls int
}

func (a *tomlTestAttestation) Fetch(context.Context, string) (string, error) {
	a.calls++
	return strings.Repeat("a", 64), nil
}

func TestTomlSyncRejectsInvalidReserveLink(t *testing.T) {
	info := stellartoml.Info{
		HomeDomain: "issuer.example",
		Currency: &stellartoml.Currency{
			Code:                 "PUSD",
			Issuer:               "GISSUER",
			AttestationOfReserve: "ftp://issuer.example/reserves.pdf",
		},
	}
	db := &tomlTestStore{
		assets:   []coverage.Asset{{SAC: "CSAC", Code: "PUSD", Issuer: "GISSUER"}},
		hashes:   make(map[string]string),
		contents: make(map[string]string),
	}
	att := &tomlTestAttestation{}
	syncer := &TomlSync{
		Horizon:     tomlTestHorizon{},
		Fetcher:     tomlTestFetcher{snap: stellartoml.Snapshot{Info: info, Hash: strings.Repeat("b", 64)}},
		Store:       db,
		Attestation: att,
		MaxAge:      -time.Second,
		Log:         slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
	if err := syncer.Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	if att.calls != 0 {
		t.Fatalf("fetched an invalid reserve link %d times, want 0", att.calls)
	}
	if db.lastErr == "" || !strings.Contains(db.lastErr, "attestation_of_reserve") {
		t.Fatalf("toml_error = %q, want an attestation_of_reserve validation error", db.lastErr)
	}
	if strings.Contains(string(db.lastBody), "ftp://issuer.example/reserves.pdf") {
		t.Fatalf("stored TOML still contains the rejected reserve link: %s", db.lastBody)
	}
}

func TestTomlSyncDetectsAndDeliversContentChange(t *testing.T) {
	document := []byte("[DOCUMENTATION]\nORG_NAME = \"First\"\n")
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write(document)
	}))
	defer server.Close()
	fetcher := stellartoml.NewFetcher()
	fetcher.HTTP = server.Client()
	fetcher.URLFor = func(string) string { return server.URL }

	db := &tomlTestStore{
		assets:   []coverage.Asset{{SAC: "CSAC", Code: "PUSD", Issuer: "GISSUER"}},
		hashes:   make(map[string]string),
		contents: make(map[string]string),
	}
	notifier := &tomlTestNotifier{}
	syncer := &TomlSync{
		Horizon:  tomlTestHorizon{},
		Fetcher:  fetcher,
		Store:    db,
		Webhooks: notifier,
		MaxAge:   -time.Second,
		Log:      slog.New(slog.NewTextHandler(io.Discard, nil)),
	}

	if err := syncer.Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(notifier.changes) != 0 {
		t.Fatalf("initial document unexpectedly generated a change: %+v", notifier.changes)
	}
	oldSum := sha256.Sum256(document)

	document = []byte("[DOCUMENTATION]\nORG_NAME = \"Changed\"\n")
	if err := syncer.Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	newSum := sha256.Sum256(document)
	if len(notifier.changes) != 1 {
		t.Fatalf("got %d change notifications, want 1", len(notifier.changes))
	}
	change := notifier.changes[0]
	if change[0] != "GISSUER" || change[1] != "issuer.example" ||
		change[2] != hex.EncodeToString(oldSum[:]) || change[3] != hex.EncodeToString(newSum[:]) {
		t.Fatalf("notification = %q, want issuer/domain/old/new hashes", change)
	}
	if db.changed != 2 {
		t.Fatalf("stored %d changed snapshots, want initial and changed snapshots", db.changed)
	}
	if db.contents["GISSUER"] != string(document) {
		t.Fatalf("stored content = %q, want %q", db.contents["GISSUER"], string(document))
	}
}
