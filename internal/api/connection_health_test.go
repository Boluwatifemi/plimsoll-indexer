package api

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/store"
)

type checkedStore struct {
	Reader
	health store.ConnectionHealth
	err    error
}

func (c checkedStore) CheckConnection(ctx context.Context) (store.ConnectionHealth, error) {
	if _, ok := ctx.Deadline(); !ok {
		return c.health, errors.New("the check has no deadline")
	}
	return c.health, c.err
}

func connectionServer(r Reader, log io.Writer) *httptest.Server {
	s := &Server{Store: r, CORS: []string{"*"}, Log: slog.New(slog.NewTextHandler(log, nil)), Now: func() time.Time { return now }}
	return httptest.NewServer(s.Handler())
}

func TestConnectionHealth(t *testing.T) {
	health := store.ConnectionHealth{
		Latency: 1500 * time.Microsecond,
		Pool:    store.ConnectionStats{Max: 8, Open: 3, InUse: 1, Idle: 2},
	}
	checkPool := func(pool any) {
		t.Helper()
		p, _ := pool.(map[string]any)
		if p["max_connections"] != 8.0 || p["open_connections"] != 3.0 || p["in_use_connections"] != 1.0 || p["idle_connections"] != 2.0 {
			t.Fatalf("pool = %+v", pool)
		}
	}

	up := connectionServer(checkedStore{Reader: &fake{}, health: health}, io.Discard)
	defer up.Close()
	body := get(t, up, "/healthz/db", 200)
	if body["status"] != "ok" || body["latency_ms"] != 1.5 {
		t.Fatalf("body = %+v", body)
	}
	checkPool(body["pool"])

	var log strings.Builder
	down := connectionServer(checkedStore{Reader: &fake{}, health: health, err: errors.New("dial db.internal:5432")}, &log)
	defer down.Close()
	body = get(t, down, "/healthz/db", 503)
	if body["code"] != "db_unavailable" || strings.Contains(body["message"].(string), "db.internal") {
		t.Fatalf("body = %+v", body)
	}
	checkPool(body["details"].(map[string]any)["pool"])
	if !strings.Contains(log.String(), "db.internal") {
		t.Fatal("the cause was not logged")
	}
}

func TestConnectionHealthUnsupportedStore(t *testing.T) {
	srv := server()
	defer srv.Close()
	if body := get(t, srv, "/healthz/db", 501); body["code"] != "not_implemented" {
		t.Fatalf("body = %+v", body)
	}
}

// The check asks only about the connection: it passes on an indexer that has
// ingested nothing.
func TestConnectionHealthIntegration(t *testing.T) {
	srv := connectionServer(openIntegrationStore(t), io.Discard)
	defer srv.Close()
	body := get(t, srv, "/healthz/db", 200)
	if pool := body["pool"].(map[string]any); pool["max_connections"].(float64) < 1 {
		t.Fatalf("body = %+v", body)
	}
}
