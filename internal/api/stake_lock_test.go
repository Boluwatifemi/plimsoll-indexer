package api

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/store"
)

const lockReporter = "GBIE3ANCRVCBWETUZXWYKRMP27LQVJHX757XXAQUT3LYHVTNFPPPXEY4"

type stakeLockFake struct {
	*fake
	locks  []store.StakeLock
	err    error
	ledger uint32
}

func (f *stakeLockFake) StakeLocks(_ context.Context, _ string, ledger uint32) ([]store.StakeLock, error) {
	f.ledger = ledger
	return f.locks, f.err
}

// serveReader runs the API over any Reader, for endpoints whose store surface
// is optional.
func serveReader(t *testing.T, r Reader, network NetworkInfo) *httptest.Server {
	t.Helper()
	s := &Server{
		Store: r, Network: network, CORS: []string{"*"},
		Log: slog.New(slog.NewTextHandler(io.Discard, nil)),
		Now: func() time.Time { return now },
	}
	srv := httptest.NewServer(s.Handler())
	t.Cleanup(srv.Close)
	return srv
}

func TestStakeLockEndpoint(t *testing.T) {
	path := "/v1/reporters/" + lockReporter + "/stake-lock"
	f := &stakeLockFake{fake: newFake()}
	f.progress = map[string]store.Progress{
		store.ContractIngestCursorName("CLEDGER"): {ScannedLedger: 900},
	}
	srv := serveReader(t, f, NetworkInfo{CoverageLedgerID: "CLEDGER"})

	body := get(t, srv, path, http.StatusOK)
	if unlock, ok := body["unlock_ledger"]; !ok || unlock != nil || body["locked"] != false {
		t.Errorf("unlocked body = %+v, want locked=false and a null unlock_ledger", body)
	}
	if list, ok := body["disputes"].([]any); !ok || len(list) != 0 {
		t.Errorf("disputes = %v, want an empty array", body["disputes"])
	}
	// The hold is judged against the stream the disputes come from.
	if f.ledger != 900 || body["as_of_ledger"].(float64) != 900 {
		t.Errorf("as_of_ledger = %v, store asked at %d; want 900", body["as_of_ledger"], f.ledger)
	}

	f.locks = []store.StakeLock{
		{SAC: sac, ReportAsOf: now, Disputer: "GWATCH", HoldUntilLedger: 1200, OpenedLedger: 800, OpenedAt: now},
		{SAC: sac, ReportAsOf: now, Disputer: "GWATCH", HoldUntilLedger: 1000, OpenedLedger: 700, OpenedAt: now},
	}
	body = get(t, srv, path, http.StatusOK)
	if body["address"] != lockReporter || body["locked"] != true || body["unlock_ledger"].(float64) != 1200 || len(body["disputes"].([]any)) != 2 {
		t.Errorf("locked body = %+v", body)
	}
}

func TestStakeLockErrors(t *testing.T) {
	path := "/v1/reporters/" + lockReporter + "/stake-lock"
	srv := serveReader(t, &stakeLockFake{fake: newFake(), err: store.ErrNotFound}, NetworkInfo{})
	if body := get(t, srv, path, http.StatusNotFound); body["code"] != codeReporterNotFound {
		t.Errorf("unknown reporter code = %v", body["code"])
	}
	if body := get(t, srv, "/v1/reporters/nope/stake-lock", http.StatusBadRequest); body["code"] != codeInvalidReporterAddress {
		t.Errorf("bad address code = %v", body["code"])
	}
	if body := get(t, serveReader(t, newFake(), NetworkInfo{}), path, http.StatusNotImplemented); body["code"] != codeUnsupportedByStore {
		t.Errorf("plain store code = %v", body["code"])
	}
}
