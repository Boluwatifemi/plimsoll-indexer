package api

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/store"
)

const (
	extAccount  = "GBIE3ANCRVCBWETUZXWYKRMP27LQVJHX757XXAQUT3LYHVTNFPPPXEY4"
	extContract = "CCHPT4TEJDPZQDSUVW3NP6A35ROGV4WEFZKT45SKWYCFZSUB7R5HIM7S"
	extToken    = "ops-secret"
)

// extStore implements the optional capabilities on top of a nil Reader:
// none of the handlers under test touch Reader's methods.
type extStore struct {
	Reader

	banned      []store.BannedReporter
	bannedTotal int64
	gotLimit    int
	gotOffset   int

	delegation store.ReporterDelegation
	gotAddress string

	views           []store.MaterializedView
	refreshErr      error
	gotView         string
	gotConcurrently bool
	gotTrigger      string

	err error
}

func (f *extStore) BannedReporters(_ context.Context, limit, offset int) ([]store.BannedReporter, int64, error) {
	f.gotLimit, f.gotOffset = limit, offset
	return f.banned, f.bannedTotal, f.err
}

func (f *extStore) ReporterDelegation(_ context.Context, address string, limit int) (store.ReporterDelegation, error) {
	f.gotAddress, f.gotLimit = address, limit
	return f.delegation, f.err
}

func (f *extStore) MaterializedViews(context.Context) ([]store.MaterializedView, error) {
	return f.views, f.err
}

func (f *extStore) RefreshMaterializedView(_ context.Context, name string, concurrently bool, trigger string) (store.ViewRefresh, error) {
	f.gotView, f.gotConcurrently, f.gotTrigger = name, concurrently, trigger
	if f.refreshErr != nil {
		return store.ViewRefresh{}, f.refreshErr
	}
	return store.ViewRefresh{View: name, Concurrently: concurrently, Trigger: trigger,
		StartedAt: time.Date(2026, 12, 16, 9, 0, 0, 0, time.UTC), DurationMs: 12}, nil
}

// bareStore has none of the optional capabilities.
type bareStore struct{ Reader }

// extServe routes req through the route table entries this file adds, the
// way Handler registers every route.
func extServe(t *testing.T, s *Server, req *http.Request) *httptest.ResponseRecorder {
	t.Helper()
	if s.Log == nil {
		s.Log = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	mux := http.NewServeMux()
	found := 0
	for _, rt := range routes() {
		if strings.HasPrefix(rt.Pattern, "/v1/reporters/") || strings.HasPrefix(rt.Pattern, "/v1/admin/") {
			mux.HandleFunc(rt.Method+" "+rt.Pattern, func(w http.ResponseWriter, r *http.Request) {
				rt.Handle(s, w, r)
			})
			found++
		}
	}
	if found < 4 {
		t.Fatalf("route table has %d of the 4 new routes", found)
	}
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	return rec
}

func decodeBody(t *testing.T, rec *httptest.ResponseRecorder) map[string]any {
	t.Helper()
	var out map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatalf("body %q: %v", rec.Body.String(), err)
	}
	return out
}

func errorCode(t *testing.T, rec *httptest.ResponseRecorder) string {
	t.Helper()
	code, _ := decodeBody(t, rec)["code"].(string)
	return code
}

func TestBannedReporters(t *testing.T) {
	f := &extStore{
		banned: []store.BannedReporter{{
			Address: extAccount, Reason: "forged attestation", BannedLedger: 77,
			BannedAt: time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC), TxHash: "abc",
		}},
		bannedTotal: 3,
	}
	rec := extServe(t, &Server{Store: f}, httptest.NewRequest("GET", "/v1/reporters/banned?limit=1&offset=1", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("status %d: %s", rec.Code, rec.Body)
	}
	if f.gotLimit != 1 || f.gotOffset != 1 {
		t.Errorf("store asked for limit %d offset %d", f.gotLimit, f.gotOffset)
	}
	if got := rec.Header().Get("X-Total-Count"); got != "3" {
		t.Errorf("X-Total-Count = %q", got)
	}
	body := decodeBody(t, rec)
	if body["next_offset"] != float64(2) {
		t.Errorf("next_offset = %v", body["next_offset"])
	}
	list := body["banned_reporters"].([]any)
	row := list[0].(map[string]any)
	if len(list) != 1 || row["address"] != extAccount || row["banned_at"] != "2026-12-01T00:00:00Z" ||
		row["banned_ledger"] != float64(77) || row["reason"] != "forged attestation" {
		t.Errorf("banned_reporters = %v", list)
	}
}

func TestBannedReportersLastAndEmptyPage(t *testing.T) {
	rec := extServe(t, &Server{Store: &extStore{}}, httptest.NewRequest("GET", "/v1/reporters/banned", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("status %d", rec.Code)
	}
	if got := strings.TrimSpace(rec.Body.String()); got != `{"banned_reporters":[]}` {
		t.Errorf("body = %s", got)
	}
	if rec.Header().Get("X-Total-Count") != "0" {
		t.Errorf("X-Total-Count = %q", rec.Header().Get("X-Total-Count"))
	}
}

func TestBannedReportersErrors(t *testing.T) {
	for _, tc := range []struct {
		name   string
		store  Reader
		target string
		status int
		code   string
	}{
		{"bad limit", &extStore{}, "/v1/reporters/banned?limit=0", http.StatusBadRequest, codeInvalidLimit},
		{"bad offset", &extStore{}, "/v1/reporters/banned?offset=-1", http.StatusBadRequest, codeInvalidOffset},
		{"store error", &extStore{err: errors.New("boom")}, "/v1/reporters/banned", http.StatusInternalServerError, codeInternal},
		{"unsupported store", bareStore{}, "/v1/reporters/banned", http.StatusNotImplemented, codeNotImplemented},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rec := extServe(t, &Server{Store: tc.store}, httptest.NewRequest("GET", tc.target, nil))
			if rec.Code != tc.status || errorCode(t, rec) != tc.code {
				t.Fatalf("status %d body %s", rec.Code, rec.Body)
			}
		})
	}
}

func TestReporterDelegation(t *testing.T) {
	reason := "replaced"
	ledger := uint32(20)
	endedAt := time.Date(2026, 12, 2, 0, 0, 0, 0, time.UTC)
	current := store.Delegation{Reporter: extAccount, Delegate: extContract, SetLedger: 20,
		SetAt: endedAt, Active: true}
	f := &extStore{delegation: store.ReporterDelegation{
		Delegate: &current,
		History: []store.Delegation{current, {Reporter: extAccount, Delegate: extAccount, SetLedger: 10,
			EndedLedger: &ledger, EndedAt: &endedAt, EndReason: &reason}},
		HistoryTotal: 2,
	}}
	rec := extServe(t, &Server{Store: f}, httptest.NewRequest("GET", "/v1/reporters/"+extAccount+"/delegation?limit=5", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("status %d: %s", rec.Code, rec.Body)
	}
	if f.gotAddress != extAccount || f.gotLimit != 5 {
		t.Errorf("store asked for %s limit %d", f.gotAddress, f.gotLimit)
	}
	body := decodeBody(t, rec)
	delegate := body["delegate"].(map[string]any)
	if body["address"] != extAccount || delegate["delegate"] != extContract || delegate["active"] != true ||
		delegate["end_reason"] != nil || body["history_total"] != float64(2) {
		t.Errorf("body = %v", body)
	}
	old := body["history"].([]any)[1].(map[string]any)
	if old["end_reason"] != "replaced" || old["ended_ledger"] != float64(20) || old["ended_at"] != "2026-12-02T00:00:00Z" {
		t.Errorf("history[1] = %v", old)
	}
	if ds := body["delegators"].([]any); len(ds) != 0 {
		t.Errorf("delegators = %v", ds)
	}
}

func TestReporterDelegationNone(t *testing.T) {
	rec := extServe(t, &Server{Store: &extStore{}}, httptest.NewRequest("GET", "/v1/reporters/"+extContract+"/delegation", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("status %d: %s", rec.Code, rec.Body)
	}
	want := `{"address":"` + extContract + `","delegate":null,"delegators":[],"history":[],"history_total":0}`
	if got := strings.TrimSpace(rec.Body.String()); got != want {
		t.Errorf("body = %s\nwant   %s", got, want)
	}
}

func TestReporterDelegationErrors(t *testing.T) {
	for _, tc := range []struct {
		name   string
		store  Reader
		target string
		status int
		code   string
	}{
		{"bad address", &extStore{}, "/v1/reporters/GNOTANADDRESS/delegation", http.StatusBadRequest, codeInvalidAddress},
		{"bad limit", &extStore{}, "/v1/reporters/" + extAccount + "/delegation?limit=abc", http.StatusBadRequest, codeInvalidLimit},
		{"store error", &extStore{err: errors.New("boom")}, "/v1/reporters/" + extAccount + "/delegation", http.StatusInternalServerError, codeInternal},
		{"unsupported store", bareStore{}, "/v1/reporters/" + extAccount + "/delegation", http.StatusNotImplemented, codeNotImplemented},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rec := extServe(t, &Server{Store: tc.store}, httptest.NewRequest("GET", tc.target, nil))
			if rec.Code != tc.status || errorCode(t, rec) != tc.code {
				t.Fatalf("status %d body %s", rec.Code, rec.Body)
			}
		})
	}
}
