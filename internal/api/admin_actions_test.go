package api

import (
	"io"
	"log/slog"
	"math/big"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/coverage"
	"github.com/plimsoll-protocol/plimsoll-indexer/internal/store"
)

const (
	ledgerID   = "CDLZFC3SYJYDZT7K67VZ75HPJVIEUVNIXF47ZG2FB2RMQQVU2HHGCYSC"
	registryID = "CBQHNAXSI55GX2GN6D67GK7BHVPSLJUGZQEU7WJ5LKR5PNUCGLIMAO4K"
)

func serverForNetwork(f *fake) *httptest.Server {
	s := &Server{
		Store:     f,
		Network:   NetworkInfo{CoverageLedgerID: ledgerID, ReporterRegistryID: registryID},
		CORS:      []string{"*"},
		Log:       slog.New(slog.NewTextHandler(io.Discard, nil)),
		Now:       func() time.Time { return now },
		Changelog: testChangelog,
	}
	return httptest.NewServer(s.Handler())
}

func TestGovernanceVotesEndpoint(t *testing.T) {
	hash := strings.Repeat("cd", 32)
	f := newFake()
	f.progress[store.ContractIngestCursorName(ledgerID)] = store.Progress{ScannedLedger: 100}
	f.timeLocked = []store.TimeLockedAction{
		{Contract: ledgerID, Action: store.ActionUpgrade, WasmHash: hash, Status: store.ActionPending,
			ProposedEventID: "e1", ProposedLedger: 10, ProposedAt: now, ProposedTxHash: "tx1", ExecutableAtLedger: 90},
		{Contract: registryID, Action: store.ActionUpgrade, WasmHash: hash, Status: store.ActionPending,
			ProposedEventID: "e2", ProposedLedger: 20, ProposedAt: now, ProposedTxHash: "tx2", ExecutableAtLedger: 140},
		{Contract: ledgerID, Action: store.ActionUpgrade, WasmHash: hash, Status: store.ActionCancelled,
			ProposedEventID: "e0", ProposedLedger: 5, ProposedAt: now, ProposedTxHash: "tx0", ExecutableAtLedger: 50},
	}
	srv := serverForNetwork(f)
	defer srv.Close()

	body := get(t, srv, "/v1/governance/votes", http.StatusOK)
	if body["latest_ledger"].(float64) != 100 {
		t.Fatalf("body = %+v", body)
	}
	votes := body["votes"].([]any)
	if len(votes) != 2 {
		t.Fatalf("votes = %+v", votes)
	}
	ready := votes[0].(map[string]any)
	if ready["id"] != "e1" || ready["contract_name"] != "coverage_ledger" || ready["ready"] != true ||
		ready["ledgers_remaining"].(float64) != 0 || ready["wasm_hash"] != hash {
		t.Errorf("ready vote = %+v", ready)
	}
	waiting := votes[1].(map[string]any)
	if waiting["contract_name"] != "reporter_registry" || waiting["ready"] != false ||
		waiting["ledgers_remaining"].(float64) != 40 {
		t.Errorf("waiting vote = %+v", waiting)
	}
	if got := get(t, srv, "/v1/governance/votes?limit=0", http.StatusBadRequest); got["code"] != "invalid_limit" {
		t.Errorf("bad limit = %+v", got)
	}
}

func TestTimeLockedActionsEndpoint(t *testing.T) {
	hash := strings.Repeat("ab", 32)
	resolved := uint32(30)
	f := newFake()
	// The coverage ledger's stream has scanned further than the legacy cursor.
	f.progress[store.ContractIngestCursorName(ledgerID)] = store.Progress{ScannedLedger: 100}
	f.progress[store.ContractIngestCursorName(registryID)] = store.Progress{ScannedLedger: 99}
	f.timeLocked = []store.TimeLockedAction{
		{Contract: ledgerID, Action: store.ActionUpgrade, WasmHash: hash, Status: store.ActionPending,
			ProposedEventID: "e1", ProposedLedger: 10, ProposedAt: now, ProposedTxHash: "tx1", ExecutableAtLedger: 90},
		{Contract: registryID, Action: store.ActionUpgrade, WasmHash: hash, Status: store.ActionPending,
			ProposedEventID: "e2", ProposedLedger: 20, ProposedAt: now, ProposedTxHash: "tx2", ExecutableAtLedger: 140},
		{Contract: ledgerID, Action: store.ActionUpgrade, WasmHash: hash, Status: store.ActionCancelled,
			ProposedEventID: "e0", ProposedLedger: 5, ProposedAt: now, ProposedTxHash: "tx0", ExecutableAtLedger: 50,
			ResolvedLedger: &resolved, ResolvedAt: &now},
	}
	srv := serverForNetwork(f)
	defer srv.Close()

	body := get(t, srv, "/v1/admin/time-locked-actions", http.StatusOK)
	if body["status"] != "pending" || body["latest_ledger"].(float64) != 100 {
		t.Fatalf("body = %+v", body)
	}
	actions := body["actions"].([]any)
	if len(actions) != 2 {
		t.Fatalf("pending actions = %+v", actions)
	}
	ready := actions[0].(map[string]any)
	if ready["contract_name"] != "coverage_ledger" || ready["ready"] != true || ready["ledgers_remaining"].(float64) != 0 ||
		ready["wasm_hash"] != hash || ready["action"] != "upgrade" || ready["resolved_ledger"] != nil {
		t.Errorf("ready action = %+v", ready)
	}
	waiting := actions[1].(map[string]any)
	if waiting["contract_name"] != "reporter_registry" || waiting["ready"] != false ||
		waiting["ledgers_remaining"].(float64) != 40 {
		t.Errorf("waiting action = %+v", waiting)
	}

	// A resolved action has no readiness.
	all := get(t, srv, "/v1/admin/time-locked-actions?status=cancelled&contract="+ledgerID, http.StatusOK)
	list := all["actions"].([]any)
	if len(list) != 1 {
		t.Fatalf("cancelled = %+v", list)
	}
	if c := list[0].(map[string]any); c["ready"] != nil || c["ledgers_remaining"] != nil || c["resolved_ledger"].(float64) != 30 {
		t.Errorf("cancelled action = %+v", c)
	}
	if n := len(get(t, srv, "/v1/admin/time-locked-actions?status=all", http.StatusOK)["actions"].([]any)); n != 3 {
		t.Errorf("status=all listed %d", n)
	}

	for path, code := range map[string]string{
		"/v1/admin/time-locked-actions?status=open":   "invalid_status",
		"/v1/admin/time-locked-actions?contract=GABC": "invalid_contract",
		"/v1/admin/time-locked-actions?limit=0":       "invalid_limit",
	} {
		if got := get(t, srv, path, http.StatusBadRequest); got["code"] != code {
			t.Errorf("%s: code = %v, want %s", path, got["code"], code)
		}
	}
}

func TestContractVersionsEndpoint(t *testing.T) {
	v := uint32(2)
	f := newFake()
	f.codeEpochs = map[string][]store.CodeEpoch{ledgerID: {
		{Contract: ledgerID, StartsAfter: "0000000434865438720-0000000000", WasmHash: "aa", Source: store.CodeSourceChain, Ledger: 100, ObservedAt: now},
		{Contract: ledgerID, StartsAfter: "0000000438086664192-0000000001", WasmHash: "bb", Version: &v, Source: store.CodeSourceEvent, Ledger: 102, ObservedAt: now},
	}}
	srv := serverForNetwork(f)
	defer srv.Close()

	body := get(t, srv, "/v1/contracts/"+ledgerID+"/versions", http.StatusOK)
	if body["contract_name"] != "coverage_ledger" || len(body["epochs"].([]any)) != 2 {
		t.Fatalf("body = %+v", body)
	}
	current := body["current"].(map[string]any)
	if current["wasm_hash"] != "bb" || current["version"].(float64) != 2 || current["source"] != "event" {
		t.Errorf("current = %+v", current)
	}
	if first := body["epochs"].([]any)[0].(map[string]any); first["version"] != nil || first["source"] != "chain" {
		t.Errorf("first epoch = %+v", first)
	}

	// A contract the indexer has no history for: an empty list, no current.
	empty := get(t, srv, "/v1/contracts/"+registryID+"/versions", http.StatusOK)
	if empty["current"] != nil || len(empty["epochs"].([]any)) != 0 || empty["contract_name"] != "reporter_registry" {
		t.Errorf("empty = %+v", empty)
	}
	if got := get(t, srv, "/v1/contracts/not-a-contract/versions", http.StatusBadRequest); got["code"] != "invalid_contract" {
		t.Errorf("bad contract = %+v", got)
	}
}

func TestTierBreakdownEndpoint(t *testing.T) {
	name := "Acme"
	yes := true
	f := newFake()
	// newFake's latest reports: GISS issuer-signed at now-2h; the series also
	// has GAUD auditor-signed at now-90m, which this fake does not serve as
	// latest, so the issuer-signed one is selected.
	f.tierReports = map[string][]coverage.ReporterTierReports{sac: {
		{Reporter: "GISS", Name: &name, Registered: &yes, Tier: coverage.TierIssuerSigned, Reports: 3,
			LatestAmount: big.NewInt(1_020_0000000), LatestAsOf: now.Add(-2 * time.Hour)},
		{Reporter: "GAUD", Tier: coverage.TierAuditorSigned, Reports: 1,
			LatestAmount: big.NewInt(1_200_0000000), LatestAsOf: now.Add(-90 * time.Minute)},
	}}
	f.diversity = map[string]*coverage.Diversity{sac: {
		Reporters: 2, Tiers: 2, Reports: 4, HHIBps: 6_250, TopReporter: "GISS", TopReporterBps: 7_500,
		LastEventID: "e4", ComputedLedger: 77, ComputedAt: now,
	}}
	srv := serverFor(f)
	defer srv.Close()

	body := get(t, srv, "/v1/assets/"+sac+"/tier-breakdown", http.StatusOK)
	if body["selected_tier"] != "issuer_signed" || body["min_tier"] != "transcribed" || body["report_count"].(float64) != 4 {
		t.Fatalf("body = %+v", body)
	}
	tiers := body["tiers"].([]any)
	if len(tiers) != 3 || tiers[0].(map[string]any)["tier"] != "auditor_signed" || tiers[2].(map[string]any)["latest"] != nil {
		t.Errorf("tiers = %+v", tiers)
	}
	reporters := body["reporters"].([]any)
	top := reporters[0].(map[string]any)
	if top["reporter"] != "GISS" || top["name"] != "Acme" || top["registered"] != true ||
		top["report_share_bps"].(float64) != 7_500 || top["selected"] != true {
		t.Errorf("top reporter = %+v", top)
	}
	contribution := top["tiers"].([]any)[0].(map[string]any)
	// 1,020 against a supply of 1,000.
	if contribution["latest_amount"] != "10200000000" || contribution["coverage_bps"].(float64) != 10_200 ||
		contribution["tier_latest"] != true || contribution["selected"] != true {
		t.Errorf("contribution = %+v", contribution)
	}
	if unregistered := reporters[1].(map[string]any); unregistered["registered"] != nil || unregistered["name"] != nil {
		t.Errorf("unindexed reporter = %+v", unregistered)
	}
	d := body["diversity"].(map[string]any)
	if d["hhi_bps"].(float64) != 6_250 || d["top_reporter"] != "GISS" || d["computed_ledger"].(float64) != 77 {
		t.Errorf("diversity = %+v", d)
	}

	if got := get(t, srv, "/v1/assets/"+sac+"/tier-breakdown?min_tier=3", http.StatusOK); got["selected_tier"] != nil {
		t.Errorf("min_tier=3 selected %v; this fake has no auditor-signed latest", got["selected_tier"])
	}
	for path, want := range map[string]struct {
		status int
		code   string
	}{
		"/v1/assets/not-a-sac/tier-breakdown":              {http.StatusBadRequest, "invalid_sac"},
		"/v1/assets/" + sac + "/tier-breakdown?min_tier=9": {http.StatusBadRequest, "invalid_min_tier"},
		"/v1/assets/" + unlistedSAC(t) + "/tier-breakdown": {http.StatusNotFound, "asset_not_listed"},
	} {
		if got := get(t, srv, path, want.status); got["code"] != want.code {
			t.Errorf("%s: code = %v, want %s", path, got["code"], want.code)
		}
	}

	// An asset with no reports: empty reporters, null diversity.
	f.tierReports, f.diversity = nil, nil
	f.reports = nil
	bare := get(t, srv, "/v1/assets/"+sac+"/tier-breakdown", http.StatusOK)
	if bare["diversity"] != nil || len(bare["reporters"].([]any)) != 0 || bare["selected_tier"] != nil {
		t.Errorf("no reports = %+v", bare)
	}
}
