package store

import (
	"context"
	"strings"
	"testing"
	"time"

	protocol "github.com/stellar/go-stellar-sdk/protocols/rpc"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/soroban"
)

const codeContract = "CLEDGERCODETEST"

var (
	oldWasm = strings.Repeat("0a", 32)
	newWasm = strings.Repeat("0b", 32)
)

// eventID is the id RPC gives the first event of the tx'th transaction in
// ledger.
func eventID(ledger uint32, tx uint32) string {
	return protocol.Cursor{Ledger: ledger, Tx: tx}.String()
}

func rawAt(ledger, tx uint32) soroban.RawEvent {
	return soroban.RawEvent{ID: eventID(ledger, tx), Contract: codeContract, Ledger: ledger, TxHash: "tx"}
}

// codeOf returns each stored event's wasm hash and version, by id.
func codeOf(t *testing.T, url string) map[string][2]any {
	t.Helper()
	rows, err := testPool(t, url).Query(context.Background(),
		`SELECT id, contract_wasm_hash, contract_version FROM raw_events WHERE contract = $1`, codeContract)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	out := map[string][2]any{}
	for rows.Next() {
		var id string
		var hash *string
		var version *int32
		if err := rows.Scan(&id, &hash, &version); err != nil {
			t.Fatal(err)
		}
		var h, v any
		if hash != nil {
			h = *hash
		}
		if version != nil {
			v = int(*version)
		}
		out[id] = [2]any{h, v}
	}
	return out
}

func upgradeExecuted(ledger, tx uint32, hash string) soroban.UpgradeExecuted {
	return soroban.UpgradeExecuted{
		Meta:     soroban.Meta{ID: eventID(ledger, tx), Ledger: ledger, Contract: codeContract, TxHash: "tx-up"},
		WasmHash: hash,
	}
}

// The code history (#283): events before the first read of the live code are
// left unknown, never guessed; events after it carry the live code and its
// version; an upgrade opens an epoch that re-stamps the events after it in the
// same page; and the version of the new code is filled in once the live
// instance shows it.
func TestEventsCarryTheCodeThatEmittedThem(t *testing.T) {
	s, url := openStore(t)
	ctx := context.Background()
	v1, v2 := uint32(1), uint32(2)

	// An event from before the indexer ever read the contract's code.
	if err := s.ApplyEvents(ctx, "plimsoll-events", "c", 100, []soroban.RawEvent{rawAt(100, 1)}, nil); err != nil {
		t.Fatal(err)
	}
	if need, err := s.ContractCodeNeedsRead(ctx, codeContract); err != nil || !need {
		t.Fatalf("a contract with no history needs a read: %v, %v", need, err)
	}
	// The live code, read once ledger 100 has closed.
	if err := s.RecordContractCode(ctx, codeContract, soroban.ContractCode{WasmHash: oldWasm, Version: &v1, Ledger: 100}); err != nil {
		t.Fatal(err)
	}
	if need, _ := s.ContractCodeNeedsRead(ctx, codeContract); need {
		t.Fatal("a contract whose latest epoch was read needs no read")
	}

	// Ledger 101: an event, the upgrade, and an event after it. Raw events
	// are saved before the decoded upgrade is applied, so the one after it
	// is first stamped with the old code and then corrected.
	raw := []soroban.RawEvent{rawAt(101, 1), rawAt(101, 2), rawAt(101, 3)}
	if err := s.ApplyEvents(ctx, "plimsoll-events", "c", 101, raw,
		[]any{upgradeExecuted(101, 2, newWasm)}); err != nil {
		t.Fatal(err)
	}
	// Ledger 102: after the upgrade.
	if err := s.ApplyEvents(ctx, "plimsoll-events", "c", 102, []soroban.RawEvent{rawAt(102, 1)}, nil); err != nil {
		t.Fatal(err)
	}

	got := codeOf(t, url)
	want := map[string][2]any{
		eventID(100, 1): {nil, nil},     // before any known epoch
		eventID(101, 1): {oldWasm, 1},   // the old code, version known
		eventID(101, 2): {oldWasm, 1},   // the upgrade event is the old code's last
		eventID(101, 3): {newWasm, nil}, // the new code, version not yet read
		eventID(102, 1): {newWasm, nil},
	}
	for id, w := range want {
		if got[id] != w {
			t.Errorf("%s: code = %v, want %v", id, got[id], w)
		}
	}

	// The upgrade's epoch has not been read yet.
	if need, _ := s.ContractCodeNeedsRead(ctx, codeContract); !need {
		t.Fatal("a new upgrade epoch needs a read")
	}
	if err := s.RecordContractCode(ctx, codeContract, soroban.ContractCode{WasmHash: newWasm, Version: &v2, Ledger: 102}); err != nil {
		t.Fatal(err)
	}
	got = codeOf(t, url)
	for _, id := range []string{eventID(101, 3), eventID(102, 1)} {
		if got[id] != [2]any{newWasm, 2} {
			t.Errorf("%s after the read: %v", id, got[id])
		}
	}
	if got[eventID(101, 1)] != [2]any{oldWasm, 1} {
		t.Errorf("the old code's events changed: %v", got[eventID(101, 1)])
	}

	epochs, err := s.ContractCodeEpochs(ctx, codeContract)
	if err != nil {
		t.Fatal(err)
	}
	if len(epochs) != 2 || epochs[0].Source != CodeSourceChain || epochs[0].StartsAfter != eventID(101, 0) ||
		epochs[1].Source != CodeSourceEvent || epochs[1].StartsAfter != eventID(101, 2) ||
		epochs[1].Version == nil || *epochs[1].Version != 2 {
		t.Fatalf("epochs = %+v", epochs)
	}

	// Replaying the upgrade (a replay or a re-ingested page) changes nothing.
	if err := s.ApplyEvents(ctx, "plimsoll-events", "c", 101, raw,
		[]any{upgradeExecuted(101, 2, newWasm)}); err != nil {
		t.Fatal(err)
	}
	if again := codeOf(t, url); again[eventID(101, 3)] != [2]any{newWasm, 2} {
		t.Errorf("replay lost the version: %v", again[eventID(101, 3)])
	}
}

// A read that finds code the indexer has no upgrade for yet (ingestion is
// behind) records nothing but the read: the upgrade event will open the epoch.
func TestLiveCodeAheadOfIngestionIsNotGuessed(t *testing.T) {
	s, _ := openStore(t)
	ctx := context.Background()
	v1, v2 := uint32(1), uint32(2)
	if err := s.RecordContractCode(ctx, codeContract, soroban.ContractCode{WasmHash: oldWasm, Version: &v1, Ledger: 50}); err != nil {
		t.Fatal(err)
	}
	if err := s.ApplyEvents(ctx, "plimsoll-events", "c", 60, nil, []any{upgradeExecuted(60, 1, newWasm)}); err != nil {
		t.Fatal(err)
	}
	// Ingestion is behind a second upgrade: the read is noted, nothing else.
	if err := s.RecordContractCode(ctx, codeContract, soroban.ContractCode{WasmHash: strings.Repeat("0c", 32), Version: &v2, Ledger: 70}); err != nil {
		t.Fatal(err)
	}
	epochs, err := s.ContractCodeEpochs(ctx, codeContract)
	if err != nil {
		t.Fatal(err)
	}
	if len(epochs) != 2 || epochs[1].WasmHash != newWasm || epochs[1].Version != nil || epochs[1].ProbedAt == nil {
		t.Fatalf("epochs = %+v", epochs)
	}
}

func proposed(id string, ledger uint32, hash string, executable uint32) soroban.UpgradeProposed {
	return soroban.UpgradeProposed{
		Meta:               soroban.Meta{ID: id, Ledger: ledger, Contract: codeContract, TxHash: "tx-" + id, ClosedAt: time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)},
		WasmHash:           hash,
		ExecutableAtLedger: executable,
	}
}

// A proposal is pending until it is executed or cancelled, or a later
// proposal supersedes it (#285).
func TestTimeLockedActionLifecycle(t *testing.T) {
	s, _ := openStore(t)
	ctx := context.Background()
	other := "CREGISTRYCODETEST"

	apply := func(events ...any) {
		t.Helper()
		if err := s.ApplyEvents(ctx, "plimsoll-events", "c", 0, nil, events); err != nil {
			t.Fatal(err)
		}
	}
	first := proposed(eventID(10, 1), 10, oldWasm, 10+17_280)
	otherProposal := proposed(eventID(10, 2), 10, oldWasm, 20+17_280)
	otherProposal.Contract = other
	apply(first, otherProposal)

	pending, err := s.TimeLockedActions(ctx, ActionPending, "", 10)
	if err != nil || len(pending) != 2 {
		t.Fatalf("pending = %+v, %v", pending, err)
	}
	if pending[0].Contract != codeContract || pending[0].Action != ActionUpgrade ||
		pending[0].ExecutableAtLedger != 10+17_280 || pending[0].ProposedTxHash != "tx-"+first.ID {
		t.Errorf("first pending = %+v", pending[0])
	}

	// A new proposal on the same contract supersedes the first only.
	second := proposed(eventID(20, 1), 20, newWasm, 20+17_280)
	apply(second)
	mine, _ := s.TimeLockedActions(ctx, "", codeContract, 10)
	if len(mine) != 2 || mine[0].Status != ActionSuperseded || mine[0].ResolvedEventID == nil ||
		*mine[0].ResolvedEventID != second.ID || mine[1].Status != ActionPending {
		t.Fatalf("after a second proposal = %+v", mine)
	}

	// Executing installs the pending hash.
	apply(upgradeExecuted(20+17_280, 1, newWasm))
	mine, _ = s.TimeLockedActions(ctx, ActionExecuted, codeContract, 10)
	if len(mine) != 1 || mine[0].WasmHash != newWasm || mine[0].ResolvedLedger == nil || *mine[0].ResolvedLedger != 20+17_280 {
		t.Fatalf("executed = %+v", mine)
	}

	// Cancelling resolves the other contract's proposal.
	cancel := soroban.UpgradeCancelled{Meta: soroban.Meta{ID: eventID(30, 1), Ledger: 30, Contract: other, TxHash: "tx-c"}, WasmHash: oldWasm}
	apply(cancel)
	if p, _ := s.TimeLockedActions(ctx, ActionPending, "", 10); len(p) != 0 {
		t.Fatalf("still pending = %+v", p)
	}
	cancelled, _ := s.TimeLockedActions(ctx, ActionCancelled, other, 10)
	if len(cancelled) != 1 || *cancelled[0].ResolvedTxHash != "tx-c" {
		t.Fatalf("cancelled = %+v", cancelled)
	}
	// Replaying any of it changes nothing.
	apply(first, second, cancel)
	if all, _ := s.TimeLockedActions(ctx, "", "", 10); len(all) != 3 {
		t.Fatalf("after replay = %+v", all)
	}
	if p, _ := s.TimeLockedActions(ctx, ActionPending, "", 10); len(p) != 0 {
		t.Fatalf("replay reopened an action: %+v", p)
	}
}
