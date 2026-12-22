package soroban

import (
	"strings"
	"testing"

	"github.com/stellar/go-stellar-sdk/xdr"
)

// The three time-locked upgrade events of the ledger and the registry decode
// with the wasm hash from their topic (#283, #285).
func TestDecodeUpgradeEvents(t *testing.T) {
	hash := strings.Repeat("ab", 32)
	topic := check(t)(BytesN32Val(hash))
	void := xdr.ScVal{Type: xdr.ScValTypeScvVoid}

	data := mapVal("executable_at_ledger", U32Val(17_322))
	got, err := Decode(eventInfo(t, &data, sym("upgrade_proposed"), topic))
	if err != nil {
		t.Fatal(err)
	}
	if p, ok := got.(UpgradeProposed); !ok || p.WasmHash != hash || p.ExecutableAtLedger != 17_322 || p.Ledger != 42 {
		t.Fatalf("upgrade_proposed = %#v", got)
	}

	got, err = Decode(eventInfo(t, &void, sym("upgrade_executed"), topic))
	if err != nil {
		t.Fatal(err)
	}
	if e, ok := got.(UpgradeExecuted); !ok || e.WasmHash != hash || e.TxHash != "tx" {
		t.Fatalf("upgrade_executed = %#v", got)
	}

	empty := mapVal()
	got, err = Decode(eventInfo(t, &empty, sym("upgrade_cancelled"), topic))
	if err != nil {
		t.Fatal(err)
	}
	if c, ok := got.(UpgradeCancelled); !ok || c.WasmHash != hash {
		t.Fatalf("upgrade_cancelled = %#v", got)
	}
}

// A malformed upgrade event fails with its id rather than storing a guess.
func TestDecodeUpgradeRejectsMalformed(t *testing.T) {
	topic := check(t)(BytesN32Val(strings.Repeat("ab", 32)))
	if _, err := Decode(eventInfo(t, nil, sym("upgrade_executed"))); err == nil {
		t.Fatal("an upgrade without its hash decoded")
	}
	data := mapVal("other", U32Val(1))
	if _, err := Decode(eventInfo(t, &data, sym("upgrade_proposed"), topic)); err == nil ||
		!strings.Contains(err.Error(), "executable_at_ledger") {
		t.Fatalf("a proposal without its ledger = %v", err)
	}
}
