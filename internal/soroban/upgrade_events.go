package soroban

import (
	"github.com/stellar/go-stellar-sdk/xdr"
)

// Upgrade events raised by the coverage ledger and the reporter registry,
// whose upgrades are time-locked: the admin proposes a wasm hash, and it can
// be installed only once UPGRADE_DELAY_LEDGERS have passed
// (plimsoll-contracts, `propose_upgrade` / `execute_upgrade` /
// `cancel_upgrade`).
//
//	upgrade_proposed  topics (sym, wasm_hash bytes32)  data { executable_at_ledger u32 }
//	upgrade_executed  topics (sym, wasm_hash bytes32)  data none
//	upgrade_cancelled topics (sym, wasm_hash bytes32)  data none
//
// A new proposal replaces a pending one and restarts the clock.
const (
	EventUpgradeProposed  = "upgrade_proposed"
	EventUpgradeExecuted  = "upgrade_executed"
	EventUpgradeCancelled = "upgrade_cancelled"
)

// UpgradeProposed is the admin queueing WasmHash for installation once the
// ledger reaches ExecutableAtLedger.
type UpgradeProposed struct {
	Meta
	WasmHash           string
	ExecutableAtLedger uint32
}

// UpgradeExecuted is the pending upgrade being installed. Every later event
// from the contract is emitted by WasmHash's code; the event itself is the
// last one the old code emits.
type UpgradeExecuted struct {
	Meta
	WasmHash string
}

// UpgradeCancelled is the admin withdrawing the pending upgrade.
type UpgradeCancelled struct {
	Meta
	WasmHash string
}

func (d *decoder) upgrade(name string, meta Meta, value xdr.ScVal) (any, error) {
	hash, err := AsHex(d.topic(1))
	d.set(err)
	switch name {
	case EventUpgradeProposed:
		f := d.fields(value)
		out := UpgradeProposed{Meta: meta, WasmHash: hash}
		out.ExecutableAtLedger = d.u32(f, "executable_at_ledger")
		return out, d.wrap(meta.ID, name)
	case EventUpgradeExecuted:
		return UpgradeExecuted{Meta: meta, WasmHash: hash}, d.wrap(meta.ID, name)
	default:
		return UpgradeCancelled{Meta: meta, WasmHash: hash}, d.wrap(meta.ID, name)
	}
}
