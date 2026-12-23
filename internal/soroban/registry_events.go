package soroban

import (
	"errors"
	"math/big"

	"github.com/stellar/go-stellar-sdk/xdr"
)

var errNegativeBond = errors.New("bond amount and balance_after must not be negative")

// Reporter delegation and coverage bond events.
//
// Neither is emitted by a released contract yet. The shapes below follow the
// contracts issues that introduce them, so the indexer can store them from the
// first ledger they appear on:
//
//   - plimsoll-contracts#131 (reporter registry): a reporter appoints a hot
//     wallet that may post reports on its behalf, and revokes it again.
//     delegate_set     topics (sym, reporter)  data { delegate: Address }
//     delegate_revoked topics (sym, reporter)  data { delegate: Address } or none
//   - plimsoll-contracts#268 (covered vault): a reporter locks a bond that is
//     forfeited if it stops reporting.
//     bond_deposited   topics (sym, reporter)  data { amount: i128, balance_after: i128 }
//     bond_forfeited   topics (sym, reporter)  data { amount: i128, balance_after: i128 }
//
// Every raw event is kept in raw_events, so if a contract ships a different
// shape, correcting the decoder and running `plimsoll-indexer replay` restores
// the rows without re-reading RPC.
const (
	EventDelegateSet     = "delegate_set"
	EventDelegateRevoked = "delegate_revoked"
	EventBondDeposited   = "bond_deposited"
	EventBondForfeited   = "bond_forfeited"
)

// DelegateSet records a reporter appointing Delegate to post on its behalf.
// A reporter has at most one delegate: setting another replaces the first.
type DelegateSet struct {
	Meta
	Reporter string
	Delegate string
}

// DelegateRevoked records a reporter removing its delegate. Delegate is empty
// when the event does not name it; the reporter's current delegate is the one
// revoked either way.
type DelegateRevoked struct {
	Meta
	Reporter string
	Delegate string
}

// Bond kinds as stored in coverage_bond_events.kind.
const (
	BondKindDeposit = "deposit"
	BondKindForfeit = "forfeit"
)

// BondChanged is a coverage bond deposit or forfeiture. BalanceAfter is the
// reporter's bond as the contract holds it after the change, so the indexed
// balance never depends on having seen every earlier event.
type BondChanged struct {
	Meta
	Reporter     string
	Kind         string
	Amount       *big.Int
	BalanceAfter *big.Int
}

// decodeRegistryEvent decodes the events listed above. handled is false for
// any other event name, so Decode can fall through to "not tracked".
func decodeRegistryEvent(name string, meta Meta, d *decoder, value xdr.ScVal) (ev any, handled bool) {
	switch name {
	case EventDelegateSet:
		f := d.fields(value)
		out := DelegateSet{Meta: meta, Reporter: d.topicAddr(1)}
		out.Delegate = d.addr(f, "delegate")
		return out, true
	case EventDelegateRevoked:
		out := DelegateRevoked{Meta: meta, Reporter: d.topicAddr(1)}
		// The revoke may carry no data at all; only a map that names the
		// delegate is read.
		if value.Type == xdr.ScValTypeScvMap {
			f := d.fields(value)
			if v, ok := f["delegate"]; ok && v.Type != xdr.ScValTypeScvVoid {
				s, err := AsAddress(v)
				d.set(err)
				out.Delegate = s
			}
		}
		return out, true
	case EventBondDeposited, EventBondForfeited:
		f := d.fields(value)
		out := BondChanged{Meta: meta, Reporter: d.topicAddr(1), Kind: BondKindDeposit}
		if name == EventBondForfeited {
			out.Kind = BondKindForfeit
		}
		out.Amount = d.i128(f, "amount")
		out.BalanceAfter = d.i128(f, "balance_after")
		if d.err == nil && (out.Amount.Sign() < 0 || out.BalanceAfter.Sign() < 0) {
			d.set(errNegativeBond)
		}
		return out, true
	default:
		return nil, false
	}
}
