package soroban

import (
	"math/big"
	"testing"
	"time"

	protocol "github.com/stellar/go-stellar-sdk/protocols/rpc"
	"github.com/stellar/go-stellar-sdk/xdr"
)

// delegateAddr is a second account address, distinct from gAddr.
const delegateAddr = "GAAZI4TCR3TY5OJHCTJC2A4QSY6CJWJH5IAJTGKIN2ER7LBNVKOCCWN7"

func registryEvent(t *testing.T, name string, value *xdr.ScVal) protocol.EventInfo {
	t.Helper()
	ev := protocol.EventInfo{
		ID:              "0000000042-0000000001",
		Ledger:          42,
		LedgerClosedAt:  "2026-12-01T12:00:00Z",
		ContractID:      cAddr,
		TransactionHash: "feed",
		TopicXDR:        []string{b64(t, sym(name)), b64(t, check(t)(AddressVal(gAddr)))},
	}
	if value != nil {
		ev.ValueXDR = b64(t, *value)
	}
	return ev
}

func TestDecodeDelegateSet(t *testing.T) {
	v := mapVal("delegate", check(t)(AddressVal(delegateAddr)))
	got, err := Decode(registryEvent(t, EventDelegateSet, &v))
	if err != nil {
		t.Fatal(err)
	}
	d, ok := got.(DelegateSet)
	if !ok {
		t.Fatalf("got %T", got)
	}
	if d.Reporter != gAddr || d.Delegate != delegateAddr {
		t.Errorf("%+v", d)
	}
	if d.Ledger != 42 || d.TxHash != "feed" || !d.ClosedAt.Equal(time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)) {
		t.Errorf("meta %+v", d.Meta)
	}
}

func TestDecodeDelegateSetWithoutDelegateIsError(t *testing.T) {
	v := mapVal()
	if _, err := Decode(registryEvent(t, EventDelegateSet, &v)); err == nil {
		t.Fatal("expected an error for a delegate_set without a delegate")
	}
}

func TestDecodeDelegateRevoked(t *testing.T) {
	withDelegate := mapVal("delegate", check(t)(AddressVal(delegateAddr)))
	void := xdr.ScVal{Type: xdr.ScValTypeScvVoid}
	for _, tc := range []struct {
		name  string
		value *xdr.ScVal
		want  string
	}{
		{"names the delegate", &withDelegate, delegateAddr},
		{"no data", nil, ""},
		{"void data", &void, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := Decode(registryEvent(t, EventDelegateRevoked, tc.value))
			if err != nil {
				t.Fatal(err)
			}
			d, ok := got.(DelegateRevoked)
			if !ok {
				t.Fatalf("got %T", got)
			}
			if d.Reporter != gAddr || d.Delegate != tc.want {
				t.Errorf("%+v", d)
			}
		})
	}
}

func TestDecodeBondEvents(t *testing.T) {
	for _, tc := range []struct {
		name, kind string
	}{
		{EventBondDeposited, BondKindDeposit},
		{EventBondForfeited, BondKindForfeit},
	} {
		t.Run(tc.name, func(t *testing.T) {
			v := mapVal(
				"amount", check(t)(I128Val(big.NewInt(500_0000000))),
				"balance_after", check(t)(I128Val(big.NewInt(1_500_0000000))),
			)
			got, err := Decode(registryEvent(t, tc.name, &v))
			if err != nil {
				t.Fatal(err)
			}
			b, ok := got.(BondChanged)
			if !ok {
				t.Fatalf("got %T", got)
			}
			if b.Reporter != gAddr || b.Kind != tc.kind {
				t.Errorf("%+v", b)
			}
			if b.Amount.Int64() != 500_0000000 || b.BalanceAfter.Int64() != 1_500_0000000 {
				t.Errorf("amount %s balance_after %s", b.Amount, b.BalanceAfter)
			}
		})
	}
}

func TestDecodeBondRejectsBadData(t *testing.T) {
	// I128Val only encodes non-negative values; -1 is all ones in two's
	// complement.
	minusOne := xdr.ScVal{Type: xdr.ScValTypeScvI128, I128: &xdr.Int128Parts{Hi: -1, Lo: xdr.Uint64(^uint64(0))}}
	negative := mapVal(
		"amount", minusOne,
		"balance_after", check(t)(I128Val(big.NewInt(0))),
	)
	missing := mapVal("amount", check(t)(I128Val(big.NewInt(1))))
	for name, v := range map[string]xdr.ScVal{"negative amount": negative, "missing balance_after": missing} {
		t.Run(name, func(t *testing.T) {
			if _, err := Decode(registryEvent(t, EventBondDeposited, &v)); err == nil {
				t.Fatal("expected an error")
			}
		})
	}
}
