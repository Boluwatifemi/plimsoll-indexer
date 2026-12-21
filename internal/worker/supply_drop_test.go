package worker

import (
	"context"
	"math"
	"math/big"
	"testing"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/coverage"
	"github.com/plimsoll-protocol/plimsoll-indexer/internal/soroban"
)

func TestSupplyDropFractionUsesStrictExactThreshold(t *testing.T) {
	threshold := new(big.Rat).SetFrac64(1, 10)
	cases := []struct {
		name         string
		previous     string
		current      string
		wantAlert    bool
		wantFraction float64
	}{
		{name: "exact threshold", previous: "100", current: "90"},
		{name: "greater than threshold", previous: "100", current: "89", wantAlert: true, wantFraction: 0.11},
		{name: "large exact values", previous: "99999999999999999999999999999999999999", current: "89999999999999999999999999999999999999", wantAlert: true, wantFraction: 0.10000000000000002},
		{name: "increase", previous: "100", current: "101"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			previous, _ := new(big.Int).SetString(tc.previous, 10)
			current, _ := new(big.Int).SetString(tc.current, 10)
			got, detected := supplyDropFraction(previous, current, threshold)
			if detected != tc.wantAlert {
				t.Fatalf("detected = %v, want %v", detected, tc.wantAlert)
			}
			if detected && tc.wantFraction != 0 && math.Abs(got-tc.wantFraction) > 1e-12 {
				t.Fatalf("fraction = %.17g, want approximately %.17g", got, tc.wantFraction)
			}
		})
	}
}

func TestSupplyDropThresholdDefaultsToTenPercentAndParsesExactly(t *testing.T) {
	t.Setenv("SUPPLY_DROP_THRESHOLD", "")
	if got := GetSupplyDropThreshold(); got != 0.1 {
		t.Fatalf("default threshold = %v, want 0.1", got)
	}
	t.Setenv("SUPPLY_DROP_THRESHOLD", "1/8")
	if got := supplyDropThreshold(); got.Cmp(new(big.Rat).SetFrac64(1, 8)) != 0 {
		t.Fatalf("threshold = %s, want 1/8", got)
	}
	t.Setenv("SUPPLY_DROP_THRESHOLD", "not-a-number")
	if got := supplyDropThreshold(); got.Cmp(new(big.Rat).SetFrac64(1, 10)) != 0 {
		t.Fatalf("invalid threshold fallback = %s, want 1/10", got)
	}
}

func TestFindSupplyDropsComparesConsecutiveSnapshots(t *testing.T) {
	store := supplyHistoryFixture{amount: big.NewInt(100), ledger: 10}
	ingester := &Ingester{Store: store}
	t.Setenv("SUPPLY_DROP_THRESHOLD", "0.1")
	events := []any{
		supplyEvent("asset", 11, "89"),
		supplyEvent("asset", 12, "80"),
	}
	got, err := ingester.findSupplyDrops(context.Background(), events)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got[0].Previous != "100" || got[0].Current != "89" || got[1].Previous != "89" || got[1].Current != "80" {
		t.Fatalf("alerts = %+v", got)
	}
}

type supplyHistoryFixture struct {
	eventStore
	amount *big.Int
	ledger uint32
}

func (f supplyHistoryFixture) SupplyHistory(_ context.Context, _ string, _ int) ([]coverage.Supply, error) {
	return []coverage.Supply{{Amount: new(big.Int).Set(f.amount), Ledger: f.ledger}}, nil
}

func supplyEvent(sac string, ledger uint32, amount string) soroban.SupplyPosted {
	n, _ := new(big.Int).SetString(amount, 10)
	return soroban.SupplyPosted{Meta: soroban.Meta{Ledger: ledger}, SAC: sac, Amount: n, AtLedger: ledger}
}
