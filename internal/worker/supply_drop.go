package worker

import (
	"context"
	"fmt"
	"log/slog"
	"math/big"
	"os"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/coverage"
	"github.com/plimsoll-protocol/plimsoll-indexer/internal/soroban"
	"github.com/plimsoll-protocol/plimsoll-indexer/internal/webhook"
)

const defaultSupplyDropThreshold = "0.10"

// SupplyDropEvent describes a supply snapshot that crossed the configured
// drop threshold.
type SupplyDropEvent struct {
	Asset        string
	Previous     string
	Current      string
	DropFraction float64
}

type supplyDropNotifier interface {
	NotifySupplyDrop(context.Context, SupplyDropEvent) error
}

func GetSupplyDropThreshold() float64 {
	threshold := supplyDropThreshold()
	value, _ := threshold.Float64()
	return value
}

func supplyDropThreshold() *big.Rat {
	raw := os.Getenv("SUPPLY_DROP_THRESHOLD")
	if raw == "" {
		raw = defaultSupplyDropThreshold
	}
	threshold, ok := new(big.Rat).SetString(raw)
	if !ok || threshold.Sign() < 0 {
		threshold, _ = new(big.Rat).SetString(defaultSupplyDropThreshold)
	}
	return threshold
}

func CheckSupplyDrop(ctx context.Context, dispatcher *webhook.Dispatcher, sac, prevSupplyStr, currSupplyStr string) {
	prev, ok := new(big.Int).SetString(prevSupplyStr, 10)
	if !ok || prev.Sign() <= 0 {
		return
	}
	curr, ok := new(big.Int).SetString(currSupplyStr, 10)
	if !ok || curr.Sign() < 0 {
		return
	}
	dropFraction, detected := supplyDropFraction(prev, curr, supplyDropThreshold())
	if detected {
		slog.Warn("sudden supply drop detected", "sac", sac, "previous", prevSupplyStr, "current", currSupplyStr, "drop_fraction", dropFraction)
		if dispatcher != nil {
			if err := dispatcher.SupplyDrop(ctx, sac, prevSupplyStr, currSupplyStr, dropFraction); err != nil {
				slog.Error("dispatch supply drop alert", "sac", sac, "err", err)
			}
		}
	}
}

func supplyDropFraction(previous, current *big.Int, threshold *big.Rat) (float64, bool) {
	if previous == nil || current == nil || threshold == nil || previous.Sign() <= 0 || current.Sign() < 0 {
		return 0, false
	}
	drop := new(big.Int).Sub(previous, current)
	if drop.Sign() <= 0 {
		return 0, false
	}

	// Compare ratios by cross multiplication so the threshold decision does not
	// lose precision for NUMERIC(40,0) values.
	left := new(big.Int).Mul(drop, threshold.Denom())
	right := new(big.Int).Mul(previous, threshold.Num())
	if left.Cmp(right) <= 0 {
		return 0, false
	}
	fraction, _ := new(big.Rat).SetFrac(drop, previous).Float64()
	return fraction, true
}

func (in *Ingester) findSupplyDrops(ctx context.Context, events []any) ([]SupplyDropEvent, error) {
	hasSupply := false
	for _, event := range events {
		if _, ok := event.(soroban.SupplyPosted); ok {
			hasSupply = true
			break
		}
	}
	if !hasSupply {
		return nil, nil
	}

	type historyStore interface {
		SupplyHistory(context.Context, string, int) ([]coverage.Supply, error)
	}
	history, ok := in.Store.(historyStore)
	if !ok {
		return nil, fmt.Errorf("supply drop detection requires supply history access")
	}

	previousAmounts := make(map[string]*big.Int)
	previousLedgers := make(map[string]uint32)
	loaded := make(map[string]bool)
	var alerts []SupplyDropEvent
	threshold := supplyDropThreshold()
	for _, event := range events {
		supply, ok := event.(soroban.SupplyPosted)
		if !ok {
			continue
		}
		if !loaded[supply.SAC] {
			rows, err := history.SupplyHistory(ctx, supply.SAC, 1)
			if err != nil {
				return nil, fmt.Errorf("read previous supply for %s: %w", supply.SAC, err)
			}
			if len(rows) > 0 {
				previousAmounts[supply.SAC] = rows[0].Amount
				previousLedgers[supply.SAC] = rows[0].Ledger
			}
			loaded[supply.SAC] = true
		}
		if supply.AtLedger <= previousLedgers[supply.SAC] {
			continue
		}
		if fraction, detected := supplyDropFraction(previousAmounts[supply.SAC], supply.Amount, threshold); detected {
			alerts = append(alerts, SupplyDropEvent{
				Asset:        supply.SAC,
				Previous:     previousAmounts[supply.SAC].String(),
				Current:      supply.Amount.String(),
				DropFraction: fraction,
			})
		}
		previousAmounts[supply.SAC] = new(big.Int).Set(supply.Amount)
		previousLedgers[supply.SAC] = supply.AtLedger
	}
	return alerts, nil
}

func (in *Ingester) notifySupplyDrops(ctx context.Context, alerts []SupplyDropEvent) {
	for _, alert := range alerts {
		in.Log.Warn("sudden supply drop detected",
			"sac", alert.Asset, "previous", alert.Previous, "current", alert.Current,
			"drop_fraction", alert.DropFraction)
		if in.SupplyDropNotifier != nil {
			if err := in.SupplyDropNotifier.NotifySupplyDrop(ctx, alert); err != nil {
				in.Log.Error("send supply drop notification", "sac", alert.Asset, "err", err)
			}
		}
		if in.SupplyDropDispatcher != nil {
			if err := in.SupplyDropDispatcher.SupplyDrop(ctx, alert.Asset, alert.Previous, alert.Current, alert.DropFraction); err != nil {
				in.Log.Error("dispatch supply drop webhook", "sac", alert.Asset, "err", err)
			}
		}
	}
}
