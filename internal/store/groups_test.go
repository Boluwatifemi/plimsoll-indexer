package store

import (
	"context"
	"math"
	"slices"
	"testing"
	"time"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/soroban"
)

func TestAssetGroupLifecycle(t *testing.T) {
	s, _ := openStore(t)
	ctx := context.Background()
	at := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	meta := func(id string, ledger uint32) soroban.Meta { return soroban.Meta{ID: id, Ledger: ledger, ClosedAt: at} }
	state := func(wantActive bool, wantBps int64, wantMembers ...string) {
		t.Helper()
		var active bool
		var bps int64
		if err := s.pool.QueryRow(ctx, `SELECT active, min_coverage_bps FROM asset_groups WHERE group_id = 'usd'`).Scan(&active, &bps); err != nil {
			t.Fatal(err)
		}
		var members []string
		if err := s.pool.QueryRow(ctx, `SELECT COALESCE(array_agg(sac ORDER BY sac), '{}') FROM asset_group_members WHERE group_id = 'usd'`).Scan(&members); err != nil {
			t.Fatal(err)
		}
		if active != wantActive || bps != wantBps || !slices.Equal(members, wantMembers) {
			t.Fatalf("group = active %t, %d bps, %v; want %t, %d, %v", active, bps, members, wantActive, wantBps, wantMembers)
		}
	}

	first := soroban.AssetGroupSet{Meta: meta("0000000010-1", 10), GroupID: "usd", Members: []string{"CA", "CB", "CA"}, MinCoverageBps: 10_000}
	second := soroban.AssetGroupSet{Meta: meta("0000000020-1", 20), GroupID: "usd", Members: []string{"CB", "CC"}, MinCoverageBps: math.MaxUint32}
	removed := soroban.AssetGroupRemoved{Meta: meta("0000000030-1", 30), GroupID: "usd"}

	applyForTest(t, s, first)
	state(true, 10_000, "CA", "CB")
	applyForTest(t, s, second)
	state(true, math.MaxUint32, "CB", "CC")
	applyForTest(t, s, first)
	state(true, math.MaxUint32, "CB", "CC")
	applyForTest(t, s, removed)
	state(false, math.MaxUint32)
	applyForTest(t, s, first, second)
	state(false, math.MaxUint32)
	// A removed group can be created again.
	applyForTest(t, s, soroban.AssetGroupSet{Meta: meta("0000000040-1", 40), GroupID: "usd", Members: []string{"CA"}, MinCoverageBps: 9_000})
	state(true, 9_000, "CA")
}

// Figures are kept for a group whose creation was missed, once per event.
func TestGroupCoverageHistory(t *testing.T) {
	s, _ := openStore(t)
	at := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	figure := func(id string, ledger, bps uint32, covered bool) soroban.GroupCoverageUpdated {
		return soroban.GroupCoverageUpdated{Meta: soroban.Meta{ID: id, Ledger: ledger, ClosedAt: at}, GroupID: "usd", CoverageBps: bps, Covered: covered}
	}
	one, two := figure("0000000010-1", 10, 10_200, true), figure("0000000020-1", 20, 9_900, false)
	applyForTest(t, s, one, two)
	applyForTest(t, s, one, two)
	var count, latest int64
	var covered bool
	if err := s.pool.QueryRow(context.Background(), `
		SELECT count(*) OVER (), coverage_bps, covered FROM asset_group_coverage
		WHERE group_id = 'usd' ORDER BY ledger DESC, event_id DESC LIMIT 1`).Scan(&count, &latest, &covered); err != nil {
		t.Fatal(err)
	}
	if count != 2 || latest != 9_900 || covered {
		t.Errorf("count %d, latest %d covered %t; want 2, 9900, false", count, latest, covered)
	}
}
