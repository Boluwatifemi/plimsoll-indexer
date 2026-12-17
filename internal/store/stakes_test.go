package store

import (
	"context"
	"math/big"
	"testing"
	"time"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/coverage"
	"github.com/plimsoll-protocol/plimsoll-indexer/internal/soroban"
)

func stakeChange(id, reporter string, ledger uint32, from, to int64, at time.Time) soroban.StakeChanged {
	return soroban.StakeChanged{
		Meta:     soroban.Meta{ID: id, Ledger: ledger, ClosedAt: at},
		Reporter: reporter, OldStake: big.NewInt(from), NewStake: big.NewInt(to),
	}
}

func TestAssetReporterStakes(t *testing.T) {
	s, _ := openStore(t)
	ctx := context.Background()
	at := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	set := func(id, addr, name string) soroban.ReporterSet {
		return soroban.ReporterSet{Meta: soroban.Meta{ID: id, Ledger: 5, ClosedAt: at}, Reporter: addr, Role: coverage.RoleAuditor, Name: name}
	}
	by := func(id, addr string, tier uint32, asOf time.Time) soroban.ReservePosted {
		r := reportAt(t, id, testSAC, tier, 1000, asOf, 10)
		r.Reporter = addr
		return r
	}
	applyForTest(t, s,
		listed(t, testSAC, "PUSD", 1, at),
		set("set-a", "GAUD", "Auditor"), set("set-r", "GGONE", "Revoked"),
		stakeChange("stake-a", "GAUD", 6, 0, 300, at),
		stakeChange("stake-r", "GGONE", 6, 0, 900, at),
		by("r1", "GAUD", coverage.TierTranscribed, at),
		by("r2", "GAUD", coverage.TierAuditorSigned, at.Add(-time.Hour)),
		by("r3", "GGONE", coverage.TierAuditorSigned, at),
		by("r4", "GUNKNOWN", coverage.TierTranscribed, at),
		soroban.ReporterRevoked{Meta: soroban.Meta{ID: "rev", Ledger: 11, ClosedAt: at}, Reporter: "GGONE"},
	)

	got, err := s.AssetReporterStakes(ctx, testSAC, coverage.TierTranscribed)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got[0].Reporter != "GAUD" || got[1].Reporter != "GUNKNOWN" {
		t.Fatalf("reporters = %+v, want GAUD and GUNKNOWN without the revoked one", got)
	}
	aud := got[0]
	if aud.Name == nil || *aud.Name != "Auditor" || aud.Tier != coverage.TierAuditorSigned ||
		aud.ReportCount != 2 || !aud.LastReportAsOf.Equal(at) || aud.Stake == nil || aud.Stake.Int64() != 300 {
		t.Errorf("GAUD = %+v", aud)
	}
	if got[1].Stake != nil || got[1].Name != nil {
		t.Errorf("GUNKNOWN = %+v, want no stake and no name", got[1])
	}

	strong, err := s.AssetReporterStakes(ctx, testSAC, coverage.TierAuditorSigned)
	if err != nil || len(strong) != 1 || strong[0].ReportCount != 1 {
		t.Errorf("auditor tier = %+v, %v; want GAUD with one report", strong, err)
	}
}

func TestStakeOrdering(t *testing.T) {
	s, _ := openStore(t)
	ctx := context.Background()
	at := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	stake := func() int64 {
		t.Helper()
		var n int64
		if err := s.pool.QueryRow(ctx, `SELECT stake::bigint FROM reporter_stakes WHERE address = 'GAUD'`).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}

	applyForTest(t, s, stakeChange("0000000020-2", "GAUD", 20, 100, 500, at))
	// Replaying history, including an earlier event of the same ledger, must
	// not bring an old stake back.
	applyForTest(t, s, stakeChange("0000000010-1", "GAUD", 10, 0, 50, at), stakeChange("0000000020-1", "GAUD", 20, 50, 100, at))
	if got := stake(); got != 500 {
		t.Fatalf("stake after a replay = %d, want 500", got)
	}

	// The reconciler corrects what ingestion missed, once.
	for i, want := range []bool{true, false} {
		changed, err := s.SaveChainStake(ctx, "GAUD", big.NewInt(800))
		if err != nil || changed != want {
			t.Fatalf("save chain stake #%d: changed=%t err=%v, want %t", i, changed, err, want)
		}
	}
	applyForTest(t, s, stakeChange("0000000020-2", "GAUD", 20, 100, 500, at))
	if got := stake(); got != 800 {
		t.Fatalf("replaying a known event undid the correction: stake = %d, want 800", got)
	}
	applyForTest(t, s, stakeChange("0000000030-1", "GAUD", 30, 800, 0, at))
	if got := stake(); got != 0 {
		t.Fatalf("stake after a newer event = %d, want 0", got)
	}
}
