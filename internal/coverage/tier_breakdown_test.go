package coverage

import (
	"math/big"
	"testing"
	"time"
)

func TestBuildTierBreakdown(t *testing.T) {
	at := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	name := "Acme Audit"
	yes := true
	rows := []ReporterTierReports{
		{Reporter: "GAUD", Name: &name, Registered: &yes, Tier: TierAuditorSigned, Reports: 2, LatestAmount: big.NewInt(1_100), LatestAsOf: at},
		{Reporter: "GISS", Tier: TierIssuerSigned, Reports: 5, LatestAmount: big.NewInt(1_200), LatestAsOf: at.Add(time.Hour)},
		{Reporter: "GISS", Tier: TierTranscribed, Reports: 1, LatestAmount: big.NewInt(900), LatestAsOf: at.Add(-time.Hour)},
		// An older auditor-signed report by someone else: not the tier's latest.
		{Reporter: "GOLD", Tier: TierAuditorSigned, Reports: 2, LatestAmount: big.NewInt(800), LatestAsOf: at.Add(-2 * time.Hour)},
	}
	latest := map[uint32]Report{
		TierAuditorSigned: {Tier: TierAuditorSigned, Amount: big.NewInt(1_100), AsOf: at, Reporter: "GAUD"},
		TierIssuerSigned:  {Tier: TierIssuerSigned, Amount: big.NewInt(1_200), AsOf: at.Add(time.Hour), Reporter: "GISS"},
		TierTranscribed:   {Tier: TierTranscribed, Amount: big.NewInt(900), AsOf: at.Add(-time.Hour), Reporter: "GISS"},
	}
	supply := &Supply{Amount: big.NewInt(1_000)}

	// min_tier 1: the latest report overall is GISS's issuer-signed one.
	b := BuildTierBreakdown(rows, latest, supply, TierTranscribed)
	if b.SelectedTier == nil || *b.SelectedTier != TierIssuerSigned || b.Reports != 10 {
		t.Fatalf("selected = %v, reports = %d", b.SelectedTier, b.Reports)
	}
	if len(b.Tiers) != 3 || b.Tiers[0].Tier != TierAuditorSigned || b.Tiers[0].Reporters != 2 ||
		b.Tiers[0].Reports != 4 || !b.Tiers[1].Selected || b.Tiers[0].Selected {
		t.Fatalf("tiers = %+v", b.Tiers)
	}
	if len(b.Reporters) != 3 || b.Reporters[0].Reporter != "GISS" || b.Reporters[0].ReportShareBps != 6_000 ||
		!b.Reporters[0].Selected {
		t.Fatalf("reporters = %+v", b.Reporters)
	}
	iss := b.Reporters[0].Tiers
	if len(iss) != 2 || iss[0].Tier != TierIssuerSigned || !iss[0].Selected || !iss[0].TierLatest ||
		iss[0].CoverageBps == nil || *iss[0].CoverageBps != 12_000 {
		t.Fatalf("GISS tiers = %+v", iss)
	}
	// Ties in report count go to the lower address: GAUD before GOLD.
	if b.Reporters[1].Reporter != "GAUD" || b.Reporters[2].Reporter != "GOLD" {
		t.Fatalf("order = %s, %s", b.Reporters[1].Reporter, b.Reporters[2].Reporter)
	}
	if old := b.Reporters[2].Tiers[0]; old.TierLatest || old.Selected {
		t.Fatalf("an older report is marked latest: %+v", old)
	}

	// min_tier 3: only the auditor-signed tier qualifies.
	b = BuildTierBreakdown(rows, latest, supply, TierAuditorSigned)
	if b.SelectedTier == nil || *b.SelectedTier != TierAuditorSigned || !b.Reporters[1].Selected || b.Reporters[0].Selected {
		t.Fatalf("min_tier 3: selected %v, reporters %+v", b.SelectedTier, b.Reporters)
	}

	// No supply: no coverage figure. No reports: three empty tiers.
	if b := BuildTierBreakdown(rows, latest, nil, TierTranscribed); b.Reporters[0].Tiers[0].CoverageBps != nil {
		t.Fatal("coverage without a supply snapshot")
	}
	empty := BuildTierBreakdown(nil, nil, nil, TierTranscribed)
	if empty.SelectedTier != nil || len(empty.Tiers) != 3 || len(empty.Reporters) != 0 || empty.Tiers[2].Latest != nil {
		t.Fatalf("empty = %+v", empty)
	}
}
