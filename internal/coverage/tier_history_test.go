package coverage

import (
	"testing"
	"time"
)

func TestTierHistoryRecordsOnlyTierChanges(t *testing.T) {
	t0 := time.Date(2026, 10, 1, 12, 0, 0, 0, time.UTC)
	report := func(tier uint32, asOf, postedAt time.Time) Report {
		return Report{Tier: tier, AsOf: asOf, PostedAt: postedAt, Reporter: "G" + TierName(tier)}
	}
	got := TierHistory([]Report{
		// Out of order on input: TierHistory orders by posting time.
		report(TierAuditorSigned, t0.Add(3*time.Hour), t0.Add(4*time.Hour)),
		report(TierTranscribed, t0, t0.Add(time.Hour)),
		// Same tier replacement: no transition.
		report(TierTranscribed, t0.Add(2*time.Hour), t0.Add(2*time.Hour)),
		// Newer as_of at stronger tier replaces the transcribed selection.
		report(TierIssuerSigned, t0.Add(3*time.Hour), t0.Add(3*time.Hour)),
		// An older as_of report does not move coverage back.
		report(TierAuditorSigned, t0.Add(time.Hour), t0.Add(5*time.Hour)),
	}, TierTranscribed)

	if len(got) != 3 {
		t.Fatalf("TierHistory returned %d transitions, want 3: %+v", len(got), got)
	}
	wantTiers := []uint32{TierTranscribed, TierIssuerSigned, TierAuditorSigned}
	wantPrev := []uint32{0, TierTranscribed, TierIssuerSigned}
	for i, tr := range got {
		if tr.Tier != wantTiers[i] || tr.PreviousTier != wantPrev[i] {
			t.Errorf("transition %d = %s from %s, want %s from %s", i,
				TierName(tr.Tier), TierName(tr.PreviousTier), TierName(wantTiers[i]), TierName(wantPrev[i]))
		}
	}
	if !got[0].At.Equal(t0.Add(time.Hour)) || !got[2].At.Equal(t0.Add(4*time.Hour)) {
		t.Errorf("transition times = %v, %v", got[0].At, got[2].At)
	}
}

func TestTierHistoryHonorsMinTier(t *testing.T) {
	t0 := time.Date(2026, 10, 1, 12, 0, 0, 0, time.UTC)
	reports := []Report{
		{Tier: TierTranscribed, AsOf: t0, PostedAt: t0.Add(time.Hour)},
		{Tier: TierAuditorSigned, AsOf: t0, PostedAt: t0.Add(2 * time.Hour)},
	}
	got := TierHistory(reports, TierAuditorSigned)
	if len(got) != 1 || got[0].Tier != TierAuditorSigned || got[0].PreviousTier != 0 {
		t.Fatalf("TierHistory = %+v, want one auditor_signed transition", got)
	}
	if got := TierHistory(nil, TierTranscribed); got != nil {
		t.Fatalf("TierHistory(nil) = %+v, want nil", got)
	}
}
