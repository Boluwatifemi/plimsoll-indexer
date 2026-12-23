package store

import (
	"context"
	"testing"
	"time"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/coverage"
)

func TestTierHistoryReportsReturnsPostingOrder(t *testing.T) {
	s, _ := openStore(t)
	ctx := context.Background()
	t0 := time.Date(2026, 11, 24, 12, 0, 0, 0, time.UTC)
	applyForTest(t, s,
		listed(t, testSAC, "PUSD", 10, t0),
		reportAt(t, "report-2", testSAC, coverage.TierAuditorSigned, 1200, t0.Add(2*time.Hour), 12),
		reportAt(t, "report-1", testSAC, coverage.TierTranscribed, 1100, t0, 10),
	)

	got, err := s.TierHistoryReports(ctx, testSAC)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 {
		t.Fatalf("TierHistoryReports returned %d reports, want 2", len(got))
	}
	if got[0].Tier != coverage.TierTranscribed || got[0].Amount.String() != "1100" ||
		got[0].Reporter != "GREPORTER" || got[0].DocURI != "https://example.org/report" {
		t.Fatalf("first report = %+v", got[0])
	}
	if got[1].Tier != coverage.TierAuditorSigned || !got[1].AsOf.Equal(t0.Add(2*time.Hour)) {
		t.Fatalf("second report = %+v", got[1])
	}
}
