package store

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/coverage"
	"github.com/plimsoll-protocol/plimsoll-indexer/internal/soroban"
)

func TestReportersDueAnchorCheck(t *testing.T) {
	s, _ := openStore(t)
	ctx := context.Background()
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	set := func(id, addr string, ledger uint32, at time.Time) soroban.ReporterSet {
		return soroban.ReporterSet{Meta: soroban.Meta{ID: id, Ledger: ledger, ClosedAt: at}, Reporter: addr, Role: coverage.RoleAuditor, Name: addr}
	}
	registered := now.Add(-48 * time.Hour)
	applyForTest(t, s, set("1", "GFRESH", 1, registered), set("2", "GSTALE", 2, registered), set("3", "GFAILED", 3, registered),
		set("4", "GNEW", 4, registered), set("5", "GGONE", 5, registered), set("6", "GCHANGED", 6, registered),
		soroban.ReporterRevoked{Meta: soroban.Meta{ID: "7", Ledger: 7, ClosedAt: registered}, Reporter: "GGONE"})
	for addr, check := range map[string]coverage.ReporterAnchor{
		"GFRESH":   {Status: coverage.AnchorNotListed, CheckedAt: now.Add(-time.Hour)},
		"GSTALE":   {Status: coverage.AnchorVerified, CheckedAt: now.Add(-25 * time.Hour)},
		"GFAILED":  {Status: coverage.AnchorError, CheckedAt: now.Add(-time.Hour)},
		"GCHANGED": {Status: coverage.AnchorVerified, CheckedAt: now.Add(-2 * time.Hour)},
	} {
		if err := s.SaveReporterAnchor(ctx, addr, check); err != nil {
			t.Fatal(err)
		}
	}
	applyForTest(t, s, set("8", "GCHANGED", 8, now.Add(-time.Minute)))

	due := func(limit int) []string {
		t.Helper()
		got, err := s.ReportersDueAnchorCheck(ctx, now.Add(-24*time.Hour), now.Add(-15*time.Minute), limit)
		if err != nil {
			t.Fatal(err)
		}
		return got
	}
	if got, want := due(10), []string{"GNEW", "GSTALE", "GCHANGED", "GFAILED"}; !slices.Equal(got, want) {
		t.Errorf("due = %v, want %v", got, want)
	}
	if got := due(1); !slices.Equal(got, []string{"GNEW"}) {
		t.Errorf("due with limit 1 = %v, want the unchecked reporter", got)
	}
}

func TestReporterAnchorKeepsLastVerification(t *testing.T) {
	s, _ := openStore(t)
	ctx := context.Background()
	at := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	save := func(a coverage.ReporterAnchor) coverage.ReporterAnchor {
		t.Helper()
		if err := s.SaveReporterAnchor(ctx, "GAUD", a); err != nil {
			t.Fatal(err)
		}
		got, err := s.ReporterAnchors(ctx, []string{"GAUD", "GOTHER"})
		if err != nil || len(got) != 1 {
			t.Fatalf("anchors = %+v, %v", got, err)
		}
		return got["GAUD"]
	}
	save(coverage.ReporterAnchor{Status: coverage.AnchorVerified, HomeDomain: "acme.example", CheckedAt: at, VerifiedAt: &at})
	failed := save(coverage.ReporterAnchor{Status: coverage.AnchorError, HomeDomain: "acme.example", Error: "status 503", CheckedAt: at.Add(time.Hour)})
	if failed.Status != coverage.AnchorError || failed.Error != "status 503" || failed.VerifiedAt == nil || !failed.VerifiedAt.Equal(at) {
		t.Errorf("after a failed check = %+v, want the earlier verification kept", failed)
	}
	moved := save(coverage.ReporterAnchor{Status: coverage.AnchorError, HomeDomain: "other.example", CheckedAt: at.Add(2 * time.Hour)})
	if moved.VerifiedAt != nil {
		t.Errorf("after a change of domain = %+v, want no verification", moved)
	}
}
