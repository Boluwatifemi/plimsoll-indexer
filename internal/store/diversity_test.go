package store

import (
	"context"
	"testing"
	"time"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/coverage"
	"github.com/plimsoll-protocol/plimsoll-indexer/internal/soroban"
)

func reportBy(t *testing.T, id, reporter string, tier uint32, asOf time.Time, ledger uint32) soroban.ReservePosted {
	t.Helper()
	r := reportAt(t, id, testSAC, tier, 1000, asOf, ledger)
	r.Reporter = reporter
	return r
}

// Every new report recomputes the asset's diversity in the transaction that
// stores it, so the row never lags the reports (#284).
func TestDiversityIsRecomputedAfterEveryReport(t *testing.T) {
	s, _ := openStore(t)
	ctx := context.Background()
	at := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)

	if err := s.ApplyEvents(ctx, "plimsoll-events", "c", 11, nil, []any{
		listed(t, testSAC, "PUSD", 10, at),
		reportBy(t, "0000000011-0001", "GAAA", coverage.TierIssuerSigned, at, 11),
	}); err != nil {
		t.Fatal(err)
	}
	d, err := s.AssetDiversity(ctx, testSAC)
	if err != nil || d == nil {
		t.Fatalf("diversity after one report = %+v, %v", d, err)
	}
	if d.Reporters != 1 || d.Reports != 1 || d.HHIBps != 10_000 || d.TopReporter != "GAAA" ||
		d.TopReporterBps != 10_000 || d.LastEventID != "0000000011-0001" || d.ComputedLedger != 11 {
		t.Fatalf("one reporter = %+v", d)
	}

	// Three more reports: GAAA 2, GBBB 2 -> HHI = (0.5^2 + 0.5^2) = 5,000 bps.
	if err := s.ApplyEvents(ctx, "plimsoll-events", "c", 13, nil, []any{
		reportBy(t, "0000000012-0001", "GBBB", coverage.TierAuditorSigned, at.Add(time.Hour), 12),
		reportBy(t, "0000000013-0001", "GBBB", coverage.TierTranscribed, at.Add(2*time.Hour), 13),
		reportBy(t, "0000000013-0002", "GAAA", coverage.TierIssuerSigned, at.Add(3*time.Hour), 13),
	}); err != nil {
		t.Fatal(err)
	}
	d, err = s.AssetDiversity(ctx, testSAC)
	if err != nil {
		t.Fatal(err)
	}
	if d.Reporters != 2 || d.Tiers != 3 || d.Reports != 4 || d.HHIBps != 5_000 ||
		d.TopReporter != "GAAA" || d.TopReporterBps != 5_000 || d.LastEventID != "0000000013-0002" ||
		d.ComputedLedger != 13 {
		t.Fatalf("two equal reporters = %+v", d)
	}

	// Replaying the same page changes nothing.
	before := *d
	if err := s.ApplyEvents(ctx, "plimsoll-events", "c", 13, nil, []any{
		reportBy(t, "0000000013-0002", "GAAA", coverage.TierIssuerSigned, at.Add(3*time.Hour), 13),
	}); err != nil {
		t.Fatal(err)
	}
	after, err := s.AssetDiversity(ctx, testSAC)
	if err != nil {
		t.Fatal(err)
	}
	before.ComputedAt, after.ComputedAt = time.Time{}, time.Time{}
	if *after != before {
		t.Fatalf("replay changed diversity: %+v -> %+v", before, *after)
	}

	// An asset with no reports has no row.
	if d, err := s.AssetDiversity(ctx, "CNOREPORTS"); err != nil || d != nil {
		t.Fatalf("asset without reports = %+v, %v", d, err)
	}
}

// A report the reconciler recovers from chain is a report too.
func TestDiversityIncludesChainReports(t *testing.T) {
	s, _ := openStore(t)
	ctx := context.Background()
	at := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	if err := s.ApplyEvents(ctx, "plimsoll-events", "c", 11, nil, []any{
		listed(t, testSAC, "PUSD", 10, at),
		reportBy(t, "0000000011-0001", "GAAA", coverage.TierIssuerSigned, at, 11),
	}); err != nil {
		t.Fatal(err)
	}
	added, err := s.SaveChainReport(ctx, testSAC, coverage.Report{
		Tier: coverage.TierAuditorSigned, Amount: reportAt(t, "x", testSAC, 3, 500, at, 1).Amount,
		AsOf: at.Add(time.Hour), PostedAt: at.Add(time.Hour), Reporter: "GCCC",
		DocHash: "d", DocURI: "https://example.org/r",
	})
	if err != nil || !added {
		t.Fatalf("SaveChainReport = %v, %v", added, err)
	}
	d, err := s.AssetDiversity(ctx, testSAC)
	if err != nil {
		t.Fatal(err)
	}
	if d.Reporters != 2 || d.Reports != 2 || d.HHIBps != 5_000 {
		t.Fatalf("with a chain report = %+v", d)
	}
}

// The migration's backfill computes exactly what the Go code does, so a
// database upgraded with reports already stored gets the same rows a fresh
// one builds report by report.
func TestDiversityBackfillMatchesRecomputation(t *testing.T) {
	ctx := context.Background()
	url := newDatabase(t)
	pool := testPool(t, url)
	if err := migrate(ctx, pool, migrationsUpTo(t, 14)); err != nil {
		t.Fatal(err)
	}
	at := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	rows := []struct {
		id, sac, reporter string
		tier              int
		ledger            int
	}{
		{"0000000010-0001", "CASSETONE", "GAAA", 1, 10},
		{"0000000011-0001", "CASSETONE", "GBBB", 2, 11},
		{"0000000012-0001", "CASSETONE", "GBBB", 2, 12},
		{"0000000012-0002", "CASSETONE", "GCCC", 3, 12},
		{"0000000013-0001", "CASSETONE", "GBBB", 3, 13},
		{"0000000020-0001", "CASSETTWO", "GZZZ", 2, 20},
		{"0000000021-0001", "CASSETTWO", "GYYY", 2, 21},
	}
	for i, r := range rows {
		execSQL(t, url, `
			INSERT INTO reserve_reports
			  (event_id, sac, tier, amount, as_of, reporter, doc_hash, doc_uri, posted_ledger, posted_at, tx_hash)
			VALUES ($1, $2, $3, 1000, $4, $5, 'h', 'https://x', $6, $4, 'tx')`,
			r.id, r.sac, r.tier, at.Add(time.Duration(i)*time.Minute), r.reporter, r.ledger)
	}
	if err := migrate(ctx, pool, migrationsFS()); err != nil {
		t.Fatal(err)
	}
	s := &Store{pool: pool}
	for _, sac := range []string{"CASSETONE", "CASSETTWO"} {
		backfilled, err := s.AssetDiversity(ctx, sac)
		if err != nil || backfilled == nil {
			t.Fatalf("%s backfill = %+v, %v", sac, backfilled, err)
		}
		if err := refreshDiversity(ctx, pool, sac); err != nil {
			t.Fatal(err)
		}
		recomputed, err := s.AssetDiversity(ctx, sac)
		if err != nil {
			t.Fatal(err)
		}
		backfilled.ComputedAt, recomputed.ComputedAt = time.Time{}, time.Time{}
		if *backfilled != *recomputed {
			t.Errorf("%s: backfill %+v, recomputed %+v", sac, *backfilled, *recomputed)
		}
	}
	// CASSETONE: GBBB 3 of 5, GAAA 1, GCCC 1 -> (9+1+1)/25 = 4,400 bps.
	one, _ := s.AssetDiversity(ctx, "CASSETONE")
	if one.HHIBps != 4_400 || one.TopReporter != "GBBB" || one.TopReporterBps != 6_000 || one.Tiers != 3 {
		t.Errorf("CASSETONE = %+v", one)
	}
	// CASSETTWO: a tie goes to the lower address.
	two, _ := s.AssetDiversity(ctx, "CASSETTWO")
	if two.TopReporter != "GYYY" || two.HHIBps != 5_000 {
		t.Errorf("CASSETTWO = %+v", two)
	}
}
