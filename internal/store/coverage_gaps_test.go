package store

import (
	"context"
	"testing"
)

func TestCoverageGapsUsesRecentReportsAndListingLedger(t *testing.T) {
	s, url := openStore(t)
	ctx := context.Background()
	execSQL(t, url, `
		INSERT INTO assets (sac, code, issuer, listed_ledger, listed_at, event_id) VALUES
		  ('asset-no-report', 'NONE', 'issuer', 1, now(), 'listed-none'),
		  ('asset-stale', 'STALE', 'issuer', 1, now(), 'listed-stale'),
		  ('asset-current', 'CURRENT', 'issuer', 1, now(), 'listed-current'),
		  ('asset-chain', 'CHAIN', 'issuer', 1, now(), 'listed-chain');
		INSERT INTO reserve_reports
		  (event_id, sac, tier, amount, as_of, reporter, doc_hash, doc_uri, posted_ledger, posted_at, tx_hash, source)
		VALUES
		  ('report-stale', 'asset-stale', 1, 10, now(), 'reporter', 'hash', '', 100, now(), 'tx', 'event'),
		  ('report-current', 'asset-current', 1, 10, now(), 'reporter', 'hash', '', 101, now(), 'tx', 'event'),
		  ('report-chain', 'asset-chain', 1, 10, now(), 'reporter', 'hash', '', 0, now(), '', 'chain')`)

	gaps, err := s.CoverageGaps(ctx, 200, 100)
	if err != nil {
		t.Fatal(err)
	}
	if len(gaps) != 2 {
		t.Fatalf("gaps = %+v, want the unreported and 100-ledger-old assets", gaps)
	}
	if gaps[0].SAC != "asset-no-report" || gaps[0].LastReportLedger != 1 || gaps[0].GapLedgers != 199 {
		t.Errorf("unreported asset gap = %+v", gaps[0])
	}
	if gaps[1].SAC != "asset-stale" || gaps[1].LastReportLedger != 100 || gaps[1].GapLedgers != 100 {
		t.Errorf("stale asset gap = %+v", gaps[1])
	}
}

func TestCoverageGapsRejectsZeroThreshold(t *testing.T) {
	s, _ := openStore(t)
	if _, err := s.CoverageGaps(context.Background(), 100, 0); err == nil {
		t.Fatal("CoverageGaps accepted a zero threshold")
	}
}
