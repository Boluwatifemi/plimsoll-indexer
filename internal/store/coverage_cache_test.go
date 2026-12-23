package store

import (
	"context"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/coverage"
)

func cacheLog() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func TestCoverageCacheReadsThroughAndInvalidates(t *testing.T) {
	s, url := openStore(t)
	redisSrv := miniredis.RunT(t)
	ctx := context.Background()
	fixed := time.Date(2026, 11, 24, 12, 0, 0, 0, time.UTC)

	applyForTest(t, s,
		listed(t, testSAC, "PUSD", 10, fixed),
		supplyAt(t, "supply-1", testSAC, 1000, 10, 10, fixed, "hash-1"),
		reportAt(t, "report-1", testSAC, coverage.TierTranscribed, 1100, fixed, 10),
	)
	if err := s.EnableCoverageCache(ctx, "redis://"+redisSrv.Addr(), time.Minute, cacheLog()); err != nil {
		t.Fatalf("enable cache: %v", err)
	}

	// The first read misses and fills Redis.
	got, err := s.BatchCoverage(ctx, []string{testSAC, "missing"})
	if err != nil {
		t.Fatal(err)
	}
	if got[testSAC].Supply == nil || got[testSAC].Supply.Amount.String() != "1000" ||
		got[testSAC].Reports[coverage.TierTranscribed].Amount.String() != "1100" {
		t.Fatalf("batch coverage = %+v", got[testSAC])
	}
	if len(redisSrv.Keys()) < 2 {
		t.Fatalf("redis keys after fill = %v, want epoch and data", redisSrv.Keys())
	}
	// The cached data round-trips through every wrapper.
	sp, err := s.LatestSupply(ctx, testSAC)
	if err != nil || sp == nil || sp.Amount.String() != "1000" || sp.Ledger != 10 {
		t.Fatalf("cached LatestSupply = %+v, err=%v", sp, err)
	}
	reports, err := s.LatestReports(ctx, testSAC)
	if err != nil || reports[coverage.TierTranscribed].Amount.String() != "1100" ||
		reports[coverage.TierTranscribed].Reporter != "GREPORTER" {
		t.Fatalf("cached LatestReports = %+v, err=%v", reports, err)
	}
	bySAC, err := s.LatestReportsBySAC(ctx, []string{testSAC})
	if err != nil || bySAC[testSAC][coverage.TierTranscribed].Amount.String() != "1100" {
		t.Fatalf("cached LatestReportsBySAC = %+v, err=%v", bySAC, err)
	}
	supplies, err := s.LatestSupplies(ctx, []string{testSAC})
	if err != nil || supplies[testSAC] == nil || supplies[testSAC].Amount.String() != "1000" {
		t.Fatalf("cached LatestSupplies = %+v, err=%v", supplies, err)
	}

	// A direct SQL write does not touch the cache. The cached value is served
	// until an indexer write or the TTL invalidates it, proving reads hit Redis.
	execSQL(t, url, `
		INSERT INTO reserve_reports
		  (event_id, sac, tier, amount, as_of, reporter, doc_hash, doc_uri, posted_ledger, posted_at, tx_hash)
		VALUES ('direct', $1, 2, 1200, $2, 'GDIRECT', 'h', 'u', 11, $2, 'tx')`,
		testSAC, fixed.Add(time.Hour))
	sp, err = s.LatestSupply(ctx, testSAC)
	if err != nil || sp.Amount.String() != "1000" {
		t.Fatalf("cached supply after direct write = %+v, err=%v", sp, err)
	}
	reports, err = s.LatestReports(ctx, testSAC)
	if err != nil || reports[coverage.TierIssuerSigned].Amount != nil {
		t.Fatalf("cached reports after direct write = %+v, err=%v", reports, err)
	}

	// RefreshLatestCoverage is a write path and bumps the cache epoch.
	if err := s.RefreshLatestCoverage(ctx); err != nil {
		t.Fatal(err)
	}
	reports, err = s.LatestReports(ctx, testSAC)
	if err != nil || reports[coverage.TierIssuerSigned].Amount == nil ||
		reports[coverage.TierIssuerSigned].Amount.String() != "1200" {
		t.Fatalf("reports after invalidation = %+v, err=%v", reports, err)
	}

	// Ingestion invalidation: fill again, apply a new event, and see it.
	next := fixed.Add(2 * time.Hour)
	applyForTest(t, s,
		supplyAt(t, "supply-2", testSAC, 2000, 20, 20, next, "hash-2"),
		reportAt(t, "report-2", testSAC, coverage.TierTranscribed, 1900, next, 20),
	)
	got, err = s.BatchCoverage(ctx, []string{testSAC})
	if err != nil {
		t.Fatal(err)
	}
	if got[testSAC].Supply == nil || got[testSAC].Supply.Amount.String() != "2000" ||
		got[testSAC].Reports[coverage.TierTranscribed].Amount.String() != "1900" {
		t.Fatalf("batch coverage after ingest invalidation = %+v", got[testSAC])
	}
}

func TestCoverageCacheExpiresAndFallsBackOnErrors(t *testing.T) {
	s, url := openStore(t)
	redisSrv := miniredis.RunT(t)
	ctx := context.Background()
	fixed := time.Date(2026, 11, 24, 12, 0, 0, 0, time.UTC)

	applyForTest(t, s,
		listed(t, testSAC, "PUSD", 10, fixed),
		supplyAt(t, "supply-1", testSAC, 1000, 10, 10, fixed, "hash-1"),
		reportAt(t, "report-1", testSAC, coverage.TierTranscribed, 1100, fixed, 10),
	)
	if err := s.EnableCoverageCache(ctx, "redis://"+redisSrv.Addr(), 5*time.Second, cacheLog()); err != nil {
		t.Fatal(err)
	}
	if _, err := s.LatestSupply(ctx, testSAC); err != nil {
		t.Fatal(err)
	}
	execSQL(t, url, `
		INSERT INTO supply_snapshots
		  (event_id, sac, amount, at_ledger, breakdown_hash, poster, posted_ledger, posted_at, tx_hash)
		VALUES ('direct-supply', $1, 3000, 30, 'hash-3', 'G', 30, $2, 'tx')`,
		testSAC, fixed.Add(3*time.Hour))
	// Still cached before expiry.
	sp, err := s.LatestSupply(ctx, testSAC)
	if err != nil || sp == nil || sp.Amount.String() != "1000" {
		t.Fatalf("supply before expiry = %+v, err=%v", sp, err)
	}
	redisSrv.FastForward(6 * time.Second)
	sp, err = s.LatestSupply(ctx, testSAC)
	if err != nil || sp == nil || sp.Amount.String() != "3000" || sp.Ledger != 30 {
		t.Fatalf("supply after expiry = %+v, err=%v", sp, err)
	}

	// Once Redis goes away, reads still succeed from Postgres.
	redisSrv.Close()
	got, err := s.BatchCoverage(ctx, []string{testSAC})
	if err != nil {
		t.Fatalf("database fallback after redis close: %v", err)
	}
	if got[testSAC].Supply == nil || got[testSAC].Supply.Amount.String() != "3000" {
		t.Fatalf("fallback supply = %+v", got[testSAC].Supply)
	}

	// A write with Redis unreachable must not fail either.
	if err := s.SaveDocCheck(ctx, "report-1", "match"); err != nil {
		t.Fatalf("write with redis unavailable: %v", err)
	}
}

func TestEnableCoverageCacheRejectsUnreachableRedis(t *testing.T) {
	s, _ := openStore(t)
	redisSrv := miniredis.RunT(t)
	addr := redisSrv.Addr()
	redisSrv.Close()

	err := s.EnableCoverageCache(context.Background(), "redis://"+addr, time.Minute, cacheLog())
	if err == nil || !strings.Contains(err.Error(), "ping redis") {
		t.Fatalf("EnableCoverageCache error = %v, want ping redis failure", err)
	}
	// The store remains usable from Postgres after a failed enable.
	if _, err := s.BatchCoverage(context.Background(), []string{testSAC}); err != nil {
		t.Fatalf("BatchCoverage without cache: %v", err)
	}
}
