package store

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/coverage"
	"github.com/plimsoll-protocol/plimsoll-indexer/internal/soroban"
)

// The version is stored with each event record and comes back from every query
// that returns one, so no endpoint can serve a record that silently lost it.
func TestProtocolVersionPerEventRecord(t *testing.T) {
	s, url := openStore(t)
	ctx := context.Background()
	at := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	v := "1.2.0"

	supply := supplyAt(t, "0001-supply", testSAC, 1000, 20, 20, at, "hash")
	supply.ProtocolVersion = &v
	report := reportAt(t, "0002-report", testSAC, coverage.TierIssuerSigned, 1000, at, 20)
	report.ProtocolVersion = &v
	unversioned := reportAt(t, "0003-report", testSAC, coverage.TierTranscribed, 900, at, 20)
	raw := []soroban.RawEvent{
		{ID: supply.ID, Ledger: 20, ProtocolVersion: &v},
		{ID: unversioned.ID, Ledger: 20},
	}
	if err := s.ApplyEvents(ctx, "plimsoll-events", "c", 20, raw,
		[]any{listed(t, testSAC, "PUSD", 10, at), supply, report, unversioned}); err != nil {
		t.Fatal(err)
	}

	check := func(source string, got, want *string) {
		t.Helper()
		if (got == nil) != (want == nil) || got != nil && *got != *want {
			t.Errorf("%s: version = %v, want %v", source, got, want)
		}
	}
	checkReports := func(source string, reports map[uint32]coverage.Report) {
		t.Helper()
		check(source+" versioned report", reports[coverage.TierIssuerSigned].ProtocolVersion, &v)
		check(source+" unversioned report", reports[coverage.TierTranscribed].ProtocolVersion, nil)
	}

	latest, err := s.LatestSupply(ctx, testSAC)
	if err != nil {
		t.Fatal(err)
	}
	check("LatestSupply", latest.ProtocolVersion, &v)
	supplies, err := s.LatestSupplies(ctx, []string{testSAC})
	if err != nil {
		t.Fatal(err)
	}
	check("LatestSupplies", supplies[testSAC].ProtocolVersion, &v)
	history, err := s.SupplyHistory(ctx, testSAC, 10)
	if err != nil {
		t.Fatal(err)
	}
	check("SupplyHistory", history[0].ProtocolVersion, &v)

	reports, err := s.LatestReports(ctx, testSAC)
	if err != nil {
		t.Fatal(err)
	}
	checkReports("LatestReports", reports)
	bySAC, err := s.LatestReportsBySAC(ctx, []string{testSAC})
	if err != nil {
		t.Fatal(err)
	}
	checkReports("LatestReportsBySAC", bySAC[testSAC])
	batch, err := s.BatchCoverage(ctx, []string{testSAC})
	if err != nil {
		t.Fatal(err)
	}
	check("BatchCoverage supply", batch[testSAC].Supply.ProtocolVersion, &v)
	checkReports("BatchCoverage", batch[testSAC].Reports)

	series, err := s.SeriesReports(ctx, testSAC, at.Add(-time.Hour), at.Add(time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	byTier := map[uint32]coverage.Report{}
	for _, r := range series {
		byTier[r.Tier] = r
	}
	checkReports("SeriesReports", byTier)

	// A stream resuming from storage must send what it would have sent live.
	replayed, err := s.EventsSince(ctx, "0000", 10)
	if err != nil {
		t.Fatal(err)
	}
	for _, ev := range replayed {
		meta := ev.(soroban.WithMeta).EventMeta()
		switch meta.ID {
		case supply.ID, report.ID:
			check("EventsSince "+meta.ID, meta.ProtocolVersion, &v)
		default:
			check("EventsSince "+meta.ID, meta.ProtocolVersion, nil)
		}
	}

	conn, err := pgx.Connect(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(ctx)
	rows, err := conn.Query(ctx, `SELECT id FROM raw_events WHERE protocol_version = $1`, v)
	if err != nil {
		t.Fatal(err)
	}
	ids, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		t.Fatal(err)
	}
	if len(ids) != 1 || ids[0] != supply.ID {
		t.Errorf("raw events at %s = %v, want only %s", v, ids, supply.ID)
	}
}
