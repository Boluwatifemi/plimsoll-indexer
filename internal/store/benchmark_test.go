package store

import (
	"context"
	"fmt"
	"math/big"
	"testing"
	"time"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/soroban"
)

// BenchmarkLatestReportsViewAndTable measures the read GET /v1/assets performs for every
// asset: first through latest_coverage, then through the DISTINCT ON query it
// replaced. Run it with `go test ./internal/store -run '^$' -bench LatestReports`.
func BenchmarkLatestReportsViewAndTable(b *testing.B) {
	s, _ := openStore(b)
	sacs := seedLatestReportsBenchmark(b, s, 250, 60)

	ctx := context.Background()
	b.Run("latest_coverage", func(b *testing.B) {
		b.ResetTimer()
		for range b.N {
			for _, sac := range sacs {
				if _, err := s.LatestReports(ctx, sac); err != nil {
					b.Fatal(err)
				}
			}
		}
	})

	b.Run("distinct_on_reserve_reports", func(b *testing.B) {
		b.ResetTimer()
		for range b.N {
			for _, sac := range sacs {
				if _, err := s.queryReports(ctx, `
					SELECT DISTINCT ON (tier) tier, amount::text, as_of, posted_at, reporter, doc_hash, doc_uri, tx_hash, source,
					                           COALESCE(doc_check, '')
					FROM reserve_reports WHERE sac = $1
					ORDER BY tier, as_of DESC`, sac); err != nil {
					b.Fatal(err)
				}
			}
		}
	})
}

// seedLatestReportsBenchmark writes assets and reports directly, bypassing the
// event path so setup does not refresh the materialized view once per row.
func seedLatestReportsBenchmark(b *testing.B, s *Store, assets, reportsPerAsset int) []string {
	b.Helper()
	ctx := context.Background()
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	now := time.Date(2026, 11, 24, 12, 0, 0, 0, time.UTC)
	sacs := make([]string, 0, assets)
	for i := range assets {
		sac := fmt.Sprintf("CBENCH%055d", i)
		sacs = append(sacs, sac)
		if _, err := tx.Exec(ctx, `
			INSERT INTO assets (sac, code, issuer, listed_ledger, listed_at, event_id)
			VALUES ($1, $2, 'GBENCH', 10, $3, $4)`,
			sac, fmt.Sprintf("B%03d", i), now, fmt.Sprintf("bench-asset-%d", i)); err != nil {
			b.Fatal(err)
		}
		for r := range reportsPerAsset {
			tier := r%3 + 1
			if _, err := tx.Exec(ctx, `
				INSERT INTO reserve_reports
				  (event_id, sac, tier, amount, as_of, reporter, doc_hash, doc_uri, posted_ledger, posted_at, tx_hash, source)
				VALUES ($1, $2, $3, $4, $5, 'GBENCH', 'doc', 'https://example.test/report', $6, $5, 'tx', 'event')`,
				fmt.Sprintf("bench-report-%d-%d", i, r), sac, tier, int64(1_000_000+r),
				now.Add(-time.Duration(r)*time.Hour), int64(10+r)); err != nil {
				b.Fatal(err)
			}
		}
	}
	if _, err := tx.Exec(ctx, `REFRESH MATERIALIZED VIEW latest_coverage`); err != nil {
		b.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		b.Fatal(err)
	}
	return sacs
}

// BenchmarkApplyFullPage measures storing one full getEvents page (200 reserve
// reports) on databases of different sizes. Each page rebuilds latest_coverage,
// so the cost grows with the history kept; docs/performance.md quotes it. Run
// it with `go test ./internal/store -run '^$' -bench ApplyFullPage`.
func BenchmarkApplyFullPage(b *testing.B) {
	const page = 200
	for _, size := range []struct{ assets, reportsPerAsset int }{{50, 100}, {250, 400}, {250, 2000}} {
		b.Run(fmt.Sprintf("reports=%d", size.assets*size.reportsPerAsset), func(b *testing.B) {
			s, _ := openStore(b)
			sacs := seedLatestReportsBenchmark(b, s, size.assets, size.reportsPerAsset)
			ctx := context.Background()
			closed := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
			seq := 0
			b.ResetTimer()
			for range b.N {
				raw := make([]soroban.RawEvent, 0, page)
				events := make([]any, 0, page)
				for range page {
					seq++
					meta := soroban.Meta{ID: fmt.Sprintf("bench-%09d", seq), Ledger: uint32(1_000_000 + seq), ClosedAt: closed, TxHash: "tx"}
					raw = append(raw, soroban.RawEvent{ID: meta.ID, Contract: "CLEDGER", Ledger: meta.Ledger, ClosedAt: closed, TxHash: "tx", TopicXDR: []string{"AAAA"}, ValueXDR: "AAAA"})
					events = append(events, soroban.ReservePosted{
						Meta: meta, SAC: sacs[seq%len(sacs)], Tier: 1, Amount: big.NewInt(int64(seq)),
						AsOf: closed.Add(time.Duration(seq) * time.Second), Reporter: "GREPORTER", DocHash: "h", DocURI: "https://issuer.example/r",
					})
				}
				if err := s.ApplyEvents(ctx, "bench", fmt.Sprint(seq), uint32(1_000_000+seq), raw, events); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
