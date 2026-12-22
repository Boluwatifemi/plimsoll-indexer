package store

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/coverage"
)

// refreshDiversity recomputes sac's diversity from its reserve reports (#284).
// ApplyEvents calls it in the transaction that stores a new report, and the
// reconciler after a report it recovers from chain, so the row always includes
// the newest report.
func refreshDiversity(ctx context.Context, db dbtx, sac string) error {
	rows, err := db.Query(ctx, `
		SELECT reporter, COUNT(*) FROM reserve_reports WHERE sac = $1 GROUP BY reporter`, sac)
	if err != nil {
		return fmt.Errorf("count reports of %s: %w", sac, err)
	}
	var counts []coverage.ReporterReports
	for rows.Next() {
		var c coverage.ReporterReports
		if err := rows.Scan(&c.Reporter, &c.Reports); err != nil {
			rows.Close()
			return fmt.Errorf("scan report count: %w", err)
		}
		counts = append(counts, c)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return fmt.Errorf("count reports of %s: %w", sac, err)
	}
	var tiers int
	var lastID string
	var lastLedger int64
	err = db.QueryRow(ctx, `
		SELECT (SELECT COUNT(DISTINCT tier) FROM reserve_reports WHERE sac = $1),
		       event_id, posted_ledger
		FROM reserve_reports WHERE sac = $1
		ORDER BY posted_ledger DESC, event_id DESC LIMIT 1`, sac).Scan(&tiers, &lastID, &lastLedger)
	if errors.Is(err, pgx.ErrNoRows) {
		_, err = db.Exec(ctx, `DELETE FROM asset_diversity WHERE sac = $1`, sac)
		return err
	}
	if err != nil {
		return fmt.Errorf("read latest report of %s: %w", sac, err)
	}
	d := coverage.ComputeDiversity(counts, tiers)
	_, err = db.Exec(ctx, `
		INSERT INTO asset_diversity
		  (sac, reporters, tiers, reports, hhi_bps, top_reporter, top_reporter_bps,
		   last_event_id, computed_ledger, computed_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, now())
		ON CONFLICT (sac) DO UPDATE
		SET reporters = EXCLUDED.reporters, tiers = EXCLUDED.tiers, reports = EXCLUDED.reports,
		    hhi_bps = EXCLUDED.hhi_bps, top_reporter = EXCLUDED.top_reporter,
		    top_reporter_bps = EXCLUDED.top_reporter_bps, last_event_id = EXCLUDED.last_event_id,
		    computed_ledger = EXCLUDED.computed_ledger, computed_at = EXCLUDED.computed_at`,
		sac, d.Reporters, d.Tiers, d.Reports, int64(d.HHIBps), d.TopReporter, int64(d.TopReporterBps),
		lastID, lastLedger)
	if err != nil {
		return fmt.Errorf("save diversity of %s: %w", sac, err)
	}
	return nil
}

// AssetDiversity returns sac's stored diversity, nil when it has no reports.
func (s *Store) AssetDiversity(ctx context.Context, sac string) (*coverage.Diversity, error) {
	defer measureQuery("asset_diversity")()
	var d coverage.Diversity
	var hhi, top int64
	var ledger int64
	err := s.pool.QueryRow(ctx, `
		SELECT reporters, tiers, reports, hhi_bps, top_reporter, top_reporter_bps,
		       last_event_id, computed_ledger, computed_at
		FROM asset_diversity WHERE sac = $1`, sac).Scan(&d.Reporters, &d.Tiers, &d.Reports, &hhi,
		&d.TopReporter, &top, &d.LastEventID, &ledger, &d.ComputedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read diversity of %s: %w", sac, err)
	}
	d.HHIBps = uint32(hhi)
	d.TopReporterBps = uint32(top)
	d.ComputedLedger = uint32(ledger)
	d.ComputedAt = d.ComputedAt.UTC()
	return &d, nil
}
