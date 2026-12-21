package store

import (
	"context"
	"fmt"
)

// CoverageGap identifies an asset whose most recent live report is older than
// the configured ledger window.
type CoverageGap struct {
	SAC              string
	LastReportLedger uint32
	CurrentLedger    uint32
	GapLedgers       uint32
}

// CoverageGaps returns listed assets whose newest report is at least
// minLedgers behind currentLedger. A report recovered from live contract state
// is current even though its original posting ledger is unavailable.
func (s *Store) CoverageGaps(ctx context.Context, currentLedger, minLedgers uint32) ([]CoverageGap, error) {
	if minLedgers == 0 {
		return nil, fmt.Errorf("coverage gap threshold must be positive")
	}
	rows, err := s.pool.Query(ctx, `
		WITH latest_event_reports AS (
		    SELECT DISTINCT ON (sac) sac, posted_ledger
		    FROM reserve_reports
		    WHERE source = 'event' AND posted_ledger > 0
		    ORDER BY sac, posted_ledger DESC
		),
		chain_reports AS (
		    SELECT sac FROM reserve_reports WHERE source = 'chain' GROUP BY sac
		)
		SELECT a.sac,
		       CASE WHEN c.sac IS NOT NULL THEN $1::bigint
		            ELSE GREATEST(a.listed_ledger, COALESCE(r.posted_ledger, a.listed_ledger))
		       END AS last_report_ledger,
		       $1::bigint AS current_ledger
		FROM assets a
		LEFT JOIN latest_event_reports r ON r.sac = a.sac
		LEFT JOIN chain_reports c ON c.sac = a.sac
		WHERE $1::bigint > CASE WHEN c.sac IS NOT NULL THEN $1::bigint
		                        ELSE GREATEST(a.listed_ledger, COALESCE(r.posted_ledger, a.listed_ledger))
		                   END
		  AND $1::bigint - CASE WHEN c.sac IS NOT NULL THEN $1::bigint
		                       ELSE GREATEST(a.listed_ledger, COALESCE(r.posted_ledger, a.listed_ledger))
		                  END >= $2
		ORDER BY a.sac`, int64(currentLedger), int64(minLedgers))
	if err != nil {
		return nil, fmt.Errorf("query coverage gaps: %w", err)
	}
	defer rows.Close()

	var gaps []CoverageGap
	for rows.Next() {
		var gap CoverageGap
		var lastLedger, latestLedger int64
		if err := rows.Scan(&gap.SAC, &lastLedger, &latestLedger); err != nil {
			return nil, fmt.Errorf("read coverage gap: %w", err)
		}
		gap.LastReportLedger = uint32(lastLedger)
		gap.CurrentLedger = uint32(latestLedger)
		gap.GapLedgers = gap.CurrentLedger - gap.LastReportLedger
		gaps = append(gaps, gap)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read coverage gaps: %w", err)
	}
	return gaps, nil
}
