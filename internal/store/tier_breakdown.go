package store

import (
	"context"
	"fmt"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/coverage"
)

// AssetTierReports returns, for every reporter and tier of sac's reserve
// reports, how many there are and the latest (#282). Reporters the registry
// revoked are included, flagged: their reports are still on chain.
func (s *Store) AssetTierReports(ctx context.Context, sac string) ([]coverage.ReporterTierReports, error) {
	defer measureQuery("asset_tier_reports")()
	rows, err := s.pool.Query(ctx, `
		SELECT DISTINCT ON (rr.reporter, rr.tier)
		       rr.reporter, NULLIF(COALESCE(r.display_name, r.name), ''),
		       CASE WHEN r.address IS NULL THEN NULL ELSE r.active AND r.deleted_at IS NULL END,
		       rr.tier, COUNT(*) OVER (PARTITION BY rr.reporter, rr.tier),
		       rr.amount::text, rr.as_of, rr.event_id
		FROM reserve_reports rr
		LEFT JOIN reporters r ON r.address = rr.reporter
		WHERE rr.sac = $1
		ORDER BY rr.reporter, rr.tier, rr.as_of DESC, rr.event_id DESC`, sac)
	if err != nil {
		return nil, fmt.Errorf("query tier reports: %w", err)
	}
	defer rows.Close()
	var out []coverage.ReporterTierReports
	for rows.Next() {
		var r coverage.ReporterTierReports
		var tier int16
		var amount string
		if err := rows.Scan(&r.Reporter, &r.Name, &r.Registered, &tier, &r.Reports, &amount,
			&r.LatestAsOf, &r.LatestEventID); err != nil {
			return nil, fmt.Errorf("scan tier report: %w", err)
		}
		r.Tier = uint32(tier)
		r.LatestAsOf = r.LatestAsOf.UTC()
		if r.LatestAmount, err = parseAmount(amount); err != nil {
			return nil, fmt.Errorf("amount of %s: %w", r.LatestEventID, err)
		}
		out = append(out, r)
	}
	return out, rows.Err()
}
