package store

import (
	"context"
	"fmt"
	"math/big"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/coverage"
)

// SaveChainStake records a reporter's stake read back from the registry, and
// reports whether it changed anything. The position of the last event is kept,
// so any later stake_changed still applies. If one lands between the read and
// this write the older figure wins until the next pass corrects it.
func (s *Store) SaveChainStake(ctx context.Context, address string, stake *big.Int) (bool, error) {
	tag, err := s.pool.Exec(ctx, `
		INSERT INTO reporter_stakes (address, stake, updated_ledger, updated_at, source)
		VALUES ($1, $2::numeric, 0, now(), 'chain')
		ON CONFLICT (address) DO UPDATE
		SET stake = EXCLUDED.stake, updated_at = EXCLUDED.updated_at, source = EXCLUDED.source
		WHERE reporter_stakes.stake <> EXCLUDED.stake`, address, stake.String())
	if err != nil {
		return false, fmt.Errorf("save chain stake: %w", err)
	}
	return tag.RowsAffected() > 0, nil
}

// AssetReporterStakes returns every reporter with a reserve report for sac at
// minTier or stronger, with the stake the registry tracks for them. Reporters
// the registry has revoked are left out: their reports stand, but they no
// longer have a stake behind them.
func (s *Store) AssetReporterStakes(ctx context.Context, sac string, minTier uint32) ([]coverage.ReporterStake, error) {
	defer measureQuery("asset_reporter_stakes")()
	rows, err := s.pool.Query(ctx, `
		SELECT rr.reporter, NULLIF(COALESCE(r.display_name, r.name), ''), rr.tier, rr.reports, rr.as_of,
		       st.stake::text
		FROM (
		    SELECT reporter, MAX(tier) AS tier, COUNT(*) AS reports, MAX(as_of) AS as_of
		    FROM reserve_reports
		    WHERE sac = $1 AND tier >= $2
		    GROUP BY reporter
		) rr
		LEFT JOIN reporters r ON r.address = rr.reporter
		LEFT JOIN reporter_stakes st ON st.address = rr.reporter
		WHERE r.deleted_at IS NULL
		ORDER BY rr.reporter`, sac, int16(minTier))
	if err != nil {
		return nil, fmt.Errorf("query asset reporter stakes: %w", err)
	}
	defer rows.Close()
	var out []coverage.ReporterStake
	for rows.Next() {
		var r coverage.ReporterStake
		var tier int16
		var stake *string
		if err := rows.Scan(&r.Reporter, &r.Name, &tier, &r.ReportCount, &r.LastReportAsOf, &stake); err != nil {
			return nil, fmt.Errorf("scan asset reporter stake: %w", err)
		}
		r.Tier = uint32(tier)
		if stake != nil {
			if r.Stake, err = parseAmount(*stake); err != nil {
				return nil, fmt.Errorf("stake of %s: %w", r.Reporter, err)
			}
		}
		out = append(out, r)
	}
	return out, rows.Err()
}
