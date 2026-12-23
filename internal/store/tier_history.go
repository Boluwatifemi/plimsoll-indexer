package store

import (
	"context"
	"fmt"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/coverage"
)

// TierHistoryReports returns every reserve report for sac in posting order so
// the API can derive coverage tier transitions over time.
func (s *Store) TierHistoryReports(ctx context.Context, sac string) ([]coverage.Report, error) {
	out, err := s.queryReports(ctx, `
		SELECT tier, amount::text, as_of, posted_at, reporter, doc_hash, doc_uri,
		       tx_hash, source, COALESCE(doc_check, ''), protocol_version
		FROM reserve_reports
		WHERE sac = $1
		ORDER BY posted_at, as_of, event_id`, sac)
	if err != nil {
		return nil, fmt.Errorf("query tier history: %w", err)
	}
	return out, nil
}
