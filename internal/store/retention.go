package store

import (
	"context"
	"fmt"
	"time"
)

// ArchiveOldReports deletes or archives reports and events older than retentionDays.
func (s *Store) ArchiveOldReports(ctx context.Context, retentionDays int) (int64, error) {
	if retentionDays <= 0 {
		return 0, nil
	}
	cutoff := time.Now().AddDate(0, 0, -retentionDays)
	// Example retention archiving query on raw_events or reserve_reports created_at / ledger timestamp.
	// Since raw_events has created_at or we can base it on ledger sequence or created_at:
	tag, err := s.pool.Exec(ctx, `DELETE FROM raw_events WHERE created_at < $1`, cutoff)
	if err != nil {
		return 0, fmt.Errorf("archive old reports: %w", err)
	}
	return tag.RowsAffected(), nil
}
