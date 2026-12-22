package store

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/soroban"
)

// applyReportDisputed opens a dispute. The event identifies the report by asset
// and as_of only, so the reporter is looked up among the indexed reports, and
// left empty when ingestion missed that report.
func applyReportDisputed(ctx context.Context, tx pgx.Tx, e soroban.ReportDisputed) (pgconn.CommandTag, error) {
	return tx.Exec(ctx, `
		INSERT INTO disputes
		  (event_id, sac, report_as_of, reporter, disputer, status, hold_until_ledger, opened_ledger, opened_at, tx_hash)
		VALUES ($1, $2, $3, COALESCE((
		          SELECT reporter FROM reserve_reports
		          WHERE sac = $2 AND as_of = $3 AND posted_ledger <= $6
		          ORDER BY tier DESC, posted_ledger DESC LIMIT 1), ''),
		        $4, 'open', $5, $6, $7, $8)
		ON CONFLICT (event_id) DO NOTHING`,
		e.ID, e.SAC, e.AsOf, e.Disputer, int64(e.HoldUntilLedger), int64(e.Ledger), e.ClosedAt, e.TxHash)
}

// applyDisputeResolved closes the open dispute on a report. Only a dispute
// opened before this event is closed, so replaying an old resolution leaves a
// later dispute of the same report open.
func applyDisputeResolved(ctx context.Context, tx pgx.Tx, e soroban.DisputeResolved) (pgconn.CommandTag, error) {
	return tx.Exec(ctx, `
		UPDATE disputes SET status = 'resolved', resolved_ledger = $3, resolved_at = $4
		WHERE sac = $1 AND report_as_of = $2 AND status = 'open'
		  AND (opened_ledger, event_id COLLATE "C") < ($3, $5)`,
		e.SAC, e.AsOf, int64(e.Ledger), e.ClosedAt, e.ID)
}

// StakeLock is an open dispute that holds a reporter's stake.
type StakeLock struct {
	SAC             string    `json:"sac"`
	ReportAsOf      time.Time `json:"report_as_of"`
	Disputer        string    `json:"disputer"`
	HoldUntilLedger uint32    `json:"hold_until_ledger"`
	OpenedLedger    uint32    `json:"opened_ledger"`
	OpenedAt        time.Time `json:"opened_at"`
	TxHash          string    `json:"tx_hash"`
}

// StakeLocks returns the disputes that hold a reporter's stake at ledger, the
// one that holds it longest first: those still open whose hold has not ended.
//
// The contract freezes every report with the disputed (sac, as_of), so a
// reporter is affected through any of their reports, not only when the dispute
// row names them. ErrNotFound means the address is not a known reporter, which
// is not the same as an unlocked one.
func (s *Store) StakeLocks(ctx context.Context, reporter string, ledger uint32) ([]StakeLock, error) {
	defer measureQuery("stake_locks")()
	rows, err := s.pool.Query(ctx, `
		SELECT d.sac, d.report_as_of, d.disputer, d.hold_until_ledger, d.opened_ledger, d.opened_at, d.tx_hash
		FROM disputes d
		WHERE d.status = 'open' AND d.hold_until_ledger > $2
		  AND (d.reporter = $1 OR EXISTS (
		        SELECT 1 FROM reserve_reports r
		        WHERE r.sac = d.sac AND r.as_of = d.report_as_of AND r.reporter = $1))
		ORDER BY d.hold_until_ledger DESC, d.id DESC`, reporter, int64(ledger))
	if err != nil {
		return nil, fmt.Errorf("query stake locks: %w", err)
	}
	defer rows.Close()
	var out []StakeLock
	for rows.Next() {
		var l StakeLock
		var hold, opened int64
		if err := rows.Scan(&l.SAC, &l.ReportAsOf, &l.Disputer, &hold, &opened, &l.OpenedAt, &l.TxHash); err != nil {
			return nil, fmt.Errorf("scan stake lock: %w", err)
		}
		l.HoldUntilLedger, l.OpenedLedger = uint32(hold), uint32(opened)
		l.ReportAsOf, l.OpenedAt = l.ReportAsOf.UTC(), l.OpenedAt.UTC()
		out = append(out, l)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read stake locks: %w", err)
	}
	if len(out) > 0 {
		return out, nil
	}
	var known bool
	if err := s.pool.QueryRow(ctx,
		`SELECT EXISTS (SELECT 1 FROM reporters WHERE address = $1)`, reporter).Scan(&known); err != nil {
		return nil, fmt.Errorf("look up reporter: %w", err)
	}
	if !known {
		return nil, ErrNotFound
	}
	return nil, nil
}
