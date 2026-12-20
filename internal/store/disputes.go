package store

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/coverage"
)

// DisputeFilter narrows ListDisputes. An empty field matches every dispute.
type DisputeFilter struct {
	SAC      string
	Status   string
	Reporter string
	Disputer string
}

// Disputes returns one asset's disputes newest-opened first. An empty status
// returns both open and resolved ones.
func (s *Store) Disputes(ctx context.Context, sac, status string, limit, offset int) ([]coverage.Dispute, error) {
	// An empty sac names no asset; ListDisputes would read it as every asset.
	if sac == "" {
		return nil, nil
	}
	return s.ListDisputes(ctx, DisputeFilter{SAC: sac, Status: status}, limit, offset)
}

// ListDisputes returns the disputes matching f across every asset,
// newest-opened first (#361).
func (s *Store) ListDisputes(ctx context.Context, f DisputeFilter, limit, offset int) ([]coverage.Dispute, error) {
	query, args := disputesQuery(f, limit, offset)
	return s.queryDisputes(ctx, query, args)
}

// disputesQuery names only the columns f constrains, so the planner can pick
// the index that leads with them.
func disputesQuery(f DisputeFilter, limit, offset int) (string, []any) {
	var where []string
	var args []any
	for _, c := range []struct{ column, value string }{
		{"sac", f.SAC}, {"status", f.Status}, {"reporter", f.Reporter}, {"disputer", f.Disputer},
	} {
		if c.value != "" {
			args = append(args, c.value)
			where = append(where, fmt.Sprintf("%s = $%d", c.column, len(args)))
		}
	}
	query := `
		SELECT sac, reporter, disputer, status, resolution, report_as_of,
		       hold_until_ledger, opened_ledger, opened_at, resolved_ledger, resolved_at, tx_hash
		FROM disputes`
	if len(where) > 0 {
		query += " WHERE " + strings.Join(where, " AND ")
	}
	args = append(args, limit, offset)
	query += fmt.Sprintf(" ORDER BY opened_at DESC, id DESC LIMIT $%d OFFSET $%d", len(args)-1, len(args))
	return query, args
}

func (s *Store) queryDisputes(ctx context.Context, query string, args []any) ([]coverage.Dispute, error) {
	defer measureQuery("disputes")()
	rows, err := s.pool.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("query disputes: %w", err)
	}
	defer rows.Close()
	var out []coverage.Dispute
	for rows.Next() {
		var d coverage.Dispute
		var holdUntil, openedLedger int64
		var resolvedLedger *int64
		var resolvedAt *time.Time
		if err := rows.Scan(&d.SAC, &d.Reporter, &d.Disputer, &d.Status, &d.Resolution,
			&d.ReportAsOf, &holdUntil, &openedLedger, &d.OpenedAt,
			&resolvedLedger, &resolvedAt, &d.TxHash); err != nil {
			return nil, fmt.Errorf("scan dispute: %w", err)
		}
		d.HoldUntilLedger = uint32(holdUntil)
		d.OpenedLedger = uint32(openedLedger)
		d.ReportAsOf = d.ReportAsOf.UTC()
		d.OpenedAt = d.OpenedAt.UTC()
		if resolvedLedger != nil {
			ledger := uint32(*resolvedLedger)
			d.ResolvedLedger = &ledger
		}
		if resolvedAt != nil {
			at := resolvedAt.UTC()
			d.ResolvedAt = &at
		}
		out = append(out, d)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read disputes: %w", err)
	}
	return out, nil
}
