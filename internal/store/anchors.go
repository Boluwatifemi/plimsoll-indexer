package store

import (
	"context"
	"fmt"
	"time"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/coverage"
)

// ReportersDueAnchorCheck returns up to limit active reporters whose anchor has
// to be checked, never-checked ones first: those without a result, those whose
// registration changed since, those last checked before staleBefore, and those
// whose last check failed before retryBefore.
func (s *Store) ReportersDueAnchorCheck(ctx context.Context, staleBefore, retryBefore time.Time, limit int) ([]string, error) {
	defer measureQuery("reporters_due_anchor_check")()
	rows, err := s.pool.Query(ctx, `
		SELECT r.address
		FROM reporters r
		LEFT JOIN reporter_anchors a ON a.address = r.address
		WHERE r.active
		  AND (a.address IS NULL OR r.updated_at > a.checked_at OR a.checked_at < $1
		       OR (a.status = 'error' AND a.checked_at < $2))
		ORDER BY a.checked_at NULLS FIRST, r.address
		LIMIT $3`, staleBefore, retryBefore, limit)
	if err != nil {
		return nil, fmt.Errorf("query reporters due an anchor check: %w", err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var address string
		if err := rows.Scan(&address); err != nil {
			return nil, fmt.Errorf("scan reporter due an anchor check: %w", err)
		}
		out = append(out, address)
	}
	return out, rows.Err()
}

// SaveReporterAnchor records the result of one check. The time a domain last
// verified survives later failures, but not a change of domain: having been
// vouched for by one says nothing about another.
func (s *Store) SaveReporterAnchor(ctx context.Context, address string, a coverage.ReporterAnchor) error {
	_, err := s.pool.Exec(ctx, `
		INSERT INTO reporter_anchors (address, status, home_domain, error, checked_at, verified_at)
		VALUES ($1, $2, $3, $4, $5, $6)
		ON CONFLICT (address) DO UPDATE
		SET status = EXCLUDED.status, home_domain = EXCLUDED.home_domain,
		    error = EXCLUDED.error, checked_at = EXCLUDED.checked_at,
		    verified_at = CASE
		        WHEN EXCLUDED.verified_at IS NOT NULL THEN EXCLUDED.verified_at
		        WHEN EXCLUDED.home_domain = reporter_anchors.home_domain THEN reporter_anchors.verified_at
		    END`,
		address, a.Status, a.HomeDomain, a.Error, a.CheckedAt, a.VerifiedAt)
	if err != nil {
		return fmt.Errorf("save reporter anchor: %w", err)
	}
	return nil
}

// ReporterAnchors returns the last check of each address that has one.
func (s *Store) ReporterAnchors(ctx context.Context, addresses []string) (map[string]coverage.ReporterAnchor, error) {
	defer measureQuery("reporter_anchors")()
	rows, err := s.pool.Query(ctx, `
		SELECT address, status, home_domain, error, checked_at, verified_at
		FROM reporter_anchors WHERE address = ANY($1)`, addresses)
	if err != nil {
		return nil, fmt.Errorf("query reporter anchors: %w", err)
	}
	defer rows.Close()
	out := make(map[string]coverage.ReporterAnchor, len(addresses))
	for rows.Next() {
		var address string
		var a coverage.ReporterAnchor
		if err := rows.Scan(&address, &a.Status, &a.HomeDomain, &a.Error, &a.CheckedAt, &a.VerifiedAt); err != nil {
			return nil, fmt.Errorf("scan reporter anchor: %w", err)
		}
		a.CheckedAt = a.CheckedAt.UTC()
		if a.VerifiedAt != nil {
			at := a.VerifiedAt.UTC()
			a.VerifiedAt = &at
		}
		out[address] = a
	}
	return out, rows.Err()
}
