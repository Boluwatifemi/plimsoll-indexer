package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

// Attestation is an asset's current attestation-of-reserve document: its hash,
// where it was listed, when that hash was first seen and, once the issuer has
// replaced an earlier document, when the current one appeared.
type Attestation struct {
	URL         string
	Hash        string
	FirstSeenAt time.Time
	// ChangedAt is FirstSeenAt of the current hash when an earlier, different
	// hash is on record; nil for the first document ever seen.
	ChangedAt *time.Time
}

// RecordAttestation records that sac's stellar.toml listed url holding the
// document with the given SHA-256 at the given time. Repeated observations of
// the same hash keep their first_seen_at and only move last_seen_at, so the
// table is a history of document versions, not of checks.
func (s *Store) RecordAttestation(ctx context.Context, sac, url, hash string, at time.Time) error {
	_, err := s.pool.Exec(ctx, `
		INSERT INTO attestation_documents (sac, url, hash, first_seen_at, last_seen_at)
		VALUES ($1, $2, $3, $4, $4)
		ON CONFLICT (sac, hash) DO UPDATE
		SET url = EXCLUDED.url, last_seen_at = EXCLUDED.last_seen_at`,
		sac, url, hash, at)
	if err != nil {
		return fmt.Errorf("record attestation for %s: %w", sac, err)
	}
	return nil
}

// Attestation returns the asset's current document. It returns ErrNotFound
// when the issuer has never listed a reachable document.
func (s *Store) Attestation(ctx context.Context, sac string) (Attestation, error) {
	var a Attestation
	err := s.pool.QueryRow(ctx, `
		WITH current AS (
		    SELECT url, hash, first_seen_at
		    FROM attestation_documents
		    WHERE sac = $1
		    ORDER BY last_seen_at DESC, first_seen_at DESC
		    LIMIT 1
		)
		SELECT c.url, c.hash, c.first_seen_at,
		       CASE WHEN (SELECT count(*) FROM attestation_documents WHERE sac = $1) > 1
		            THEN c.first_seen_at END
		FROM current c`, sac).Scan(&a.URL, &a.Hash, &a.FirstSeenAt, &a.ChangedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return Attestation{}, ErrNotFound
	}
	if err != nil {
		return Attestation{}, fmt.Errorf("load attestation for %s: %w", sac, err)
	}
	return a, nil
}

// LatestReporterReport returns the most recent report by a reporter address.
func (s *Store) LatestReporterReport(ctx context.Context, address string) (any, bool, error) {
	var r struct {
		ID     string    `json:"id"`
		SAC    string    `json:"sac"`
		AsOf   time.Time `json:"as_of"`
		Amount string    `json:"amount"`
	}
	err := s.pool.QueryRow(ctx, `
		SELECT id, sac, as_of, amount
		FROM reports
		WHERE reporter = $1
		ORDER BY as_of DESC, id DESC
		LIMIT 1`, address).Scan(&r.ID, &r.SAC, &r.AsOf, &r.Amount)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, fmt.Errorf("latest reporter report for %s: %w", address, err)
	}
	return r, true, nil
}

// AssetReportCount returns the report count for an asset.
func (s *Store) AssetReportCount(ctx context.Context, sac string) (int64, error) {
	var count int64
	err := s.pool.QueryRow(ctx, `SELECT count(*) FROM reports WHERE sac = $1`, sac).Scan(&count)
	if err != nil {
		return 0, fmt.Errorf("asset report count for %s: %w", sac, err)
	}
	return count, nil
}

// AssetSupplyHistory returns historical circulating supply data for an asset.
func (s *Store) AssetSupplyHistory(ctx context.Context, sac string) (any, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT ledger, amount, breakdown_hash, posted_at
		FROM supply_history
		WHERE sac = $1
		ORDER BY ledger DESC`, sac)
	if err != nil {
		return nil, fmt.Errorf("asset supply history for %s: %w", sac, err)
	}
	defer rows.Close()
	var history []map[string]any
	for rows.Next() {
		var ledger uint32
		var amount string
		var breakdownHash string
		var postedAt time.Time
		if err := rows.Scan(&ledger, &amount, &breakdownHash, &postedAt); err != nil {
			return nil, fmt.Errorf("scan supply history: %w", err)
		}
		history = append(history, map[string]any{
			"ledger":         ledger,
			"amount":         amount,
			"breakdown_hash": breakdownHash,
			"posted_at":      postedAt.UTC(),
		})
	}
	if history == nil {
		history = []map[string]any{}
	}
	return history, nil
}
