package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/soroban"
)

// saveProofHash records the proof attached to a report. It is an update of its
// own so that a replay also fills in reports stored by a version that did not
// read the field: their insert is skipped because the row exists.
func saveProofHash(ctx context.Context, tx pgx.Tx, e soroban.ReservePosted) error {
	if e.ProofHash == nil {
		return nil
	}
	if _, err := tx.Exec(ctx,
		`UPDATE reserve_reports SET proof_hash = $2 WHERE event_id = $1`, e.ID, *e.ProofHash); err != nil {
		return fmt.Errorf("save proof hash of %s: %w", e.ID, err)
	}
	return nil
}

// ReserveProof is a merkle proof hash with the report it was attached to.
type ReserveProof struct {
	ProofHash    string
	Tier         uint32
	Reporter     string
	AsOf         time.Time
	DocHash      string
	DocURI       string
	PostedLedger uint32
	PostedAt     time.Time
	TxHash       string
}

// LatestReserveProof returns the proof on the asset's most recent report, by
// as_of, at minTier or stronger that carries one, or ErrNotFound.
func (s *Store) LatestReserveProof(ctx context.Context, sac string, minTier uint32) (ReserveProof, error) {
	defer measureQuery("latest_reserve_proof")()
	var p ReserveProof
	var tier int16
	var ledger int64
	err := s.pool.QueryRow(ctx, `
		SELECT proof_hash, tier, reporter, as_of, doc_hash, doc_uri, posted_ledger, posted_at, tx_hash
		FROM reserve_reports
		WHERE sac = $1 AND tier >= $2 AND proof_hash IS NOT NULL
		ORDER BY as_of DESC, posted_ledger DESC, event_id DESC
		LIMIT 1`, sac, int16(minTier),
	).Scan(&p.ProofHash, &tier, &p.Reporter, &p.AsOf, &p.DocHash, &p.DocURI, &ledger, &p.PostedAt, &p.TxHash)
	if errors.Is(err, pgx.ErrNoRows) {
		return p, ErrNotFound
	}
	if err != nil {
		return p, fmt.Errorf("query latest reserve proof: %w", err)
	}
	p.Tier, p.PostedLedger = uint32(tier), uint32(ledger)
	p.AsOf, p.PostedAt = p.AsOf.UTC(), p.PostedAt.UTC()
	return p, nil
}
