package api

import (
	"context"
	"errors"
	"net/http"
	"time"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/coverage"
	"github.com/plimsoll-protocol/plimsoll-indexer/internal/store"
)

const codeProofNotFound = "proof_not_found"

// proofReader is optional on Reader: a store without it answers 501.
type proofReader interface {
	LatestReserveProof(ctx context.Context, sac string, minTier uint32) (store.ReserveProof, error)
}

type reserveProofJSON struct {
	SAC          string    `json:"sac"`
	ProofHash    string    `json:"proof_hash"`
	Tier         string    `json:"tier"`
	Reporter     string    `json:"reporter"`
	AsOf         time.Time `json:"as_of"`
	DocHash      string    `json:"doc_hash"`
	DocURI       string    `json:"doc_uri"`
	PostedLedger uint32    `json:"posted_ledger"`
	PostedAt     time.Time `json:"posted_at"`
	TxHash       string    `json:"tx_hash"`
}

// reserveProof serves the latest merkle root of reserve evidence posted for an
// asset. An unlisted asset and a listed one without a proof are both 404, with
// different codes.
func (s *Server) reserveProof(w http.ResponseWriter, r *http.Request) {
	reader, ok := s.Store.(proofReader)
	if !ok {
		writeError(w, http.StatusNotImplemented, codeUnsupportedByStore, "reserve proofs are not supported by the configured store")
		return
	}
	sac, ok := parseSAC(w, r)
	if !ok {
		return
	}
	minTier, ok := parseTier(w, r)
	if !ok {
		return
	}
	if !s.requireAsset(w, r, sac) {
		return
	}
	p, err := reader.LatestReserveProof(r.Context(), sac, minTier)
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, codeProofNotFound, "no report carries a reserve proof")
		return
	}
	if err != nil {
		s.fail(w, err)
		return
	}
	writeJSON(w, http.StatusOK, reserveProofJSON{
		SAC: sac, ProofHash: p.ProofHash, Tier: coverage.TierName(p.Tier), Reporter: p.Reporter,
		AsOf: p.AsOf.UTC(), DocHash: p.DocHash, DocURI: p.DocURI,
		PostedLedger: p.PostedLedger, PostedAt: p.PostedAt.UTC(), TxHash: p.TxHash,
	})
}
