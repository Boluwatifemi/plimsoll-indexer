package api

import (
	"context"
	"net/http"
	"strings"
	"testing"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/coverage"
	"github.com/plimsoll-protocol/plimsoll-indexer/internal/store"
)

type proofFake struct{ *fake }

// LatestReserveProof has one proof, on an issuer-signed report.
func (proofFake) LatestReserveProof(_ context.Context, _ string, minTier uint32) (store.ReserveProof, error) {
	if minTier > coverage.TierIssuerSigned {
		return store.ReserveProof{}, store.ErrNotFound
	}
	return store.ReserveProof{ProofHash: strings.Repeat("ab", 32), Tier: coverage.TierIssuerSigned, Reporter: "GISS", AsOf: now, PostedLedger: 40, PostedAt: now}, nil
}

func TestReserveProofEndpoint(t *testing.T) {
	srv := serveReader(t, proofFake{newFake()}, NetworkInfo{})
	path := "/v1/assets/" + sac + "/proof"
	body := get(t, srv, path, http.StatusOK)
	if body["sac"] != sac || body["proof_hash"] != strings.Repeat("ab", 32) || body["tier"] != "issuer_signed" ||
		body["reporter"] != "GISS" || body["posted_ledger"].(float64) != 40 {
		t.Errorf("body = %+v", body)
	}
	for path, want := range map[string]struct {
		status int
		code   string
	}{
		path + "?min_tier=3":                      {http.StatusNotFound, codeProofNotFound},
		path + "?min_tier=9":                      {http.StatusBadRequest, "invalid_min_tier"},
		"/v1/assets/nope/proof":                   {http.StatusBadRequest, "invalid_sac"},
		"/v1/assets/" + unlistedSAC(t) + "/proof": {http.StatusNotFound, "asset_not_listed"},
	} {
		if body := get(t, srv, path, want.status); body["code"] != want.code {
			t.Errorf("%s: code = %v, want %s", path, body["code"], want.code)
		}
	}
	get(t, serveReader(t, newFake(), NetworkInfo{}), path, http.StatusNotImplemented)
}
