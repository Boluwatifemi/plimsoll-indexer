package api

import (
	"encoding/json"
	"io"
	"net/http"

	"github.com/stellar/go-stellar-sdk/strkey"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/coverage"
)

const (
	maxBatchAssets    = 50
	maxBatchBodyBytes = 4096
)

// parseSACBatch reads a request body that is a JSON array of SAC addresses.
func parseSACBatch(w http.ResponseWriter, r *http.Request) ([]string, bool) {
	body, err := io.ReadAll(io.LimitReader(r.Body, maxBatchBodyBytes+1))
	if err != nil || len(body) > maxBatchBodyBytes {
		writeError(w, http.StatusBadRequest, codeInvalidBody, "request body must be a JSON array of 1 to 50 SAC addresses")
		return nil, false
	}
	var sacs []string
	if err := json.Unmarshal(body, &sacs); err != nil || len(sacs) == 0 || len(sacs) > maxBatchAssets {
		writeError(w, http.StatusBadRequest, codeInvalidBody, "request body must be a JSON array of 1 to 50 SAC addresses")
		return nil, false
	}
	for _, sac := range sacs {
		if !strkey.IsValidContractAddress(sac) {
			writeError(w, http.StatusBadRequest, codeInvalidSAC, "each asset must be a contract strkey")
			return nil, false
		}
	}
	return sacs, true
}

// batchAssets returns the documents GET /v1/assets/{sac} serves for up to 50
// assets at once (#364). One unlisted address does not fail the others: it is
// reported in not_listed. Repeated addresses are answered once.
func (s *Server) batchAssets(w http.ResponseWriter, r *http.Request) {
	minTier, ok := parseTier(w, r)
	if !ok {
		return
	}
	requested, ok := parseSACBatch(w, r)
	if !ok {
		return
	}
	seen := make(map[string]bool, len(requested))
	sacs := make([]string, 0, len(requested))
	for _, sac := range requested {
		if !seen[sac] {
			seen[sac] = true
			sacs = append(sacs, sac)
		}
	}

	found, err := s.Store.GetAssets(r.Context(), sacs)
	if err != nil {
		s.fail(w, err)
		return
	}
	assets := make(map[string]coverage.Asset, len(found))
	for _, a := range found {
		assets[a.SAC] = a
	}
	supplies, err := s.Store.LatestSupplies(r.Context(), sacs)
	if err != nil {
		s.fail(w, err)
		return
	}
	reports, err := s.Store.LatestReportsBySAC(r.Context(), sacs)
	if err != nil {
		s.fail(w, err)
		return
	}
	out := make([]assetJSON, 0, len(assets))
	notListed := []string{}
	for _, sac := range sacs {
		a, ok := assets[sac]
		if !ok {
			notListed = append(notListed, sac)
			continue
		}
		doc, err := s.assembleWithData(r.Context(), a, supplies[sac], reports[sac], minTier)
		if err != nil {
			s.fail(w, err)
			return
		}
		out = append(out, doc)
	}
	writeJSON(w, http.StatusOK, map[string]any{"assets": out, "not_listed": notListed})
}
