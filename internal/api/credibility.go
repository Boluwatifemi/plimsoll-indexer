package api

import (
	"net/http"
	"time"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/coverage"
)

type credibilityWeightJSON struct {
	Reporter       string    `json:"reporter"`
	Name           *string   `json:"name"`
	Tier           string    `json:"tier"`
	ReportCount    int       `json:"report_count"`
	LastReportAsOf time.Time `json:"last_report_as_of"`
	Stake          *string   `json:"stake"`
	WeightBps      *uint32   `json:"weight_bps"`
}

type credibilityWeightsJSON struct {
	SAC        string                  `json:"sac"`
	MinTier    string                  `json:"min_tier"`
	TotalStake string                  `json:"total_stake"`
	Reporters  []credibilityWeightJSON `json:"reporters"`
}

// credibilityWeights shows how the stake behind an asset's reserve reports is
// spread over the reporters who signed them. It describes the reporters and
// does not change the asset's coverage, which the contract does not weight.
func (s *Server) credibilityWeights(w http.ResponseWriter, r *http.Request) {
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
	stakes, err := s.Store.AssetReporterStakes(r.Context(), sac, minTier)
	if err != nil {
		s.fail(w, err)
		return
	}
	total, weights := coverage.CredibilityWeights(stakes)
	out := credibilityWeightsJSON{
		SAC:        sac,
		MinTier:    coverage.TierName(minTier),
		TotalStake: total.String(),
		Reporters:  make([]credibilityWeightJSON, 0, len(weights)),
	}
	for _, cw := range weights {
		item := credibilityWeightJSON{
			Reporter:       cw.Reporter,
			Name:           cw.Name,
			Tier:           coverage.TierName(cw.Tier),
			ReportCount:    cw.ReportCount,
			LastReportAsOf: cw.LastReportAsOf.UTC(),
			WeightBps:      cw.Bps,
		}
		if cw.Stake != nil {
			stake := cw.Stake.String()
			item.Stake = &stake
		}
		out.Reporters = append(out.Reporters, item)
	}
	writeJSON(w, http.StatusOK, out)
}
