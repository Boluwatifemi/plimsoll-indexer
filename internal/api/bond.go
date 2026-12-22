package api

import (
	"math/big"
	"net/http"
	"sort"
	"time"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/coverage"
)

type assetBondReporterJSON struct {
	Reporter       string    `json:"reporter"`
	Name           *string   `json:"name"`
	BondStroops    *string   `json:"bond_stroops"`
	Tier           string    `json:"tier"`
	ReportCount    int       `json:"report_count"`
	LastReportAsOf time.Time `json:"last_report_as_of"`
}

type assetBondJSON struct {
	SAC                   string                  `json:"sac"`
	MinTier               string                  `json:"min_tier"`
	TotalKnownBondStroops string                  `json:"total_known_bond_stroops"`
	UnknownBondReporters  int                     `json:"unknown_bond_reporters"`
	Reporters             []assetBondReporterJSON `json:"reporters"`
}

// assetBond lists known tracked reporter stakes behind an asset's reports.
// The total excludes reporters whose stake has not been indexed.
func (s *Server) assetBond(w http.ResponseWriter, r *http.Request) {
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

	sort.Slice(stakes, func(i, j int) bool {
		return stakes[i].Reporter < stakes[j].Reporter
	})
	total := new(big.Int)
	out := assetBondJSON{
		SAC:       sac,
		MinTier:   coverage.TierName(minTier),
		Reporters: make([]assetBondReporterJSON, 0, len(stakes)),
	}
	for _, stake := range stakes {
		reporter := assetBondReporterJSON{
			Reporter:       stake.Reporter,
			Name:           stake.Name,
			Tier:           coverage.TierName(stake.Tier),
			ReportCount:    stake.ReportCount,
			LastReportAsOf: stake.LastReportAsOf.UTC(),
		}
		if stake.Stake == nil {
			out.UnknownBondReporters++
		} else {
			bond := stake.Stake.String()
			reporter.BondStroops = &bond
			total.Add(total, stake.Stake)
		}
		out.Reporters = append(out.Reporters, reporter)
	}
	out.TotalKnownBondStroops = total.String()
	writeJSON(w, http.StatusOK, out)
}
