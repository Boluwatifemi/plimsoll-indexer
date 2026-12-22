package api

import (
	"net/http"
	"time"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/coverage"
)

type tierContributionJSON struct {
	Tier         string    `json:"tier"`
	ReportCount  int64     `json:"report_count"`
	LatestAmount string    `json:"latest_amount"`
	LatestAsOf   time.Time `json:"latest_as_of"`
	TierLatest   bool      `json:"tier_latest"`
	Selected     bool      `json:"selected"`
	CoverageBps  *uint32   `json:"coverage_bps"`
}

type reporterTiersJSON struct {
	Reporter       string                 `json:"reporter"`
	Name           *string                `json:"name"`
	Registered     *bool                  `json:"registered"`
	ReportCount    int64                  `json:"report_count"`
	ReportShareBps uint32                 `json:"report_share_bps"`
	Selected       bool                   `json:"selected"`
	Tiers          []tierContributionJSON `json:"tiers"`
}

type tierSummaryJSON struct {
	Tier        string      `json:"tier"`
	ReportCount int64       `json:"report_count"`
	Reporters   int         `json:"reporters"`
	Selected    bool        `json:"selected"`
	Latest      *reportJSON `json:"latest"`
}

type diversityJSON struct {
	Reporters      int       `json:"reporters"`
	Tiers          int       `json:"tiers"`
	ReportCount    int64     `json:"report_count"`
	HHIBps         uint32    `json:"hhi_bps"`
	TopReporter    string    `json:"top_reporter"`
	TopReporterBps uint32    `json:"top_reporter_bps"`
	LastEventID    string    `json:"last_event_id"`
	ComputedLedger uint32    `json:"computed_ledger"`
	ComputedAt     time.Time `json:"computed_at"`
}

type tierBreakdownJSON struct {
	SAC          string              `json:"sac"`
	MinTier      string              `json:"min_tier"`
	SelectedTier *string             `json:"selected_tier"`
	ReportCount  int64               `json:"report_count"`
	Tiers        []tierSummaryJSON   `json:"tiers"`
	Reporters    []reporterTiersJSON `json:"reporters"`
	// Diversity is the concentration metric recomputed after every report
	// (#284); null for an asset with no reports.
	Diversity *diversityJSON `json:"diversity"`
}

// tierBreakdown shows how each reporter contributes to each tier of an asset's
// reserve evidence (#282): how many reports they posted at each tier, their
// latest, whether it is the tier's latest, and which one coverage is
// computed from at min_tier. It comes with the asset's diversity (#284).
func (s *Server) tierBreakdown(w http.ResponseWriter, r *http.Request) {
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
	ctx := r.Context()
	rows, err := s.Store.AssetTierReports(ctx, sac)
	if err != nil {
		s.fail(w, err)
		return
	}
	latest, err := s.Store.LatestReports(ctx, sac)
	if err != nil {
		s.fail(w, err)
		return
	}
	supply, err := s.Store.LatestSupply(ctx, sac)
	if err != nil {
		s.fail(w, err)
		return
	}
	diversity, err := s.Store.AssetDiversity(ctx, sac)
	if err != nil {
		s.fail(w, err)
		return
	}

	b := coverage.BuildTierBreakdown(rows, latest, supply, minTier)
	out := tierBreakdownJSON{
		SAC:         sac,
		MinTier:     coverage.TierName(minTier),
		ReportCount: b.Reports,
		Tiers:       make([]tierSummaryJSON, 0, len(b.Tiers)),
		Reporters:   make([]reporterTiersJSON, 0, len(b.Reporters)),
	}
	if b.SelectedTier != nil {
		name := coverage.TierName(*b.SelectedTier)
		out.SelectedTier = &name
	}
	for _, t := range b.Tiers {
		item := tierSummaryJSON{
			Tier:        coverage.TierName(t.Tier),
			ReportCount: t.Reports,
			Reporters:   t.Reporters,
			Selected:    t.Selected,
		}
		if t.Latest != nil {
			item.Latest = toReport(*t.Latest)
		}
		out.Tiers = append(out.Tiers, item)
	}
	for _, rt := range b.Reporters {
		item := reporterTiersJSON{
			Reporter:       rt.Reporter,
			Name:           rt.Name,
			Registered:     rt.Registered,
			ReportCount:    rt.Reports,
			ReportShareBps: rt.ReportShareBps,
			Selected:       rt.Selected,
			Tiers:          make([]tierContributionJSON, 0, len(rt.Tiers)),
		}
		for _, c := range rt.Tiers {
			amount := "0"
			if c.LatestAmount != nil {
				amount = c.LatestAmount.String()
			}
			item.Tiers = append(item.Tiers, tierContributionJSON{
				Tier:         coverage.TierName(c.Tier),
				ReportCount:  c.Reports,
				LatestAmount: amount,
				LatestAsOf:   c.LatestAsOf.UTC(),
				TierLatest:   c.TierLatest,
				Selected:     c.Selected,
				CoverageBps:  c.CoverageBps,
			})
		}
		out.Reporters = append(out.Reporters, item)
	}
	if diversity != nil {
		out.Diversity = &diversityJSON{
			Reporters:      diversity.Reporters,
			Tiers:          diversity.Tiers,
			ReportCount:    diversity.Reports,
			HHIBps:         diversity.HHIBps,
			TopReporter:    diversity.TopReporter,
			TopReporterBps: diversity.TopReporterBps,
			LastEventID:    diversity.LastEventID,
			ComputedLedger: diversity.ComputedLedger,
			ComputedAt:     diversity.ComputedAt.UTC(),
		}
	}
	writeJSON(w, http.StatusOK, out)
}
