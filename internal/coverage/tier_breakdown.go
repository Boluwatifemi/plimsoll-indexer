package coverage

import (
	"math/big"
	"sort"
	"time"
)

// ReporterTierReports is one reporter's reserve reports at one tier for an
// asset: how many, and the latest.
type ReporterTierReports struct {
	Reporter string
	// Name is nil when the reporter's registration has not been indexed.
	Name *string
	// Registered is nil when the indexer has no registration for the address,
	// false when the registry revoked it.
	Registered    *bool
	Tier          uint32
	Reports       int64
	LatestAmount  *big.Int
	LatestAsOf    time.Time
	LatestEventID string
}

// TierContribution is a reporter's part in one tier.
type TierContribution struct {
	Tier         uint32
	Reports      int64
	LatestAmount *big.Int
	LatestAsOf   time.Time
	// TierLatest is whether this reporter's latest report is the tier's latest,
	// the one the contract compares across tiers.
	TierLatest bool
	// Selected is whether it is also the report coverage is computed from.
	Selected bool
	// CoverageBps is the latest report's reserves against the latest supply,
	// nil when there is no supply snapshot.
	CoverageBps *uint32
}

// ReporterTiers is one reporter's contribution across the tiers.
type ReporterTiers struct {
	Reporter   string
	Name       *string
	Registered *bool
	Reports    int64
	// ReportShareBps is the reporter's share of the asset's reports, floored.
	ReportShareBps uint32
	// Selected is whether coverage is computed from one of their reports.
	Selected bool
	Tiers    []TierContribution
}

// TierSummary is one tier across the reporters.
type TierSummary struct {
	Tier      uint32
	Reports   int64
	Reporters int
	// Latest is the tier's latest report, nil when the tier has none.
	Latest *Report
	// Selected is whether coverage is computed from this tier.
	Selected bool
}

// TierBreakdown is how each reporter contributes to each tier of an asset's
// reserve evidence (#282), and which report coverage is computed from.
type TierBreakdown struct {
	MinTier uint32
	// SelectedTier is the tier coverage is computed from at MinTier, nil when
	// no tier qualifies.
	SelectedTier *uint32
	Reports      int64
	Tiers        []TierSummary
	Reporters    []ReporterTiers
}

// BuildTierBreakdown combines each reporter's per-tier reports with the
// latest report of each tier, selecting the coverage report by the
// contract's rule (Best). Tiers are listed strongest first, all three always,
// so an empty tier is visible; reporters are ordered by report count, then
// address.
func BuildTierBreakdown(rows []ReporterTierReports, latest map[uint32]Report, supply *Supply, minTier uint32) TierBreakdown {
	out := TierBreakdown{MinTier: minTier}
	best, found := Best(latest, minTier)
	if found {
		tier := best.Tier
		out.SelectedTier = &tier
	}
	isLatest := func(tier uint32, reporter string, asOf time.Time) bool {
		r, ok := latest[tier]
		return ok && r.Reporter == reporter && r.AsOf.Equal(asOf)
	}

	byReporter := map[string]*ReporterTiers{}
	perTier := map[uint32]*TierSummary{}
	for _, tier := range []uint32{TierAuditorSigned, TierIssuerSigned, TierTranscribed} {
		s := &TierSummary{Tier: tier, Selected: found && best.Tier == tier}
		if r, ok := latest[tier]; ok {
			r := r
			s.Latest = &r
		}
		perTier[tier] = s
	}
	for _, row := range rows {
		out.Reports += row.Reports
		rt, ok := byReporter[row.Reporter]
		if !ok {
			rt = &ReporterTiers{Reporter: row.Reporter, Name: row.Name, Registered: row.Registered}
			byReporter[row.Reporter] = rt
		}
		rt.Reports += row.Reports
		c := TierContribution{
			Tier:         row.Tier,
			Reports:      row.Reports,
			LatestAmount: row.LatestAmount,
			LatestAsOf:   row.LatestAsOf,
			TierLatest:   isLatest(row.Tier, row.Reporter, row.LatestAsOf),
		}
		c.Selected = c.TierLatest && found && best.Tier == row.Tier
		if c.Selected {
			rt.Selected = true
		}
		if supply != nil && row.LatestAmount != nil {
			bps := BPS(row.LatestAmount, supply.Amount)
			c.CoverageBps = &bps
		}
		rt.Tiers = append(rt.Tiers, c)
		if s, ok := perTier[row.Tier]; ok {
			s.Reports += row.Reports
			s.Reporters++
		}
	}

	for _, tier := range []uint32{TierAuditorSigned, TierIssuerSigned, TierTranscribed} {
		out.Tiers = append(out.Tiers, *perTier[tier])
	}
	for _, rt := range byReporter {
		if out.Reports > 0 {
			share := new(big.Int).Div(
				new(big.Int).Mul(big.NewInt(rt.Reports), big.NewInt(10_000)),
				big.NewInt(out.Reports),
			)
			rt.ReportShareBps = uint32(share.Uint64())
		}
		sort.Slice(rt.Tiers, func(i, j int) bool { return rt.Tiers[i].Tier > rt.Tiers[j].Tier })
		out.Reporters = append(out.Reporters, *rt)
	}
	sort.Slice(out.Reporters, func(i, j int) bool {
		a, b := out.Reporters[i], out.Reporters[j]
		if a.Reports != b.Reports {
			return a.Reports > b.Reports
		}
		return a.Reporter < b.Reporter
	})
	return out
}
