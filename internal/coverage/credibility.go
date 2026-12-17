package coverage

import (
	"math/big"
	"sort"
	"strings"
	"time"
)

// ReporterStake is one reporter behind an asset's reserve reports and the stake
// the reporter registry tracks for them.
type ReporterStake struct {
	Reporter string
	// Name is nil when the reporter's registration has not been indexed.
	Name *string
	// Tier is the strongest tier they have reported at for the asset.
	Tier           uint32
	ReportCount    int
	LastReportAsOf time.Time
	// Stake is nil when it is not known, which is not the same as zero.
	Stake *big.Int
}

// CredibilityWeight is a reporter's share of the known stake behind an asset.
type CredibilityWeight struct {
	ReporterStake
	// Bps is nil when the share is undefined: the stake is unknown, or nobody
	// has any.
	Bps *uint32
}

// CredibilityWeights returns the total known stake and each reporter's share of
// it, largest first with unknown stakes last and ties in address order. Shares
// round down, as BPS does, so they can add up to slightly under 10 000.
func CredibilityWeights(stakes []ReporterStake) (*big.Int, []CredibilityWeight) {
	total := new(big.Int)
	for _, s := range stakes {
		if s.Stake != nil {
			total.Add(total, s.Stake)
		}
	}
	out := make([]CredibilityWeight, len(stakes))
	for i, s := range stakes {
		out[i] = CredibilityWeight{ReporterStake: s}
		if s.Stake != nil && total.Sign() > 0 {
			bps := BPS(s.Stake, total)
			out[i].Bps = &bps
		}
	}
	sort.SliceStable(out, func(i, j int) bool {
		a, b := out[i], out[j]
		if (a.Stake == nil) != (b.Stake == nil) {
			return a.Stake != nil
		}
		if a.Stake != nil {
			if c := a.Stake.Cmp(b.Stake); c != 0 {
				return c > 0
			}
		}
		return strings.Compare(a.Reporter, b.Reporter) < 0
	})
	return total, out
}
