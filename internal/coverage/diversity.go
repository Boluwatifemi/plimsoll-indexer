package coverage

import (
	"math/big"
	"sort"
	"time"
)

// ReporterReports is how many reserve reports one reporter has posted for an
// asset.
type ReporterReports struct {
	Reporter string
	Reports  int64
}

// Diversity measures how concentrated the evidence behind an asset's coverage
// is (#284): how many reporters and tiers its reserve reports come from, and
// how evenly the reports are spread over the reporters.
//
// Shares are of the asset's reports, by count. HHIBps is the
// Herfindahl–Hirschman index in basis points, floored: 10 000 when one
// reporter posted everything, 10 000 / n for n reporters with equal shares.
// TopReporterBps is the largest reporter's share, floored; ties go to the
// lowest address. The figures depend on the reports alone, so recomputing
// them gives the same row.
type Diversity struct {
	Reporters      int
	Tiers          int
	Reports        int64
	HHIBps         uint32
	TopReporter    string
	TopReporterBps uint32
	// LastEventID and ComputedLedger identify the newest report the figures
	// include; ComputedAt is when they were computed.
	LastEventID    string
	ComputedLedger uint32
	ComputedAt     time.Time
}

// ComputeDiversity returns the diversity of reports spread over reporters, from
// tiers distinct tiers. Reporters with no reports are ignored. The zero value
// means no reports.
func ComputeDiversity(reporters []ReporterReports, tiers int) Diversity {
	var active []ReporterReports
	total := new(big.Int)
	for _, r := range reporters {
		if r.Reports <= 0 {
			continue
		}
		active = append(active, r)
		total.Add(total, big.NewInt(r.Reports))
	}
	if total.Sign() == 0 {
		return Diversity{}
	}
	sort.Slice(active, func(i, j int) bool {
		if active[i].Reports != active[j].Reports {
			return active[i].Reports > active[j].Reports
		}
		return active[i].Reporter < active[j].Reporter
	})
	sumSquares := new(big.Int)
	for _, r := range active {
		n := big.NewInt(r.Reports)
		sumSquares.Add(sumSquares, new(big.Int).Mul(n, n))
	}
	totalSquared := new(big.Int).Mul(total, total)
	hhi := new(big.Int).Div(new(big.Int).Mul(sumSquares, big.NewInt(10_000)), totalSquared)
	top := new(big.Int).Div(new(big.Int).Mul(big.NewInt(active[0].Reports), big.NewInt(10_000)), total)
	return Diversity{
		Reporters:      len(active),
		Tiers:          tiers,
		Reports:        total.Int64(),
		HHIBps:         uint32(hhi.Uint64()),
		TopReporter:    active[0].Reporter,
		TopReporterBps: uint32(top.Uint64()),
	}
}
