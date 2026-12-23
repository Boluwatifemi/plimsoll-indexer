package api

import (
	"net/http"
	"time"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/coverage"
)

// reporterDiversityJSON is the reporter concentration metric of one asset:
// how many reporters and tiers posted its reserve reports, the
// Herfindahl-Hirschman index of report counts and the top reporter's share.
// All shares and indices are in basis points, floored.
type reporterDiversityJSON struct {
	SAC            string    `json:"sac"`
	Reporters      int       `json:"reporters"`
	Tiers          int       `json:"tiers"`
	ReportCount    int64     `json:"report_count"`
	HHIBps         uint32    `json:"hhi_bps"`
	TopReporter    string    `json:"top_reporter"`
	TopReporterBps uint32    `json:"top_reporter_bps"`
	LastEventID    string    `json:"last_event_id"`
	ComputedLedger uint32    `json:"computed_ledger"`
	ComputedAt     time.Time `json:"computed_at"`
	// Diversity repeats the same metric under its tier-breakdown object name,
	// so clients can reuse that shape.
	Diversity *diversityJSON `json:"diversity,omitempty"`
}

// reporterDiversity serves GET /v1/assets/{sac}/reporters/diversity (#266).
// Unknown assets answer 404. A listed asset with no reports has an empty
// reporter set, which is reported as zero counts and zero concentration
// figures rather than an error.
func (s *Server) reporterDiversity(w http.ResponseWriter, r *http.Request) {
	sac, ok := parseSAC(w, r)
	if !ok {
		return
	}
	if !s.requireAsset(w, r, sac) {
		return
	}
	d, err := s.Store.AssetDiversity(r.Context(), sac)
	if err != nil {
		s.fail(w, err)
		return
	}
	if d == nil {
		d = &coverage.Diversity{}
	}
	out := reporterDiversityJSON{
		SAC:            sac,
		Reporters:      d.Reporters,
		Tiers:          d.Tiers,
		ReportCount:    d.Reports,
		HHIBps:         d.HHIBps,
		TopReporter:    d.TopReporter,
		TopReporterBps: d.TopReporterBps,
		LastEventID:    d.LastEventID,
		ComputedLedger: d.ComputedLedger,
		ComputedAt:     d.ComputedAt.UTC(),
	}
	out.Diversity = &diversityJSON{
		Reporters:      d.Reporters,
		Tiers:          d.Tiers,
		ReportCount:    d.Reports,
		HHIBps:         d.HHIBps,
		TopReporter:    d.TopReporter,
		TopReporterBps: d.TopReporterBps,
		LastEventID:    d.LastEventID,
		ComputedLedger: d.ComputedLedger,
		ComputedAt:     d.ComputedAt.UTC(),
	}
	writeJSON(w, http.StatusOK, out)
}
