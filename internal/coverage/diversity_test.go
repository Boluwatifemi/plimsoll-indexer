package coverage

import "testing"

func TestComputeDiversity(t *testing.T) {
	for _, tc := range []struct {
		name     string
		in       []ReporterReports
		tiers    int
		hhi, top uint32
		topAddr  string
		count    int
	}{
		{"one reporter", []ReporterReports{{"GAAA", 7}}, 2, 10_000, 10_000, "GAAA", 1},
		{"two equal, tie to the lower address", []ReporterReports{{"GBBB", 3}, {"GAAA", 3}}, 1, 5_000, 5_000, "GAAA", 2},
		// 3/5, 1/5, 1/5: (9 + 1 + 1) / 25 = 0.44.
		{"uneven", []ReporterReports{{"GAAA", 1}, {"GBBB", 3}, {"GCCC", 1}}, 3, 4_400, 6_000, "GBBB", 3},
		// Three equal: 1/3 each, 3333.33 floored.
		{"three equal", []ReporterReports{{"GA", 1}, {"GB", 1}, {"GC", 1}}, 1, 3_333, 3_333, "GA", 3},
		{"zero counts are ignored", []ReporterReports{{"GAAA", 2}, {"GZZZ", 0}}, 1, 10_000, 10_000, "GAAA", 1},
	} {
		d := ComputeDiversity(tc.in, tc.tiers)
		if d.HHIBps != tc.hhi || d.TopReporterBps != tc.top || d.TopReporter != tc.topAddr ||
			d.Reporters != tc.count || d.Tiers != tc.tiers {
			t.Errorf("%s: %+v", tc.name, d)
		}
	}
	if d := ComputeDiversity(nil, 0); d != (Diversity{}) {
		t.Errorf("no reports = %+v, want the zero value", d)
	}
	// Large counts do not overflow.
	big := ComputeDiversity([]ReporterReports{{"GA", 3_000_000_000}, {"GB", 1_000_000_000}}, 1)
	if big.HHIBps != 6_250 || big.TopReporterBps != 7_500 || big.Reports != 4_000_000_000 {
		t.Errorf("large counts = %+v", big)
	}
}
