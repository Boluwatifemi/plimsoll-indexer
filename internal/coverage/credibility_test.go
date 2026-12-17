package coverage

import (
	"math/big"
	"testing"
)

func TestCredibilityWeights(t *testing.T) {
	stake := func(addr string, n int64) ReporterStake {
		return ReporterStake{Reporter: addr, Stake: big.NewInt(n)}
	}
	// -1 stands for an undefined share.
	type share struct {
		reporter string
		bps      int
	}
	huge, _ := new(big.Int).SetString("170141183460469231731687303715884105727", 10) // i128::MAX
	for name, tc := range map[string]struct {
		in    []ReporterStake
		total string
		want  []share
	}{
		"nobody":             {nil, "0", nil},
		"largest first":      {[]ReporterStake{stake("GA", 100), stake("GB", 300)}, "400", []share{{"GB", 7500}, {"GA", 2500}}},
		"rounds down":        {[]ReporterStake{stake("GB", 1), stake("GA", 1), stake("GC", 1)}, "3", []share{{"GA", 3333}, {"GB", 3333}, {"GC", 3333}}},
		"zero has no weight": {[]ReporterStake{stake("GA", 0), stake("GB", 5)}, "5", []share{{"GB", 10000}, {"GA", 0}}},
		"all zero":           {[]ReporterStake{stake("GA", 0), stake("GB", 0)}, "0", []share{{"GA", -1}, {"GB", -1}}},
		"unknown is not zero": {[]ReporterStake{{Reporter: "GA"}, stake("GB", 0), stake("GC", 5)}, "5",
			[]share{{"GC", 10000}, {"GB", 0}, {"GA", -1}}},
		"beyond int64": {[]ReporterStake{{Reporter: "GA", Stake: huge}, {Reporter: "GB", Stake: huge}},
			"340282366920938463463374607431768211454", []share{{"GA", 5000}, {"GB", 5000}}},
	} {
		t.Run(name, func(t *testing.T) {
			total, got := CredibilityWeights(tc.in)
			if total.String() != tc.total {
				t.Errorf("total = %s, want %s", total, tc.total)
			}
			if len(got) != len(tc.want) {
				t.Fatalf("got %d reporters, want %d", len(got), len(tc.want))
			}
			for i, w := range tc.want {
				bps := -1
				if got[i].Bps != nil {
					bps = int(*got[i].Bps)
				}
				if got[i].Reporter != w.reporter || bps != w.bps {
					t.Errorf("#%d = %s %d, want %s %d", i, got[i].Reporter, bps, w.reporter, w.bps)
				}
			}
		})
	}
}
