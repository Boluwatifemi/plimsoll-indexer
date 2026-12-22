package soroban

import (
	"slices"
	"testing"

	"github.com/stellar/go-stellar-sdk/xdr"
)

func vec(items ...xdr.ScVal) xdr.ScVal {
	v := xdr.ScVec(items)
	p := &v
	return xdr.ScVal{Type: xdr.ScValTypeScvVec, Vec: &p}
}

func boolean(b bool) xdr.ScVal { return xdr.ScVal{Type: xdr.ScValTypeScvBool, B: &b} }

func TestDecodeAssetGroupEvents(t *testing.T) {
	member := check(t)(AddressVal(cAddr))
	data := mapVal("members", vec(member), "min_coverage_bps", U32Val(10_000))
	got, err := Decode(eventInfo(t, &data, sym("asset_group_set"), sym("usd")))
	if err != nil {
		t.Fatal(err)
	}
	if set, ok := got.(AssetGroupSet); !ok || set.GroupID != "usd" || !slices.Equal(set.Members, []string{cAddr}) || set.MinCoverageBps != 10_000 || set.Ledger != 42 {
		t.Fatalf("asset_group_set = %#v", got)
	}

	data = mapVal("coverage_bps", U32Val(10_250), "covered", boolean(true))
	got, err = Decode(eventInfo(t, &data, sym("group_coverage_updated"), sym("usd")))
	if err != nil {
		t.Fatal(err)
	}
	if cov, ok := got.(GroupCoverageUpdated); !ok || cov.GroupID != "usd" || cov.CoverageBps != 10_250 || !cov.Covered {
		t.Fatalf("group_coverage_updated = %#v", got)
	}

	got, err = Decode(eventInfo(t, nil, sym("asset_group_removed"), sym("usd")))
	if removed, ok := got.(AssetGroupRemoved); err != nil || !ok || removed.GroupID != "usd" {
		t.Fatalf("asset_group_removed = %#v, %v", got, err)
	}
}

func TestGroupIDTypes(t *testing.T) {
	raw := xdr.ScBytes{0xab, 0x01}
	for want, v := range map[string]xdr.ScVal{
		"usd": sym("usd"), "US dollars": str("US dollars"), "7": U32Val(7), "8": u64(8),
		"ab01": {Type: xdr.ScValTypeScvBytes, Bytes: &raw},
	} {
		if got, err := asGroupID(v); err != nil || got != want {
			t.Errorf("group id = %q, %v; want %q", got, err, want)
		}
	}
}

// The layout is provisional. A contract that ships another one must not stop
// the page the event arrives in.
func TestAssetGroupUnexpectedLayoutIsSkipped(t *testing.T) {
	member := check(t)(AddressVal(cAddr))
	noPolicy := mapVal("members", vec(member))
	notAddresses := mapVal("members", vec(U32Val(1)), "min_coverage_bps", U32Val(1))
	good := mapVal("members", vec(member), "min_coverage_bps", U32Val(1))
	number := u64(1)
	for name, e := range map[string]struct {
		value  *xdr.ScVal
		topics []xdr.ScVal
	}{
		"missing field":     {&noPolicy, []xdr.ScVal{sym("asset_group_set"), sym("usd")}},
		"wrong member type": {&notAddresses, []xdr.ScVal{sym("asset_group_set"), sym("usd")}},
		"data is not a map": {&number, []xdr.ScVal{sym("group_coverage_updated"), sym("usd")}},
		"no group topic":    {&good, []xdr.ScVal{sym("asset_group_set")}},
		"NUL in the id":     {&good, []xdr.ScVal{sym("asset_group_set"), str("a\x00b")}},
	} {
		if got, err := Decode(eventInfo(t, e.value, e.topics...)); got != nil || err != nil {
			t.Errorf("%s: got %#v, %v; want it skipped", name, got, err)
		}
	}
}
