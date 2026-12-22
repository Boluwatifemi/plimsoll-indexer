package soroban

import (
	"os"
	"regexp"
	"slices"
	"strings"
	"testing"

	protocol "github.com/stellar/go-stellar-sdk/protocols/rpc"
	"github.com/stellar/go-stellar-sdk/xdr"
)

func TestParseEventFilter(t *testing.T) {
	for _, empty := range []string{"", "  "} {
		f, err := ParseEventFilter(empty)
		if err != nil || !f.All() || !f.Allows(EventSupplyPosted) || !slices.Equal(f.Names(), EventNames()) {
			t.Fatalf("%q = %+v, %v; want every type", empty, f, err)
		}
	}
	f, err := ParseEventFilter(" Asset_Listed, supply_posted,,")
	if err != nil {
		t.Fatal(err)
	}
	want := []string{EventAssetListed, EventSupplyPosted, EventUpgradeCancelled, EventUpgradeExecuted, EventUpgradeProposed}
	if f.All() || !slices.Equal(f.Names(), want) {
		t.Fatalf("names = %v, want %v", f.Names(), want)
	}
	if f.Allows(EventReservePosted) || f.Allows("admin_transferred") {
		t.Fatal("the filter allows a type it does not name")
	}

	for list, want := range map[string]string{
		"asset_listed,supply_post": `unknown event type "supply_post"`,
		",":                        "names no event type",
		"supply_posted":            "supply_posted also needs asset_listed",
		"asset_listed,reserve_posted,report_disputed": "report_disputed also needs dispute_resolved",
		"reporter_set": "reporter_set also needs reporter_revoked",
	} {
		if _, err := ParseEventFilter(list); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%q: err = %v, want %q", list, err, want)
		}
	}
}

// A decoder case added without a filter entry could never be selected.
func TestEventFilterKnowsEveryEventConstant(t *testing.T) {
	names := EventNames()
	found := 0
	for _, file := range []string{"events.go", "dispute_events.go", "group_events.go", "upgrade_events.go"} {
		src, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		for _, m := range regexp.MustCompile(`(?m)^\s+Event\w+\s*=\s*"(\w+)"`).FindAllStringSubmatch(string(src), -1) {
			found++
			if !slices.Contains(names, m[1]) {
				t.Errorf("%s declares %s, which eventNeeds does not list", file, m[1])
			}
		}
	}
	if found != len(names) {
		t.Errorf("found %d event constants, eventNeeds lists %d", found, len(names))
	}
}

func TestEventFilterDecodeSkipsWithoutReadingTheData(t *testing.T) {
	sym := xdr.ScSymbol(EventSupplyPosted)
	topic, err := xdr.MarshalBase64(xdr.ScVal{Type: xdr.ScValTypeScvSymbol, Sym: &sym})
	if err != nil {
		t.Fatal(err)
	}
	broken := protocol.EventInfo{ID: "1", TopicXDR: []string{topic}, ValueXDR: "not xdr"}

	skip, err := ParseEventFilter("asset_listed")
	if err != nil {
		t.Fatal(err)
	}
	if ev, err := skip.Decode(broken); ev != nil || err != nil {
		t.Fatalf("filtered event = %v, %v; want it skipped", ev, err)
	}
	if _, err := (EventFilter{}).Decode(broken); err == nil {
		t.Fatal("a selected event with broken data must still fail")
	}
}
