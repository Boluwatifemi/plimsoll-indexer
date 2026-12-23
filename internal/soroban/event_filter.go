package soroban

import (
	"fmt"
	"slices"
	"strings"

	protocol "github.com/stellar/go-stellar-sdk/protocols/rpc"
	"github.com/stellar/go-stellar-sdk/xdr"
)

// eventNeeds lists every event Decode tracks, with the other events its rows
// are wrong or unreachable without: a dispute never closes without
// dispute_resolved, and nothing serves supply for an asset that is not listed.
var eventNeeds = map[string][]string{
	EventAssetListed:             nil,
	EventSupplyPosted:            {EventAssetListed},
	EventReservePosted:           {EventAssetListed},
	EventReportDisputed:          {EventDisputeResolved, EventReservePosted},
	EventDisputeResolved:         {EventReportDisputed},
	EventAssetGroupSet:           {EventAssetGroupRemoved},
	EventAssetGroupRemoved:       {EventAssetGroupSet},
	EventGroupCoverageUpdated:    {EventAssetGroupSet},
	EventReporterSet:             {EventReporterRevoked},
	EventReporterRevoked:         {EventReporterSet},
	EventReporterMetadataUpdated: {EventReporterSet},
	EventReporterSuspended:       {EventReporterSet},
	EventStakeChanged:            nil,
	EventThresholdsUpdated:       nil,
	EventUpgradeProposed:         nil,
	EventUpgradeExecuted:         nil,
	EventUpgradeCancelled:        nil,
}

// alwaysIndexed are the events a filter cannot leave out: the contract version
// stamped on every stored event is derived from upgrades, so missing one would
// record a wrong version, not just a missing row.
var alwaysIndexed = []string{EventUpgradeProposed, EventUpgradeExecuted, EventUpgradeCancelled}

// EventFilter selects the event types that are decoded into typed rows (#360).
// The zero value selects every type.
type EventFilter struct {
	names map[string]bool
}

// ParseEventFilter reads a comma-separated list of event names, as they appear
// in the first topic. An empty list selects every type. Unknown names and
// selections that would leave wrong rows behind are errors.
func ParseEventFilter(list string) (EventFilter, error) {
	if strings.TrimSpace(list) == "" {
		return EventFilter{}, nil
	}
	names := map[string]bool{}
	for _, part := range strings.Split(list, ",") {
		name := strings.ToLower(strings.TrimSpace(part))
		if name == "" {
			continue
		}
		if _, ok := eventNeeds[name]; !ok {
			return EventFilter{}, fmt.Errorf("unknown event type %q; known types: %s", name, strings.Join(EventNames(), ", "))
		}
		names[name] = true
	}
	if len(names) == 0 {
		return EventFilter{}, fmt.Errorf("event type list %q names no event type", list)
	}
	for _, name := range alwaysIndexed {
		names[name] = true
	}
	f := EventFilter{names: names}
	for _, name := range f.Names() {
		for _, need := range eventNeeds[name] {
			if !names[need] {
				return EventFilter{}, fmt.Errorf("event type %s also needs %s", name, need)
			}
		}
	}
	return f, nil
}

// EventNames returns every event type Decode tracks, sorted.
func EventNames() []string {
	out := make([]string, 0, len(eventNeeds))
	for name := range eventNeeds {
		out = append(out, name)
	}
	slices.Sort(out)
	return out
}

// All reports whether the filter selects every type.
func (f EventFilter) All() bool { return f.names == nil }

// Allows reports whether events of the named type are selected.
func (f EventFilter) Allows(name string) bool { return f.All() || f.names[name] }

// Names returns the selected types, sorted.
func (f EventFilter) Names() []string {
	if f.All() {
		return EventNames()
	}
	out := make([]string, 0, len(f.names))
	for name := range f.names {
		out = append(out, name)
	}
	slices.Sort(out)
	return out
}

// Decode is the package's Decode for selected events. Others return (nil, nil)
// without their data being read, like events the indexer does not track.
func (f EventFilter) Decode(e protocol.EventInfo) (any, error) {
	if !f.All() && len(e.TopicXDR) > 0 {
		var topic xdr.ScVal
		if err := xdr.SafeUnmarshalBase64(e.TopicXDR[0], &topic); err != nil {
			return nil, fmt.Errorf("event %s topic 0: %w", e.ID, err)
		}
		if name, err := AsSymbol(topic); err != nil || !f.Allows(name) {
			return nil, nil
		}
	}
	return Decode(e)
}
