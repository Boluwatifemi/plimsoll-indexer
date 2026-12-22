package soroban

import (
	"time"

	"github.com/stellar/go-stellar-sdk/xdr"
)

// Dispute events raised by the coverage ledger (plimsoll-contracts#91).
//
//	report_disputed  topics (sym, sac, as_of u64)  data { disputer, hold_until_ledger u32 }
//	dispute_resolved topics (sym, sac, as_of u64)  data none
const (
	EventReportDisputed  = "report_disputed"
	EventDisputeResolved = "dispute_resolved"
)

// ReportDisputed is a watcher freezing the report identified by SAC and AsOf
// until HoldUntilLedger. The event does not name the reporter who signed it.
type ReportDisputed struct {
	Meta
	SAC             string
	AsOf            time.Time
	Disputer        string
	HoldUntilLedger uint32
}

// DisputeResolved is the admin lifting a dispute before or after its hold ends.
type DisputeResolved struct {
	Meta
	SAC  string
	AsOf time.Time
}

// dispute decodes the two events above. The reporter registry raises an event
// that is also named report_disputed, keyed by a report id instead of an asset;
// it is a different event and is not tracked.
func (d *decoder) dispute(name string, meta Meta, value xdr.ScVal) (any, error) {
	if len(d.topics) > 1 && d.topics[1].Type != xdr.ScValTypeScvAddress {
		return nil, nil
	}
	sac := d.topicAddr(1)
	asOf, err := AsU64(d.topic(2))
	d.set(err)
	at := time.Unix(int64(asOf), 0).UTC()
	if name == EventDisputeResolved {
		return DisputeResolved{Meta: meta, SAC: sac, AsOf: at}, d.wrap(meta.ID, name)
	}
	f := d.fields(value)
	out := ReportDisputed{Meta: meta, SAC: sac, AsOf: at}
	out.Disputer = d.addr(f, "disputer")
	out.HoldUntilLedger = d.u32(f, "hold_until_ledger")
	return out, d.wrap(meta.ID, name)
}
