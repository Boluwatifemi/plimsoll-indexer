package soroban

import (
	"regexp"

	"github.com/stellar/go-stellar-sdk/xdr"
)

// FieldProtocolVersion is the data-map field naming the Plimsoll protocol
// version an event was written under (plimsoll-contracts#287).
const FieldProtocolVersion = "protocol_version"

// semverPattern is MAJOR.MINOR.PATCH with optional pre-release and build parts,
// as given by semver.org.
var semverPattern = regexp.MustCompile(`^(0|[1-9]\d*)\.(0|[1-9]\d*)\.(0|[1-9]\d*)` +
	`(?:-(?:0|[1-9]\d*|\d*[a-zA-Z-][0-9a-zA-Z-]*)(?:\.(?:0|[1-9]\d*|\d*[a-zA-Z-][0-9a-zA-Z-]*))*)?` +
	`(?:\+[0-9a-zA-Z-]+(?:\.[0-9a-zA-Z-]+)*)?$`)

// protocolVersion reads the optional protocol version out of an event's data.
//
// It returns nil when the event carries none, which is every event of the
// contracts deployed today, and also when the value is not a semver string. The
// version describes an event and never decides whether it is stored: rejecting
// the event over it would stop ingestion at that ledger. The bytes as received
// stay in raw_events either way.
func protocolVersion(value xdr.ScVal) *string {
	if value.Type != xdr.ScValTypeScvMap {
		return nil
	}
	fields, err := Fields(value)
	if err != nil {
		return nil
	}
	v, ok := fields[FieldProtocolVersion]
	if !ok {
		return nil
	}
	s, err := AsString(v)
	if err != nil || !semverPattern.MatchString(s) {
		return nil
	}
	return &s
}
