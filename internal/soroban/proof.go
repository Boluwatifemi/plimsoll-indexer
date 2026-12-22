package soroban

import (
	"log/slog"

	"github.com/stellar/go-stellar-sdk/xdr"
)

// proofHash reads the optional proof_hash of a reserve_posted event, the merkle
// root of the reserve evidence (plimsoll-contracts#261).
//
// Deployed contracts do not send it, and an Option<BytesN<32>> left unset
// arrives as void. Neither is an error. Nor is a value of another type: the
// report itself is sound, so it is stored without a proof instead of stopping
// ingestion.
func proofHash(eventID string, fields map[string]xdr.ScVal) *string {
	v, ok := fields["proof_hash"]
	if !ok || v.Type == xdr.ScValTypeScvVoid {
		return nil
	}
	hash, err := AsHex(v)
	if err != nil || len(hash) != 64 {
		slog.Warn("ignoring a proof_hash that is not 32 bytes", "event", eventID, "type", v.Type.String())
		return nil
	}
	return &hash
}
