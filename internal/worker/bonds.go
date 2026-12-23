package worker

// Coverage bond indexing.
//
// Bond deposits and forfeitures (soroban.BondChanged) travel the ordinary
// ingest path: Ingester pages the configured contracts, soroban.Decode turns
// bond_deposited and bond_forfeited into BondChanged, and store.ApplyEvents
// writes them to coverage_bond_events and folds them into coverage_bonds in
// the same transaction that advances the cursor. The only thing ingestion
// needs is to follow the contract that emits them, which WithBondContract
// adds.

// WithBondContract returns contractIDs with bondContractID appended, unless it
// is empty or already listed. The input slice is not modified.
func WithBondContract(contractIDs []string, bondContractID string) []string {
	out := append([]string(nil), contractIDs...)
	if bondContractID == "" {
		return out
	}
	for _, id := range out {
		if id == bondContractID {
			return out
		}
	}
	return append(out, bondContractID)
}
