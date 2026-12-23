package config

import (
	"fmt"
	"os"
	"strings"

	"github.com/stellar/go-stellar-sdk/strkey"
)

// BondContractEnv names the contract that emits coverage bond events
// (bond_deposited, bond_forfeited; plimsoll-contracts#268). It is optional:
// unset, the indexer follows the coverage ledger and the reporter registry
// only, as before, and no bond is indexed.
const BondContractEnv = "BOND_CONTRACT_ID"

// BondContractID reads BOND_CONTRACT_ID. It returns "" when the variable is
// unset or blank, and an error when it is set to something that is not a
// contract address.
func BondContractID() (string, error) {
	return parseBondContractID(os.Getenv(BondContractEnv))
}

func parseBondContractID(raw string) (string, error) {
	id := strings.TrimSpace(raw)
	if id == "" {
		return "", nil
	}
	if !strkey.IsValidContractAddress(id) {
		return "", fmt.Errorf("%s %q is not a contract address (must start with C)", BondContractEnv, id)
	}
	return id, nil
}
