package stellartoml

import (
	"fmt"

	"github.com/BurntSushi/toml"
)

// Accounts returns the SEP-1 ACCOUNTS list of a stellar.toml: the Stellar
// accounts the domain says it controls.
func Accounts(content string) ([]string, error) {
	var doc struct {
		Accounts []string `toml:"ACCOUNTS"`
	}
	if _, err := toml.Decode(content, &doc); err != nil {
		return nil, fmt.Errorf("parse stellar.toml accounts: %w", err)
	}
	return doc.Accounts, nil
}
