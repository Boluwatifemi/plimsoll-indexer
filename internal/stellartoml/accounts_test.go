package stellartoml

import (
	"slices"
	"testing"
)

func TestAccounts(t *testing.T) {
	got, err := Accounts("VERSION = \"2.0.0\"\nACCOUNTS = [\"GA\", \"GB\"]\n[DOCUMENTATION]\nORG_NAME = \"Acme\"\n")
	if err != nil || !slices.Equal(got, []string{"GA", "GB"}) {
		t.Fatalf("accounts = %v, %v", got, err)
	}
	if got, err := Accounts("VERSION = \"2.0.0\"\n"); err != nil || len(got) != 0 {
		t.Errorf("no ACCOUNTS: %v, %v; want none", got, err)
	}
	// SEP-1's ACCOUNTS is top level: one nested in a table is not the list.
	if got, err := Accounts("[DOCUMENTATION]\nACCOUNTS = [\"GA\"]\n"); err != nil || len(got) != 0 {
		t.Errorf("nested ACCOUNTS: %v, %v; want none", got, err)
	}
	if _, err := Accounts("ACCOUNTS = \"GA\"\n"); err == nil {
		t.Error("a string ACCOUNTS was accepted")
	}
}
