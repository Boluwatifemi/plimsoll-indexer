package config

import "testing"

func TestParseBondContractID(t *testing.T) {
	const valid = "CCHPT4TEJDPZQDSUVW3NP6A35ROGV4WEFZKT45SKWYCFZSUB7R5HIM7S"
	for _, tc := range []struct {
		raw, want string
		wantErr   bool
	}{
		{"", "", false},
		{"   ", "", false},
		{valid, valid, false},
		{" " + valid + "\n", valid, false},
		{"GBIE3ANCRVCBWETUZXWYKRMP27LQVJHX757XXAQUT3LYHVTNFPPPXEY4", "", true},
		{"not-a-contract", "", true},
	} {
		got, err := parseBondContractID(tc.raw)
		if (err != nil) != tc.wantErr || got != tc.want {
			t.Errorf("parseBondContractID(%q) = %q, %v", tc.raw, got, err)
		}
	}
}

func TestBondContractIDFromEnv(t *testing.T) {
	t.Setenv(BondContractEnv, "")
	if got, err := BondContractID(); got != "" || err != nil {
		t.Fatalf("unset: %q, %v", got, err)
	}
	t.Setenv(BondContractEnv, "bad")
	if _, err := BondContractID(); err == nil {
		t.Fatal("expected an error for a malformed id")
	}
}
