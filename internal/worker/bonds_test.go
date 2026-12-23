package worker

import (
	"slices"
	"testing"
)

func TestWithBondContract(t *testing.T) {
	base := []string{"CLEDGER", "CREGISTRY"}
	for _, tc := range []struct {
		name, bond string
		want       []string
	}{
		{"not configured", "", []string{"CLEDGER", "CREGISTRY"}},
		{"separate contract", "CVAULT", []string{"CLEDGER", "CREGISTRY", "CVAULT"}},
		{"already followed", "CREGISTRY", []string{"CLEDGER", "CREGISTRY"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := WithBondContract(base, tc.bond)
			if !slices.Equal(got, tc.want) {
				t.Fatalf("got %v, want %v", got, tc.want)
			}
			if !slices.Equal(base, []string{"CLEDGER", "CREGISTRY"}) {
				t.Fatalf("input modified: %v", base)
			}
		})
	}
}
