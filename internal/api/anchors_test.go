package api

import (
	"context"
	"net/http"
	"testing"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/coverage"
)

type anchorFake struct{ *fake }

// ReporterAnchors has a result for GAUD only.
func (anchorFake) ReporterAnchors(context.Context, []string) (map[string]coverage.ReporterAnchor, error) {
	return map[string]coverage.ReporterAnchor{
		"GAUD": {Status: coverage.AnchorError, HomeDomain: "acme.example", Error: "dial 10.0.0.1", CheckedAt: now},
	}, nil
}

func TestReportersCarryAnchor(t *testing.T) {
	srv := serveReader(t, anchorFake{newFake()}, NetworkInfo{})
	byAddress := map[string]map[string]any{}
	for _, r := range get(t, srv, "/v1/reporters?include_deleted=true", http.StatusOK)["reporters"].([]any) {
		rep := r.(map[string]any)
		byAddress[rep["address"].(string)] = rep
	}
	anchor, ok := byAddress["GAUD"]["anchor"].(map[string]any)
	if !ok || anchor["status"] != "error" || anchor["home_domain"] != "acme.example" || anchor["verified_at"] != nil {
		t.Errorf("anchor = %+v", anchor)
	}
	// The reason can describe the indexer's own network, so it stays in the logs.
	if _, leaked := anchor["error"]; leaked {
		t.Errorf("anchor = %+v, want no error text", anchor)
	}
	if v, ok := byAddress["GONE"]["anchor"]; !ok || v != nil {
		t.Errorf("unchecked reporter's anchor = %v (present %t), want null", v, ok)
	}
}
