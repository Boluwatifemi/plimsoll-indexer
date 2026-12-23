package api

import (
	"math/big"
	"net/http"
	"testing"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/coverage"
)

func TestCredibilityWeightsEndpoint(t *testing.T) {
	name := "Acme"
	f := newFake()
	f.stakes = map[string][]coverage.ReporterStake{sac: {
		{Reporter: "GNEW", Tier: coverage.TierAuditorSigned, ReportCount: 1, LastReportAsOf: now},
		{Reporter: "GLOW", Tier: coverage.TierTranscribed, ReportCount: 2, LastReportAsOf: now, Stake: big.NewInt(100)},
		{Reporter: "GAUD", Name: &name, Tier: coverage.TierAuditorSigned, ReportCount: 3, LastReportAsOf: now, Stake: big.NewInt(300)},
	}}
	srv := serverFor(f)
	defer srv.Close()
	path := "/v1/assets/" + sac + "/credibility-weights"

	body := get(t, srv, path, http.StatusOK)
	if body["sac"] != sac || body["min_tier"] != "transcribed" || body["total_stake"] != "400" {
		t.Fatalf("body = %+v", body)
	}
	list := body["reporters"].([]any)
	if len(list) != 3 {
		t.Fatalf("reporters = %+v, want 3", list)
	}
	top := list[0].(map[string]any)
	if top["reporter"] != "GAUD" || top["name"] != "Acme" || top["tier"] != "auditor_signed" ||
		top["stake"] != "300" || top["weight_bps"].(float64) != 7500 || top["report_count"].(float64) != 3 {
		t.Errorf("largest reporter = %+v", top)
	}
	// Unknown is null, present and last: never a zero, never left out.
	unknown := list[2].(map[string]any)
	for _, field := range []string{"name", "stake", "weight_bps"} {
		if v, ok := unknown[field]; !ok || v != nil {
			t.Errorf("unknown reporter %s = %v (present %t), want null", field, v, ok)
		}
	}

	// The share is of the stake at the tiers asked for.
	strong := get(t, srv, path+"?min_tier=3", http.StatusOK)
	if strong["total_stake"] != "300" || len(strong["reporters"].([]any)) != 2 {
		t.Errorf("min_tier=3: %+v", strong)
	}
}

func TestCredibilityWeightsRejectsAndEmpties(t *testing.T) {
	srv := server()
	defer srv.Close()
	for path, want := range map[string]struct {
		status int
		code   string
	}{
		"/v1/assets/not-a-sac/credibility-weights":              {http.StatusBadRequest, "invalid_sac"},
		"/v1/assets/" + sac + "/credibility-weights?min_tier=4": {http.StatusBadRequest, "invalid_min_tier"},
		"/v1/assets/" + unlistedSAC(t) + "/credibility-weights": {http.StatusNotFound, "asset_not_listed"},
	} {
		if body := get(t, srv, path, want.status); body["code"] != want.code {
			t.Errorf("%s: code = %v, want %s", path, body["code"], want.code)
		}
	}
	body := get(t, srv, "/v1/assets/"+sac+"/credibility-weights", http.StatusOK)
	if list, ok := body["reporters"].([]any); !ok || len(list) != 0 || body["total_stake"] != "0" {
		t.Errorf("an asset with no reporters = %+v, want an empty array and a zero total", body)
	}
}

func TestAssetBondEndpoint(t *testing.T) {
	name := "Acme"
	large := big.NewInt(0).SetUint64(1_234_567_890_123_456_789)
	f := newFake()
	f.stakes = map[string][]coverage.ReporterStake{sac: {
		{Reporter: "GUNKNOWN", Tier: coverage.TierIssuerSigned, ReportCount: 1, LastReportAsOf: now},
		{Reporter: "GKNOWN", Name: &name, Tier: coverage.TierAuditorSigned, ReportCount: 3, LastReportAsOf: now, Stake: large},
	}}
	srv := serverFor(f)
	defer srv.Close()

	body := get(t, srv, "/v1/assets/"+sac+"/bond", http.StatusOK)
	if body["sac"] != sac || body["min_tier"] != "transcribed" ||
		body["total_known_bond_stroops"] != large.String() || body["unknown_bond_reporters"].(float64) != 1 {
		t.Fatalf("bond response = %+v", body)
	}
	reporters := body["reporters"].([]any)
	if len(reporters) != 2 {
		t.Fatalf("reporters = %+v, want 2", reporters)
	}
	first := reporters[0].(map[string]any)
	if first["reporter"] != "GKNOWN" || first["name"] != "Acme" ||
		first["bond_stroops"] != large.String() || first["tier"] != "auditor_signed" ||
		first["report_count"].(float64) != 3 {
		t.Errorf("known bond = %+v", first)
	}
	unknown := reporters[1].(map[string]any)
	if _, ok := unknown["bond_stroops"]; !ok || unknown["bond_stroops"] != nil {
		t.Errorf("unknown bond = %+v, want present null", unknown)
	}

	strong := get(t, srv, "/v1/assets/"+sac+"/bond?min_tier=3", http.StatusOK)
	if strong["total_known_bond_stroops"] != large.String() || len(strong["reporters"].([]any)) != 1 {
		t.Errorf("min_tier=3 response = %+v", strong)
	}
}

func TestAssetBondRejectsInvalidAssetAndTier(t *testing.T) {
	srv := server()
	defer srv.Close()
	for path, want := range map[string]struct {
		status int
		code   string
	}{
		"/v1/assets/not-a-sac/bond":              {http.StatusBadRequest, "invalid_sac"},
		"/v1/assets/" + sac + "/bond?min_tier=4": {http.StatusBadRequest, "invalid_min_tier"},
		"/v1/assets/" + unlistedSAC(t) + "/bond": {http.StatusNotFound, "asset_not_listed"},
	} {
		if body := get(t, srv, path, want.status); body["code"] != want.code {
			t.Errorf("%s: code = %v, want %s", path, body["code"], want.code)
		}
	}
}
