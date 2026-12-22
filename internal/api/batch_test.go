package api

import (
	"encoding/json"
	"io"
	"log/slog"
	"math/big"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/coverage"
	"github.com/plimsoll-protocol/plimsoll-indexer/internal/soroban"
)

const secondSAC = "CC3SUECAJSAC4PBV4QLUII7X5Y4WNVL5YGTBAQ4CHCAH6R3QLRYJUZHQ"

func postBatch(t *testing.T, r Reader, target, body string) (int, map[string]any) {
	t.Helper()
	s := &Server{Store: r, Log: slog.New(slog.NewTextHandler(io.Discard, nil)), Now: func() time.Time { return now }}
	rec := httptest.NewRecorder()
	s.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodPost, target, strings.NewReader(body)))
	var out map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatalf("decode %q: %v", rec.Body.String(), err)
	}
	return rec.Code, out
}

func batchFake() *fake {
	return &fake{
		assets: []coverage.Asset{{SAC: secondSAC, Code: "AAA"}, {SAC: sac, Code: "PUSD"}},
		supply: map[string]*coverage.Supply{
			sac: {Amount: big.NewInt(1_000_0000000), Ledger: 100, PostedAt: now.Add(-time.Hour)},
		},
		reports: map[string]map[uint32]coverage.Report{
			sac: {coverage.TierIssuerSigned: {
				Tier: coverage.TierIssuerSigned, Amount: big.NewInt(1_020_0000000),
				AsOf: now.Add(-2 * time.Hour), Reporter: "GISS", DocURI: "https://x",
			}},
		},
	}
}

func TestBatchAssets(t *testing.T) {
	f := batchFake()
	unlisted := unlistedSAC(t)
	request, _ := json.Marshal([]string{sac, unlisted, secondSAC, sac})
	code, body := postBatch(t, f, "/v1/assets/batch", string(request))
	if code != http.StatusOK {
		t.Fatalf("status %d: %+v", code, body)
	}
	assets := body["assets"].([]any)
	if len(assets) != 2 || assets[0].(map[string]any)["sac"] != sac || assets[1].(map[string]any)["sac"] != secondSAC {
		t.Fatalf("assets = %+v, want each listed asset once, in request order", assets)
	}
	if got := body["not_listed"].([]any); len(got) != 1 || got[0] != unlisted {
		t.Fatalf("not_listed = %v, want %s", got, unlisted)
	}
	// One query each for supplies and reports, however many assets.
	if f.batchSupplyCalls != 1 || f.batchReportCalls != 1 {
		t.Fatalf("%d supply and %d report queries, want 1 each", f.batchSupplyCalls, f.batchReportCalls)
	}

	// The document is the one the single-asset endpoint serves.
	srv := serverFor(f)
	defer srv.Close()
	if single := get(t, srv, "/v1/assets/"+sac, 200); !reflect.DeepEqual(assets[0], any(single)) {
		t.Fatalf("batch document differs:\n got %+v\nwant %+v", assets[0], single)
	}

	_, body = postBatch(t, f, "/v1/assets/batch?min_tier=3", string(request))
	if got := body["assets"].([]any)[0].(map[string]any)["coverage"]; got != nil {
		t.Fatalf("coverage at min_tier=3 = %+v, want null", got)
	}
	_, body = postBatch(t, f, "/v1/assets/batch", `["`+unlisted+`"]`)
	if got, ok := body["assets"].([]any); !ok || len(got) != 0 {
		t.Fatalf("assets = %v, want an empty array", body["assets"])
	}
}

func TestBatchAssetsRejectsInvalidRequests(t *testing.T) {
	tooMany, _ := json.Marshal(strings.Split(strings.Repeat(sac+",", 50)+sac, ","))
	for _, tc := range []struct{ target, body, code string }{
		{"/v1/assets/batch", "", codeInvalidBody},
		{"/v1/assets/batch", "[]", codeInvalidBody},
		{"/v1/assets/batch", `{"assets":[]}`, codeInvalidBody},
		{"/v1/assets/batch", string(tooMany), codeInvalidBody},
		{"/v1/assets/batch", strings.Repeat(" ", maxBatchBodyBytes) + `["` + sac + `"]`, codeInvalidBody},
		{"/v1/assets/batch", `["not-a-contract"]`, codeInvalidSAC},
		{"/v1/assets/batch?min_tier=9", `["` + sac + `"]`, codeInvalidMinTier},
	} {
		code, body := postBatch(t, &fake{}, tc.target, tc.body)
		if code != http.StatusBadRequest || body["code"] != tc.code {
			t.Errorf("%s %.40q: %d %v, want 400 %s", tc.target, tc.body, code, body["code"], tc.code)
		}
	}
}

func TestBatchAssetsIntegration(t *testing.T) {
	db := openIntegrationStore(t)
	if err := db.ApplyEvents(t.Context(), "plimsoll-events", "c", 100, nil, []any{
		soroban.AssetListed{Meta: soroban.Meta{ID: "e1", Ledger: 1, ClosedAt: now}, SAC: sac, Code: "PUSD", Issuer: "GISS"},
		soroban.AssetListed{Meta: soroban.Meta{ID: "e2", Ledger: 2, ClosedAt: now}, SAC: secondSAC, Code: "PEUR", Issuer: "GISS"},
	}); err != nil {
		t.Fatal(err)
	}
	unlisted := unlistedSAC(t)
	code, body := postBatch(t, db, "/v1/assets/batch", `["`+secondSAC+`","`+sac+`","`+unlisted+`"]`)
	assets := body["assets"].([]any)
	if code != http.StatusOK || len(assets) != 2 || assets[0].(map[string]any)["code"] != "PEUR" || assets[1].(map[string]any)["code"] != "PUSD" {
		t.Fatalf("%d %+v", code, body)
	}
	if got := body["not_listed"].([]any); len(got) != 1 || got[0] != unlisted {
		t.Fatalf("not_listed = %v", got)
	}
}
