package api

import (
	"testing"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/coverage"
	"github.com/plimsoll-protocol/plimsoll-indexer/internal/store"
)

const disputeAccount = "GDACI55IMI5DDZWMZ2EAXWK57AV75VE4626YYBAHQJYDV7QFPNNFK6HJ"

func TestListDisputesEndpoint(t *testing.T) {
	f := &fake{allDisputes: []coverage.Dispute{
		{SAC: sac, Reporter: "GR1", Disputer: "GD1", Status: "open", OpenedAt: now, ReportAsOf: now},
		{SAC: "COTHER", Reporter: "GR2", Disputer: "GD2", Status: "resolved", OpenedAt: now, ReportAsOf: now},
	}}
	srv := serverFor(f)
	defer srv.Close()

	body := get(t, srv, "/v1/disputes", 200)
	list := body["disputes"].([]any)
	if len(list) != 2 || list[0].(map[string]any)["sac"] != sac || list[1].(map[string]any)["sac"] != "COTHER" {
		t.Fatalf("disputes = %+v, want both with their asset", list)
	}
	if _, ok := body["next_offset"]; ok {
		t.Fatal("next_offset on the last page")
	}

	body = get(t, srv, "/v1/disputes?limit=1", 200)
	if len(body["disputes"].([]any)) != 1 || body["next_offset"] != float64(1) {
		t.Fatalf("first page = %+v", body)
	}
	body = get(t, srv, "/v1/disputes?limit=1&offset=1", 200)
	if _, ok := body["next_offset"]; ok || len(body["disputes"].([]any)) != 1 {
		t.Fatalf("last page = %+v", body)
	}

	get(t, srv, "/v1/disputes?status=OPEN&sac="+sac+"&reporter="+disputeAccount+"&disputer="+sac, 200)
	if want := (store.DisputeFilter{SAC: sac, Status: "open", Reporter: disputeAccount, Disputer: sac}); f.disputeQuery != want {
		t.Fatalf("filter = %+v, want %+v", f.disputeQuery, want)
	}

	f.allDisputes = nil
	if list, ok := get(t, srv, "/v1/disputes", 200)["disputes"].([]any); !ok || len(list) != 0 {
		t.Fatal("no disputes must be an empty array")
	}
}

func TestListDisputesRejectsBadFilters(t *testing.T) {
	srv := server()
	defer srv.Close()
	for query, want := range map[string][2]string{
		"status=closed":  {"invalid_status", "status"},
		"sac=nope":       {"invalid_sac", "sac"},
		"reporter=nope":  {"invalid_address", "reporter"},
		"disputer=GNOPE": {"invalid_address", "disputer"},
		"limit=0":        {"invalid_limit", "limit"},
		"offset=-1":      {"invalid_offset", "offset"},
	} {
		body := get(t, srv, "/v1/disputes?"+query, 400)
		details, _ := body["details"].(map[string]any)
		if body["code"] != want[0] || details["parameter"] != want[1] {
			t.Errorf("%s: body %+v, want %v", query, body, want)
		}
	}
}
