package store

import (
	"context"
	"slices"
	"strings"
	"testing"
)

func TestListDisputesFiltersAcrossAssets(t *testing.T) {
	s, url := openStore(t)
	ctx := context.Background()
	execSQL(t, url, `
		INSERT INTO disputes
		  (event_id, sac, report_as_of, reporter, disputer, status, opened_ledger, opened_at, tx_hash)
		VALUES
		  ('e1', 'CA', now(), 'GR1', 'GD1', 'open',     1, '2026-11-01T00:00:00Z', 't1'),
		  ('e2', 'CB', now(), 'GR1', 'GD2', 'resolved', 2, '2026-11-02T00:00:00Z', 't2'),
		  ('e3', 'CA', now(), 'GR2', 'GD1', 'resolved', 3, '2026-11-03T00:00:00Z', 't3'),
		  ('e4', 'CB', now(), 'GR2', 'GD2', 'open',     4, '2026-11-04T00:00:00Z', 't4')`)

	for _, tc := range []struct {
		name          string
		f             DisputeFilter
		limit, offset int
		want          []string
	}{
		{"all, newest first", DisputeFilter{}, 10, 0, []string{"t4", "t3", "t2", "t1"}},
		{"page", DisputeFilter{}, 2, 1, []string{"t3", "t2"}},
		{"status", DisputeFilter{Status: "open"}, 10, 0, []string{"t4", "t1"}},
		{"asset", DisputeFilter{SAC: "CA"}, 10, 0, []string{"t3", "t1"}},
		{"reporter", DisputeFilter{Reporter: "GR1"}, 10, 0, []string{"t2", "t1"}},
		{"disputer", DisputeFilter{Disputer: "GD2"}, 10, 0, []string{"t4", "t2"}},
		{"combined", DisputeFilter{SAC: "CB", Status: "open", Reporter: "GR2", Disputer: "GD2"}, 10, 0, []string{"t4"}},
		{"no match", DisputeFilter{SAC: "CA", Disputer: "GD2"}, 10, 0, nil},
	} {
		list, err := s.ListDisputes(ctx, tc.f, tc.limit, tc.offset)
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		var got []string
		for _, d := range list {
			got = append(got, d.TxHash)
		}
		if !slices.Equal(got, tc.want) {
			t.Errorf("%s: got %v, want %v", tc.name, got, tc.want)
		}
	}
	if list, err := s.Disputes(ctx, "", "", 10, 0); err != nil || len(list) != 0 {
		t.Errorf("Disputes of no asset = %d, %v; want none", len(list), err)
	}
}

// A page must come from an index in sort order, whichever filter is used.
func TestListDisputesUsesIndexes(t *testing.T) {
	_, url := openStore(t)
	conn := connect(t, url)
	ctx := context.Background()
	if _, err := conn.Exec(ctx, `
		INSERT INTO disputes (event_id, sac, report_as_of, reporter, disputer, status, opened_ledger, opened_at)
		SELECT 'e' || i, 'C' || (i % 50), now(), 'GR' || (i % 50), 'GD' || (i % 50),
		       CASE WHEN i % 10 = 0 THEN 'open' ELSE 'resolved' END, i, now() - (i || ' minutes')::interval
		FROM generate_series(1, 20000) AS i`); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Exec(ctx, `ANALYZE disputes`); err != nil {
		t.Fatal(err)
	}
	for _, f := range []DisputeFilter{{}, {Status: "open"}, {SAC: "C7"}, {Reporter: "GR7"}, {Disputer: "GD7"}} {
		query, args := disputesQuery(f, 100, 0)
		if plan := queryPlan(t, conn, query, args...); strings.Contains(plan, "Seq Scan") {
			t.Errorf("%+v scans the table:\n%s", f, plan)
		}
	}
}
