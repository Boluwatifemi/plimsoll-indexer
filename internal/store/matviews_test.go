package store

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestMaterializedViewsAndRefresh(t *testing.T) {
	s, _ := openStore(t)
	ctx := context.Background()

	views, err := s.MaterializedViews(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var lc *MaterializedView
	for i := range views {
		if views[i].Name == "latest_coverage" {
			lc = &views[i]
		}
	}
	if lc == nil {
		t.Fatalf("latest_coverage not listed: %+v", views)
	}
	if !lc.Populated || !lc.HasUniqueIndex || lc.LastRefresh != nil {
		t.Fatalf("latest_coverage = %+v", lc)
	}

	for _, concurrently := range []bool{false, true} {
		got, err := s.RefreshMaterializedView(ctx, "latest_coverage", concurrently, "test")
		if err != nil {
			t.Fatalf("refresh concurrently=%v: %v", concurrently, err)
		}
		if got.View != "latest_coverage" || got.Concurrently != concurrently || got.Trigger != "test" ||
			got.DurationMs < 0 || got.StartedAt.Location() != time.UTC {
			t.Fatalf("refresh = %+v", got)
		}
	}
	views, err = s.MaterializedViews(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, v := range views {
		if v.Name == "latest_coverage" && (v.LastRefresh == nil || !v.LastRefresh.Concurrently || v.LastRefresh.Trigger != "test") {
			t.Fatalf("last refresh = %+v", v.LastRefresh)
		}
	}
}

func TestRefreshMaterializedViewRejectsUnknownNames(t *testing.T) {
	s, _ := openStore(t)
	for _, name := range []string{"assets", "nope", `latest_coverage"; DROP TABLE assets; --`, ""} {
		if _, err := s.RefreshMaterializedView(context.Background(), name, false, "test"); !errors.Is(err, ErrNotFound) {
			t.Errorf("%q: err = %v, want ErrNotFound", name, err)
		}
	}
}

func TestRefreshMaterializedViewConcurrentNeedsUniqueIndex(t *testing.T) {
	s, _ := openStore(t)
	ctx := context.Background()
	if _, err := s.pool.Exec(ctx, `CREATE MATERIALIZED VIEW test_no_index AS SELECT 1 AS n`); err != nil {
		t.Fatal(err)
	}
	if _, err := s.RefreshMaterializedView(ctx, "test_no_index", true, "test"); !errors.Is(err, ErrConcurrentRefreshUnsupported) {
		t.Fatalf("err = %v", err)
	}
	if _, err := s.RefreshMaterializedView(ctx, "test_no_index", false, "test"); err != nil {
		t.Fatalf("plain refresh: %v", err)
	}
}

func TestRefreshMaterializedViewInProgress(t *testing.T) {
	s, _ := openStore(t)
	ctx := context.Background()
	conn, err := s.pool.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Release()
	if _, err := conn.Exec(ctx, `SELECT pg_advisory_lock($1, hashtext('latest_coverage'))`, matviewLockClass); err != nil {
		t.Fatal(err)
	}
	// The lock is held by another session, as a rebuild still running would.
	if _, err := s.RefreshMaterializedView(ctx, "latest_coverage", false, "test"); !errors.Is(err, ErrRefreshInProgress) {
		t.Fatalf("err = %v, want ErrRefreshInProgress", err)
	}
	if _, err := conn.Exec(ctx, `SELECT pg_advisory_unlock($1, hashtext('latest_coverage'))`, matviewLockClass); err != nil {
		t.Fatal(err)
	}
	if _, err := s.RefreshMaterializedView(ctx, "latest_coverage", false, "test"); err != nil {
		t.Fatalf("refresh after unlock: %v", err)
	}
}
