package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

// ---- materialized views ---------------------------------------------------

// ErrRefreshInProgress is returned when another rebuild of the same view,
// started through RefreshMaterializedView, has not finished.
var ErrRefreshInProgress = errors.New("materialized view refresh already in progress")

// ErrConcurrentRefreshUnsupported is returned for a concurrent refresh of a
// view Postgres cannot refresh concurrently: one with no plain unique index,
// or one that has never been populated.
var ErrConcurrentRefreshUnsupported = errors.New("materialized view cannot be refreshed concurrently")

// matviewLockClass is the first key of the two-key advisory locks that keep
// two manual rebuilds of one view from queueing behind each other. Two-key
// locks never conflict with the single-key poster and migration locks.
const matviewLockClass = int32(0x706c6d76) // "plmv"

// MaterializedView describes one materialized view in the indexer's schema.
type MaterializedView struct {
	Name           string `json:"name"`
	Populated      bool   `json:"populated"`
	HasUniqueIndex bool   `json:"concurrent_refresh_supported"`
	SizeBytes      int64  `json:"size_bytes"`
	// LastRefresh is the newest manual rebuild, nil if there has been none.
	LastRefresh *ViewRefresh `json:"last_refresh"`
}

// ViewRefresh is one completed manual rebuild.
type ViewRefresh struct {
	View         string    `json:"view"`
	Concurrently bool      `json:"concurrently"`
	Trigger      string    `json:"trigger"`
	StartedAt    time.Time `json:"started_at"`
	DurationMs   int64     `json:"duration_ms"`
}

// MaterializedViews lists the materialized views in the current schema, so
// only names that exist can ever be refreshed.
func (s *Store) MaterializedViews(ctx context.Context) ([]MaterializedView, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT m.matviewname, m.ispopulated,
		       EXISTS (
		           SELECT 1 FROM pg_index i
		           WHERE i.indrelid = c.oid AND i.indisunique
		             AND i.indpred IS NULL AND i.indexprs IS NULL
		       ),
		       pg_total_relation_size(c.oid),
		       r.is_concurrent, r.triggered_by, r.started_at, r.duration_ms
		FROM pg_matviews m
		JOIN pg_namespace n ON n.nspname = m.schemaname
		JOIN pg_class c ON c.relnamespace = n.oid AND c.relname = m.matviewname
		LEFT JOIN LATERAL (
		    SELECT is_concurrent, triggered_by, started_at, duration_ms
		    FROM materialized_view_refreshes
		    WHERE view_name = m.matviewname
		    ORDER BY started_at DESC, id DESC
		    LIMIT 1
		) r ON true
		WHERE m.schemaname = current_schema()
		ORDER BY m.matviewname`)
	if err != nil {
		return nil, fmt.Errorf("list materialized views: %w", err)
	}
	defer rows.Close()
	out := []MaterializedView{}
	for rows.Next() {
		var v MaterializedView
		var concurrently *bool
		var trigger *string
		var startedAt *time.Time
		var duration *int64
		if err := rows.Scan(&v.Name, &v.Populated, &v.HasUniqueIndex, &v.SizeBytes,
			&concurrently, &trigger, &startedAt, &duration); err != nil {
			return nil, fmt.Errorf("scan materialized view: %w", err)
		}
		if startedAt != nil {
			v.LastRefresh = &ViewRefresh{
				View:         v.Name,
				Concurrently: concurrently != nil && *concurrently,
				StartedAt:    startedAt.UTC(),
			}
			if trigger != nil {
				v.LastRefresh.Trigger = *trigger
			}
			if duration != nil {
				v.LastRefresh.DurationMs = *duration
			}
		}
		out = append(out, v)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list materialized views: %w", err)
	}
	return out, nil
}

// RefreshMaterializedView rebuilds one materialized view and records the
// rebuild. name must be a view MaterializedViews lists, otherwise ErrNotFound.
// A concurrent refresh keeps the view readable while it runs; a plain one is
// faster but blocks readers. trigger says who asked, e.g. "api".
func (s *Store) RefreshMaterializedView(ctx context.Context, name string, concurrently bool, trigger string) (ViewRefresh, error) {
	views, err := s.MaterializedViews(ctx)
	if err != nil {
		return ViewRefresh{}, err
	}
	var view *MaterializedView
	for i := range views {
		if views[i].Name == name {
			view = &views[i]
			break
		}
	}
	if view == nil {
		return ViewRefresh{}, ErrNotFound
	}
	if concurrently && (!view.HasUniqueIndex || !view.Populated) {
		return ViewRefresh{}, ErrConcurrentRefreshUnsupported
	}

	conn, err := s.pool.Acquire(ctx)
	if err != nil {
		return ViewRefresh{}, fmt.Errorf("acquire connection: %w", err)
	}
	defer conn.Release()
	var locked bool
	if err := conn.QueryRow(ctx, `SELECT pg_try_advisory_lock($1, hashtext($2))`,
		matviewLockClass, name).Scan(&locked); err != nil {
		return ViewRefresh{}, fmt.Errorf("lock materialized view %s: %w", name, err)
	}
	if !locked {
		return ViewRefresh{}, ErrRefreshInProgress
	}
	defer func() {
		// Unlock even if the request was cancelled, or the lock would stay
		// with the pooled connection.
		_, _ = conn.Exec(context.WithoutCancel(ctx), `SELECT pg_advisory_unlock($1, hashtext($2))`,
			matviewLockClass, name)
	}()

	stmt := "REFRESH MATERIALIZED VIEW "
	if concurrently {
		stmt += "CONCURRENTLY "
	}
	stmt += pgx.Identifier{name}.Sanitize()
	started := time.Now()
	if _, err := conn.Exec(ctx, stmt); err != nil {
		return ViewRefresh{}, fmt.Errorf("refresh materialized view %s: %w", name, err)
	}
	out := ViewRefresh{
		View:         name,
		Concurrently: concurrently,
		Trigger:      trigger,
		StartedAt:    started.UTC().Truncate(time.Microsecond),
		DurationMs:   time.Since(started).Milliseconds(),
	}
	if _, err := conn.Exec(ctx, `
		INSERT INTO materialized_view_refreshes (view_name, is_concurrent, triggered_by, started_at, duration_ms)
		VALUES ($1, $2, $3, $4, $5)`,
		out.View, out.Concurrently, out.Trigger, out.StartedAt, out.DurationMs); err != nil {
		return out, fmt.Errorf("record refresh of %s: %w", name, err)
	}
	return out, nil
}
