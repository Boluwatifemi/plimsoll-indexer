package store

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/soroban"
)

// upsertAssetGroup writes a group's state if the event is newer than the one
// already applied, so a replay cannot undo a later change.
func upsertAssetGroup(ctx context.Context, tx pgx.Tx, m soroban.Meta, group string, minBps uint32, active bool) (pgconn.CommandTag, error) {
	return tx.Exec(ctx, `
		INSERT INTO asset_groups (group_id, min_coverage_bps, active, updated_ledger, updated_event_id, updated_at)
		VALUES ($1, $2, $3, $4, $5, $6)
		ON CONFLICT (group_id) DO UPDATE
		SET min_coverage_bps = CASE WHEN EXCLUDED.active THEN EXCLUDED.min_coverage_bps ELSE asset_groups.min_coverage_bps END,
		    active = EXCLUDED.active, updated_ledger = EXCLUDED.updated_ledger,
		    updated_event_id = EXCLUDED.updated_event_id, updated_at = EXCLUDED.updated_at
		WHERE (EXCLUDED.updated_ledger, EXCLUDED.updated_event_id COLLATE "C") >
		      (asset_groups.updated_ledger, asset_groups.updated_event_id COLLATE "C")`,
		group, int64(minBps), active, int64(m.Ledger), m.ID, m.ClosedAt)
}

// applyAssetGroupSet stores a group's policy and replaces its members.
func applyAssetGroupSet(ctx context.Context, tx pgx.Tx, e soroban.AssetGroupSet) (pgconn.CommandTag, error) {
	tag, err := upsertAssetGroup(ctx, tx, e.Meta, e.GroupID, e.MinCoverageBps, true)
	if err != nil || tag.RowsAffected() == 0 {
		return tag, err
	}
	if _, err := tx.Exec(ctx, `DELETE FROM asset_group_members WHERE group_id = $1`, e.GroupID); err != nil {
		return tag, fmt.Errorf("clear group members: %w", err)
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO asset_group_members (group_id, sac)
		SELECT $1, sac FROM unnest($2::text[]) AS sac
		ON CONFLICT DO NOTHING`, e.GroupID, e.Members); err != nil {
		return tag, fmt.Errorf("insert group members: %w", err)
	}
	return tag, nil
}

// applyAssetGroupRemoved deactivates a group and drops its members.
func applyAssetGroupRemoved(ctx context.Context, tx pgx.Tx, e soroban.AssetGroupRemoved) (pgconn.CommandTag, error) {
	tag, err := upsertAssetGroup(ctx, tx, e.Meta, e.GroupID, 0, false)
	if err != nil || tag.RowsAffected() == 0 {
		return tag, err
	}
	if _, err := tx.Exec(ctx, `DELETE FROM asset_group_members WHERE group_id = $1`, e.GroupID); err != nil {
		return tag, fmt.Errorf("clear group members: %w", err)
	}
	return tag, nil
}

func applyGroupCoverage(ctx context.Context, tx pgx.Tx, e soroban.GroupCoverageUpdated) (pgconn.CommandTag, error) {
	return tx.Exec(ctx, `
		INSERT INTO asset_group_coverage (event_id, group_id, coverage_bps, covered, ledger, closed_at, tx_hash)
		VALUES ($1, $2, $3, $4, $5, $6, $7)
		ON CONFLICT (event_id) DO NOTHING`,
		e.ID, e.GroupID, int64(e.CoverageBps), e.Covered, int64(e.Ledger), e.ClosedAt, e.TxHash)
}
