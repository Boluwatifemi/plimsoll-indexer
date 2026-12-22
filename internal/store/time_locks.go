package store

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/soroban"
)

// Time-locked action statuses (migration 0016).
const (
	ActionPending    = "pending"
	ActionExecuted   = "executed"
	ActionCancelled  = "cancelled"
	ActionSuperseded = "superseded"
)

// ActionUpgrade is the one kind of time-locked admin action the contracts have.
const ActionUpgrade = "upgrade"

// TimeLockedAction is an admin action that cannot run before
// ExecutableAtLedger (#285): today, a proposed contract upgrade.
type TimeLockedAction struct {
	Contract           string
	Action             string
	WasmHash           string
	Status             string
	ProposedEventID    string
	ProposedLedger     uint32
	ProposedAt         time.Time
	ProposedTxHash     string
	ExecutableAtLedger uint32
	// The event that executed, cancelled or superseded the action; nil while
	// it is pending.
	ResolvedEventID *string
	ResolvedLedger  *uint32
	ResolvedAt      *time.Time
	ResolvedTxHash  *string
}

// resolvePending closes the pending action of contract proposed before the
// event that resolves it.
func resolvePending(ctx context.Context, db dbtx, meta soroban.Meta, status, wasmHash string) (pgconn.CommandTag, error) {
	query := `
		UPDATE time_locked_actions
		SET status = $2, resolved_event_id = $3, resolved_ledger = $4, resolved_at = $5, resolved_tx_hash = $6
		WHERE contract = $1 AND status = 'pending' AND proposed_event_id < $3`
	args := []any{meta.Contract, status, meta.ID, int64(meta.Ledger), meta.ClosedAt, meta.TxHash}
	if wasmHash != "" {
		query += ` AND wasm_hash = $7`
		args = append(args, wasmHash)
	}
	return db.Exec(ctx, query, args...)
}

func applyUpgradeProposed(ctx context.Context, db dbtx, e soroban.UpgradeProposed) (pgconn.CommandTag, error) {
	// A new proposal replaces the pending one and restarts the clock.
	if _, err := resolvePending(ctx, db, e.Meta, ActionSuperseded, ""); err != nil {
		return pgconn.CommandTag{}, err
	}
	return db.Exec(ctx, `
		INSERT INTO time_locked_actions
		  (proposed_event_id, contract, action, wasm_hash, proposed_ledger, proposed_at, proposed_tx_hash,
		   executable_at_ledger, status)
		VALUES ($1, $2, 'upgrade', $3, $4, $5, $6, $7, 'pending')
		ON CONFLICT (proposed_event_id) DO NOTHING`,
		e.ID, e.Contract, e.WasmHash, int64(e.Ledger), e.ClosedAt, e.TxHash, int64(e.ExecutableAtLedger))
}

func applyUpgradeExecuted(ctx context.Context, db dbtx, e soroban.UpgradeExecuted) (pgconn.CommandTag, error) {
	if _, err := resolvePending(ctx, db, e.Meta, ActionExecuted, e.WasmHash); err != nil {
		return pgconn.CommandTag{}, err
	}
	// The upgrade also starts a new code epoch (#283).
	return openUpgradeEpoch(ctx, db, e)
}

func applyUpgradeCancelled(ctx context.Context, db dbtx, e soroban.UpgradeCancelled) (pgconn.CommandTag, error) {
	return resolvePending(ctx, db, e.Meta, ActionCancelled, "")
}

// TimeLockedActions lists time-locked actions, soonest executable first. An
// empty status lists every status; an empty contract, every contract.
func (s *Store) TimeLockedActions(ctx context.Context, status, contract string, limit int) ([]TimeLockedAction, error) {
	defer measureQuery("time_locked_actions")()
	rows, err := s.pool.Query(ctx, `
		SELECT contract, action, wasm_hash, status, proposed_event_id, proposed_ledger, proposed_at,
		       proposed_tx_hash, executable_at_ledger, resolved_event_id, resolved_ledger, resolved_at,
		       resolved_tx_hash
		FROM time_locked_actions
		WHERE ($1 = '' OR status = $1) AND ($2 = '' OR contract = $2)
		ORDER BY executable_at_ledger, proposed_event_id
		LIMIT $3`, status, contract, limit)
	if err != nil {
		return nil, fmt.Errorf("query time-locked actions: %w", err)
	}
	defer rows.Close()
	var out []TimeLockedAction
	for rows.Next() {
		var a TimeLockedAction
		var proposedLedger, executable int64
		var resolvedLedger *int64
		if err := rows.Scan(&a.Contract, &a.Action, &a.WasmHash, &a.Status, &a.ProposedEventID,
			&proposedLedger, &a.ProposedAt, &a.ProposedTxHash, &executable, &a.ResolvedEventID,
			&resolvedLedger, &a.ResolvedAt, &a.ResolvedTxHash); err != nil {
			return nil, fmt.Errorf("scan time-locked action: %w", err)
		}
		a.ProposedLedger = uint32(proposedLedger)
		a.ExecutableAtLedger = uint32(executable)
		a.ProposedAt = a.ProposedAt.UTC()
		if resolvedLedger != nil {
			l := uint32(*resolvedLedger)
			a.ResolvedLedger = &l
		}
		if a.ResolvedAt != nil {
			t := a.ResolvedAt.UTC()
			a.ResolvedAt = &t
		}
		out = append(out, a)
	}
	return out, rows.Err()
}
