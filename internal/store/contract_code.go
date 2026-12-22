package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	protocol "github.com/stellar/go-stellar-sdk/protocols/rpc"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/soroban"
)

// dbtx is what both a pool and a transaction offer, so a helper can run inside
// ApplyEvents' transaction or on its own.
type dbtx interface {
	Exec(context.Context, string, ...any) (pgconn.CommandTag, error)
	Query(context.Context, string, ...any) (pgx.Rows, error)
	QueryRow(context.Context, string, ...any) pgx.Row
}

// Code epoch sources (migration 0014).
const (
	CodeSourceEvent = "event"
	CodeSourceChain = "chain"
)

// CodeEpoch is a stretch of a contract's history run by one wasm (#283): every
// event with an id after StartsAfter, up to the next epoch.
type CodeEpoch struct {
	Contract    string
	StartsAfter string
	WasmHash    string
	// Version is the contract's version() for this code, nil when the
	// contract does not export one or the code is no longer the live code.
	Version *uint32
	// Source is CodeSourceEvent for an upgrade_executed event and
	// CodeSourceChain for a read of the live instance.
	Source     string
	Ledger     uint32
	ObservedAt time.Time
	ProbedAt   *time.Time
}

// chainEpochStart is the id every event of ledger+1 sorts after: a read of the
// live instance shows the code once ledger has closed.
func chainEpochStart(ledger uint32) string {
	return protocol.Cursor{Ledger: ledger + 1}.String()
}

// stampRange sets the code of every stored event of contract in the epoch that
// starts after startsAfter, up to and including the event the next epoch starts
// after (an upgrade_executed event is the last one the old code emits).
func stampRange(ctx context.Context, db dbtx, contract, startsAfter, wasmHash string, version *uint32) error {
	_, err := db.Exec(ctx, `
		UPDATE raw_events SET contract_wasm_hash = $3, contract_version = $4
		WHERE contract = $1 AND id > $2
		  AND id <= COALESCE(
		      (SELECT MIN(starts_after) FROM contract_code_epochs
		       WHERE contract = $1 AND starts_after > $2),
		      id)`,
		contract, startsAfter, wasmHash, versionArg(version))
	if err != nil {
		return fmt.Errorf("stamp code of %s events: %w", contract, err)
	}
	return nil
}

func versionArg(v *uint32) any {
	if v == nil {
		return nil
	}
	return int64(*v)
}

// openUpgradeEpoch records the code an upgrade_executed event installs. The
// version is unknown until the live instance is read; the stored events after
// the upgrade are re-stamped, since a page saves its raw events before it
// applies the decoded ones.
func openUpgradeEpoch(ctx context.Context, db dbtx, e soroban.UpgradeExecuted) (pgconn.CommandTag, error) {
	tag, err := db.Exec(ctx, `
		INSERT INTO contract_code_epochs (contract, starts_after, wasm_hash, source, ledger)
		VALUES ($1, $2, $3, 'event', $4)
		ON CONFLICT (contract, starts_after) DO NOTHING`,
		e.Contract, e.ID, e.WasmHash, int64(e.Ledger))
	if err != nil {
		return tag, fmt.Errorf("open code epoch: %w", err)
	}
	// A version already learned for this wasm (an earlier epoch running the
	// same code) carries over.
	var version *int64
	err = db.QueryRow(ctx, `
		SELECT version FROM contract_code_epochs
		WHERE contract = $1 AND wasm_hash = $2 AND version IS NOT NULL
		LIMIT 1`, e.Contract, e.WasmHash).Scan(&version)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return tag, fmt.Errorf("read code version: %w", err)
	}
	var v *uint32
	if version != nil {
		u := uint32(*version)
		v = &u
		if _, err := db.Exec(ctx, `
			UPDATE contract_code_epochs SET version = $3
			WHERE contract = $1 AND starts_after = $2`, e.Contract, e.ID, *version); err != nil {
			return tag, fmt.Errorf("copy code version: %w", err)
		}
	}
	return tag, stampRange(ctx, db, e.Contract, e.ID, e.WasmHash, v)
}

// ContractCodeNeedsRead reports whether the live code of contract should be
// read: it has no code history yet, or its latest epoch has never been
// compared with the live instance.
func (s *Store) ContractCodeNeedsRead(ctx context.Context, contract string) (bool, error) {
	var probed *time.Time
	err := s.pool.QueryRow(ctx, `
		SELECT probed_at FROM contract_code_epochs
		WHERE contract = $1 ORDER BY starts_after DESC LIMIT 1`, contract).Scan(&probed)
	if errors.Is(err, pgx.ErrNoRows) {
		return true, nil
	}
	if err != nil {
		return false, fmt.Errorf("read code epoch of %s: %w", contract, err)
	}
	return probed == nil, nil
}

// RecordContractCode records what a read of contract's live instance found.
//
// With no history yet, it opens a chain epoch for every event after the
// ledger the read saw. Otherwise it marks the latest epoch as read and, when
// that epoch runs the live wasm, fills in its version and every stored event's.
// A live wasm that differs from the latest epoch means an upgrade the indexer
// has not ingested yet; its upgrade_executed event will open the epoch, so
// nothing is guessed here.
func (s *Store) RecordContractCode(ctx context.Context, contract string, code soroban.ContractCode) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	var latest CodeEpoch
	err = tx.QueryRow(ctx, `
		SELECT starts_after, wasm_hash FROM contract_code_epochs
		WHERE contract = $1 ORDER BY starts_after DESC LIMIT 1
		FOR UPDATE`, contract).Scan(&latest.StartsAfter, &latest.WasmHash)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		start := chainEpochStart(code.Ledger)
		if _, err := tx.Exec(ctx, `
			INSERT INTO contract_code_epochs (contract, starts_after, wasm_hash, version, source, ledger, probed_at)
			VALUES ($1, $2, $3, $4, 'chain', $5, now())
			ON CONFLICT (contract, starts_after) DO NOTHING`,
			contract, start, code.WasmHash, versionArg(code.Version), int64(code.Ledger)); err != nil {
			return fmt.Errorf("open chain code epoch: %w", err)
		}
		if err := stampRange(ctx, tx, contract, start, code.WasmHash, code.Version); err != nil {
			return err
		}
	case err != nil:
		return fmt.Errorf("read code epoch of %s: %w", contract, err)
	default:
		if _, err := tx.Exec(ctx, `
			UPDATE contract_code_epochs SET probed_at = now()
			WHERE contract = $1 AND starts_after = $2`, contract, latest.StartsAfter); err != nil {
			return fmt.Errorf("mark code epoch read: %w", err)
		}
		if latest.WasmHash == code.WasmHash && code.Version != nil {
			if _, err := tx.Exec(ctx, `
				UPDATE contract_code_epochs SET version = $3
				WHERE contract = $1 AND wasm_hash = $2`,
				contract, code.WasmHash, int64(*code.Version)); err != nil {
				return fmt.Errorf("record code version: %w", err)
			}
			if _, err := tx.Exec(ctx, `
				UPDATE raw_events SET contract_version = $3
				WHERE contract = $1 AND contract_wasm_hash = $2`,
				contract, code.WasmHash, int64(*code.Version)); err != nil {
				return fmt.Errorf("stamp code version: %w", err)
			}
		}
	}
	return tx.Commit(ctx)
}

// ContractCodeEpochs returns contract's code history, oldest first.
func (s *Store) ContractCodeEpochs(ctx context.Context, contract string) ([]CodeEpoch, error) {
	defer measureQuery("contract_code_epochs")()
	rows, err := s.pool.Query(ctx, `
		SELECT contract, starts_after, wasm_hash, version, source, ledger, observed_at, probed_at
		FROM contract_code_epochs WHERE contract = $1 ORDER BY starts_after`, contract)
	if err != nil {
		return nil, fmt.Errorf("query code epochs: %w", err)
	}
	defer rows.Close()
	var out []CodeEpoch
	for rows.Next() {
		var e CodeEpoch
		var version *int64
		var ledger int64
		if err := rows.Scan(&e.Contract, &e.StartsAfter, &e.WasmHash, &version, &e.Source, &ledger, &e.ObservedAt, &e.ProbedAt); err != nil {
			return nil, fmt.Errorf("scan code epoch: %w", err)
		}
		if version != nil {
			v := uint32(*version)
			e.Version = &v
		}
		e.Ledger = uint32(ledger)
		e.ObservedAt = e.ObservedAt.UTC()
		if e.ProbedAt != nil {
			t := e.ProbedAt.UTC()
			e.ProbedAt = &t
		}
		out = append(out, e)
	}
	return out, rows.Err()
}
