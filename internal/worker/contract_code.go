package worker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/soroban"
)

// codeReader reads which code a contract runs. *soroban.CodeReader satisfies it.
type codeReader interface {
	ContractCode(ctx context.Context, contractID string) (soroban.ContractCode, error)
}

// codeStore is the storage ContractCode needs.
type codeStore interface {
	ContractCodeNeedsRead(ctx context.Context, contract string) (bool, error)
	RecordContractCode(ctx context.Context, contract string, code soroban.ContractCode) error
}

// ContractCode keeps the indexer's record of which code each Plimsoll contract
// runs (#283), so every stored event can carry the version that emitted it.
//
// Upgrades arrive as upgrade_executed events, which open a code epoch during
// ingestion. What an event cannot tell the indexer is the code a contract ran
// before the first upgrade it saw, and a contract's version() number. So on
// each run, for a contract with no code history or whose latest epoch has not
// been compared with the chain yet, this reads the live instance and records
// it. Once each epoch has been read, a run makes no RPC calls.
type ContractCode struct {
	Code        codeReader
	Store       codeStore
	ContractIDs []string
	Log         *slog.Logger
}

// Run reads the live code of every contract that needs it. A failure for one
// contract is logged and does not stop the others; the run's error joins them.
func (c *ContractCode) Run(ctx context.Context) error {
	var errs []error
	for _, id := range c.ContractIDs {
		if id == "" {
			continue
		}
		if err := c.one(ctx, id); err != nil {
			c.Log.Warn("could not record contract code", "contract", id, "err", err)
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func (c *ContractCode) one(ctx context.Context, id string) error {
	need, err := c.Store.ContractCodeNeedsRead(ctx, id)
	if err != nil {
		return err
	}
	if !need {
		return nil
	}
	code, err := c.Code.ContractCode(ctx, id)
	if err != nil {
		return fmt.Errorf("read code of %s: %w", id, err)
	}
	if err := c.Store.RecordContractCode(ctx, id, code); err != nil {
		return err
	}
	version := "none"
	if code.Version != nil {
		version = fmt.Sprint(*code.Version)
	}
	c.Log.Info("recorded contract code", "contract", id, "wasm_hash", code.WasmHash,
		"version", version, "ledger", code.Ledger)
	return nil
}
