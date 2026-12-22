package api

import (
	"context"
	"errors"
	"net/http"

	"github.com/stellar/go-stellar-sdk/strkey"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/store"
)

const (
	codeInvalidReporterAddress = "invalid_address"
	codeReporterNotFound       = "reporter_not_found"
	codeUnsupportedByStore     = "not_implemented"
)

// stakeLockReader is optional on Reader: a store without it answers 501.
type stakeLockReader interface {
	StakeLocks(ctx context.Context, reporter string, ledger uint32) ([]store.StakeLock, error)
}

type stakeLockJSON struct {
	Address string `json:"address"`
	Locked  bool   `json:"locked"`
	// UnlockLedger is null when the stake is not locked.
	UnlockLedger *uint32           `json:"unlock_ledger"`
	AsOfLedger   uint32            `json:"as_of_ledger"`
	Disputes     []store.StakeLock `json:"disputes"`
}

// stakeLock reports whether open disputes hold a reporter's stake, and the
// first ledger at which none of the current ones does.
func (s *Server) stakeLock(w http.ResponseWriter, r *http.Request) {
	reader, ok := s.Store.(stakeLockReader)
	if !ok {
		writeError(w, http.StatusNotImplemented, codeUnsupportedByStore, "stake locks are not supported by the configured store")
		return
	}
	address := r.PathValue("address")
	if !strkey.IsValidEd25519PublicKey(address) && !strkey.IsValidContractAddress(address) {
		writeError(w, http.StatusBadRequest, codeInvalidReporterAddress, "address must be an account or contract strkey")
		return
	}
	ledger, err := s.coverageLedgerScanned(r.Context())
	if err != nil {
		s.fail(w, err)
		return
	}
	locks, err := reader.StakeLocks(r.Context(), address, ledger)
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, codeReporterNotFound, "reporter not found")
		return
	}
	if err != nil {
		s.fail(w, err)
		return
	}
	out := stakeLockJSON{Address: address, AsOfLedger: ledger, Disputes: []store.StakeLock{}}
	if len(locks) > 0 {
		out.Locked = true
		out.UnlockLedger = &locks[0].HoldUntilLedger
		out.Disputes = locks
	}
	writeJSON(w, http.StatusOK, out)
}

// coverageLedgerScanned is the ledger up to which the coverage ledger's events
// are indexed. It is 0 before the first page, when every open dispute counts.
func (s *Server) coverageLedgerScanned(ctx context.Context) (uint32, error) {
	if id := s.Network.CoverageLedgerID; id != "" {
		p, err := s.Store.Progress(ctx, store.ContractIngestCursorName(id))
		if err != nil {
			return 0, err
		}
		if p.ScannedLedger > 0 {
			return p.ScannedLedger, nil
		}
	}
	p, err := s.Store.Progress(ctx, store.LegacyIngestCursorName)
	return p.ScannedLedger, err
}
