package api

import (
	"net/http"
	"time"

	"github.com/stellar/go-stellar-sdk/strkey"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/store"
)

const codeInvalidContract = "invalid_contract"

type timeLockedActionJSON struct {
	Contract     string  `json:"contract"`
	ContractName *string `json:"contract_name"`
	Action       string  `json:"action"`
	WasmHash     string  `json:"wasm_hash"`
	Status       string  `json:"status"`
	// ExecutableAtLedger is the first ledger the action may run in.
	ExecutableAtLedger uint32 `json:"executable_at_ledger"`
	// Ready and LedgersRemaining are against the latest ledger the indexer
	// has scanned; only a pending action has them.
	Ready            *bool   `json:"ready"`
	LedgersRemaining *uint32 `json:"ledgers_remaining"`
	ProposedLedger   uint32  `json:"proposed_ledger"`
	ProposedAt       string  `json:"proposed_at"`
	ProposedTxHash   string  `json:"proposed_tx_hash"`
	ResolvedLedger   *uint32 `json:"resolved_ledger"`
	ResolvedAt       *string `json:"resolved_at"`
	ResolvedTxHash   *string `json:"resolved_tx_hash"`
}

type timeLockedActionsJSON struct {
	Status       string                 `json:"status"`
	LatestLedger uint32                 `json:"latest_ledger"`
	Actions      []timeLockedActionJSON `json:"actions"`
}

type governanceVoteJSON struct {
	ID                 string  `json:"id"`
	Contract           string  `json:"contract"`
	ContractName       *string `json:"contract_name"`
	Action             string  `json:"action"`
	WasmHash           string  `json:"wasm_hash"`
	ProposedLedger     uint32  `json:"proposed_ledger"`
	ProposedAt         string  `json:"proposed_at"`
	ProposedTxHash     string  `json:"proposed_tx_hash"`
	ExecutableAtLedger uint32  `json:"executable_at_ledger"`
	Ready              bool    `json:"ready"`
	LedgersRemaining   uint32  `json:"ledgers_remaining"`
}

type governanceVotesJSON struct {
	LatestLedger uint32               `json:"latest_ledger"`
	Votes        []governanceVoteJSON `json:"votes"`
}

// contractName names the Plimsoll contract at id, nil for any other.
func (s *Server) contractName(id string) *string {
	var name string
	switch id {
	case "":
		return nil
	case s.Network.CoverageLedgerID:
		name = "coverage_ledger"
	case s.Network.ReporterRegistryID:
		name = "reporter_registry"
	default:
		return nil
	}
	return &name
}

// scannedLedger is the latest ledger ingestion has scanned, over every stream.
func (s *Server) scannedLedger(r *http.Request) (uint32, error) {
	p, err := s.Store.Progress(r.Context(), store.LegacyIngestCursorName)
	if err != nil {
		return 0, err
	}
	latest := p.ScannedLedger
	for _, id := range []string{s.Network.CoverageLedgerID, s.Network.ReporterRegistryID} {
		if id == "" {
			continue
		}
		stream, err := s.Store.Progress(r.Context(), store.ContractIngestCursorName(id))
		if err != nil {
			return 0, err
		}
		if stream.ScannedLedger > latest {
			latest = stream.ScannedLedger
		}
	}
	return latest, nil
}

// timeLockedActions lists admin actions that wait out a ledger delay before
// they can run (#285): today, contract upgrades proposed on the coverage
// ledger and the reporter registry. Pending ones by default, so an operator or
// watcher sees what can happen and from which ledger.
func (s *Server) timeLockedActions(w http.ResponseWriter, r *http.Request) {
	status := r.URL.Query().Get("status")
	switch status {
	case "":
		status = store.ActionPending
	case store.ActionPending, store.ActionExecuted, store.ActionCancelled, store.ActionSuperseded, "all":
	default:
		writeErrorDetails(w, http.StatusBadRequest, codeInvalidStatus,
			"status must be pending, executed, cancelled, superseded or all",
			map[string]any{"parameter": "status", "value": status})
		return
	}
	contract := r.URL.Query().Get("contract")
	if contract != "" && !strkey.IsValidContractAddress(contract) {
		writeErrorDetails(w, http.StatusBadRequest, codeInvalidContract,
			"contract must be a contract strkey", map[string]any{"parameter": "contract", "value": contract})
		return
	}
	limit, ok := parseLimit(w, r)
	if !ok {
		return
	}
	filter := status
	if filter == "all" {
		filter = ""
	}
	actions, err := s.Store.TimeLockedActions(r.Context(), filter, contract, limit)
	if err != nil {
		s.fail(w, err)
		return
	}
	latest, err := s.scannedLedger(r)
	if err != nil {
		s.fail(w, err)
		return
	}
	out := timeLockedActionsJSON{Status: status, LatestLedger: latest, Actions: make([]timeLockedActionJSON, 0, len(actions))}
	for _, a := range actions {
		item := timeLockedActionJSON{
			Contract:           a.Contract,
			ContractName:       s.contractName(a.Contract),
			Action:             a.Action,
			WasmHash:           a.WasmHash,
			Status:             a.Status,
			ExecutableAtLedger: a.ExecutableAtLedger,
			ProposedLedger:     a.ProposedLedger,
			ProposedAt:         a.ProposedAt.UTC().Format(time.RFC3339),
			ProposedTxHash:     a.ProposedTxHash,
			ResolvedLedger:     a.ResolvedLedger,
			ResolvedTxHash:     a.ResolvedTxHash,
		}
		if a.ResolvedAt != nil {
			at := a.ResolvedAt.UTC().Format(time.RFC3339)
			item.ResolvedAt = &at
		}
		if a.Status == store.ActionPending {
			ready := latest >= a.ExecutableAtLedger
			var remaining uint32
			if !ready {
				remaining = a.ExecutableAtLedger - latest
			}
			item.Ready, item.LedgersRemaining = &ready, &remaining
		}
		out.Actions = append(out.Actions, item)
	}
	writeJSON(w, http.StatusOK, out)
}

// governanceVotes lists active upgrade proposals as governance votes. Upgrade
// proposals are the contracts' only time-locked governance actions today.
func (s *Server) governanceVotes(w http.ResponseWriter, r *http.Request) {
	limit, ok := parseLimit(w, r)
	if !ok {
		return
	}
	actions, err := s.Store.TimeLockedActions(r.Context(), store.ActionPending, "", limit)
	if err != nil {
		s.fail(w, err)
		return
	}
	latest, err := s.scannedLedger(r)
	if err != nil {
		s.fail(w, err)
		return
	}
	out := governanceVotesJSON{
		LatestLedger: latest,
		Votes:        make([]governanceVoteJSON, 0, len(actions)),
	}
	for _, a := range actions {
		ready := latest >= a.ExecutableAtLedger
		var remaining uint32
		if !ready {
			remaining = a.ExecutableAtLedger - latest
		}
		out.Votes = append(out.Votes, governanceVoteJSON{
			ID:                 a.ProposedEventID,
			Contract:           a.Contract,
			ContractName:       s.contractName(a.Contract),
			Action:             a.Action,
			WasmHash:           a.WasmHash,
			ProposedLedger:     a.ProposedLedger,
			ProposedAt:         a.ProposedAt.UTC().Format(time.RFC3339),
			ProposedTxHash:     a.ProposedTxHash,
			ExecutableAtLedger: a.ExecutableAtLedger,
			Ready:              ready,
			LedgersRemaining:   remaining,
		})
	}
	writeJSON(w, http.StatusOK, out)
}

type codeEpochJSON struct {
	// StartsAfter is the event id the epoch starts after: events with a
	// larger id were emitted by this code, up to the next epoch.
	StartsAfter string  `json:"starts_after"`
	WasmHash    string  `json:"wasm_hash"`
	Version     *uint32 `json:"version"`
	Source      string  `json:"source"`
	Ledger      uint32  `json:"ledger"`
	ObservedAt  string  `json:"observed_at"`
}

type contractVersionsJSON struct {
	Contract     string          `json:"contract"`
	ContractName *string         `json:"contract_name"`
	Current      *codeEpochJSON  `json:"current"`
	Epochs       []codeEpochJSON `json:"epochs"`
}

// contractVersions lists the code a contract has run, as the indexer has seen
// it (#283): one epoch per upgrade, and the live code read from chain. Stored
// events carry the code of the epoch they fall in, so a client can tell which
// version wrote an event before relying on its meaning.
func (s *Server) contractVersions(w http.ResponseWriter, r *http.Request) {
	contract := r.PathValue("contract")
	if !strkey.IsValidContractAddress(contract) {
		writeError(w, http.StatusBadRequest, codeInvalidContract, "contract must be a contract strkey")
		return
	}
	epochs, err := s.Store.ContractCodeEpochs(r.Context(), contract)
	if err != nil {
		s.fail(w, err)
		return
	}
	out := contractVersionsJSON{
		Contract:     contract,
		ContractName: s.contractName(contract),
		Epochs:       make([]codeEpochJSON, 0, len(epochs)),
	}
	for _, e := range epochs {
		out.Epochs = append(out.Epochs, codeEpochJSON{
			StartsAfter: e.StartsAfter,
			WasmHash:    e.WasmHash,
			Version:     e.Version,
			Source:      e.Source,
			Ledger:      e.Ledger,
			ObservedAt:  e.ObservedAt.UTC().Format(time.RFC3339),
		})
	}
	if n := len(out.Epochs); n > 0 {
		current := out.Epochs[n-1]
		out.Current = &current
	}
	writeJSON(w, http.StatusOK, out)
}
