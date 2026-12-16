package api

import (
	"context"
	"net/http"
	"strconv"

	"github.com/stellar/go-stellar-sdk/strkey"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/store"
)

// Banned reporters and reporter delegation.
//
// The store capabilities these endpoints and those in matviews.go need are
// optional interfaces rather than part of Reader: *store.Store implements all
// of them, and a Reader that does not (a test fake, say) answers 501 instead
// of failing to compile.

type bannedReporterReader interface {
	BannedReporters(ctx context.Context, limit, offset int) ([]store.BannedReporter, int64, error)
}

type delegationReader interface {
	ReporterDelegation(ctx context.Context, address string, historyLimit int) (store.ReporterDelegation, error)
}

const (
	codeNotImplemented = "not_implemented"
	codeInvalidAddress = "invalid_address"
)

func (s *Server) notImplemented(w http.ResponseWriter) {
	writeError(w, http.StatusNotImplemented, codeNotImplemented, "this endpoint is not supported by the configured store")
}

// bannedReporters lists permanently banned reporter addresses, newest ban
// first. X-Total-Count carries the number of banned addresses.
func (s *Server) bannedReporters(w http.ResponseWriter, r *http.Request) {
	reader, ok := s.Store.(bannedReporterReader)
	if !ok {
		s.notImplemented(w)
		return
	}
	limit, ok := parseLimit(w, r)
	if !ok {
		return
	}
	offset, ok := parseOffset(w, r)
	if !ok {
		return
	}
	list, total, err := reader.BannedReporters(r.Context(), limit, offset)
	if err != nil {
		s.fail(w, err)
		return
	}
	if list == nil {
		list = []store.BannedReporter{}
	}
	body := map[string]any{"banned_reporters": list}
	if next := offset + len(list); int64(next) < total {
		body["next_offset"] = next
	}
	w.Header().Set("X-Total-Count", strconv.FormatInt(total, 10))
	writeJSON(w, http.StatusOK, body)
}

// delegationJSON is GET /v1/reporters/{address}/delegation.
type delegationJSON struct {
	Address      string             `json:"address"`
	Delegate     *store.Delegation  `json:"delegate"`
	Delegators   []store.Delegation `json:"delegators"`
	History      []store.Delegation `json:"history"`
	HistoryTotal int64              `json:"history_total"`
}

// reporterDelegation serves both directions of an address's delegation
// relationships: the delegate it appointed, the reporters that appointed it,
// and its own appointment history, newest first, up to ?limit.
func (s *Server) reporterDelegation(w http.ResponseWriter, r *http.Request) {
	reader, ok := s.Store.(delegationReader)
	if !ok {
		s.notImplemented(w)
		return
	}
	address := r.PathValue("address")
	if !strkey.IsValidEd25519PublicKey(address) && !strkey.IsValidContractAddress(address) {
		writeErrorDetails(w, http.StatusBadRequest, codeInvalidAddress,
			"address must be a Stellar account or contract strkey", map[string]any{"parameter": "address", "value": address})
		return
	}
	limit, ok := parseLimit(w, r)
	if !ok {
		return
	}
	d, err := reader.ReporterDelegation(r.Context(), address, limit)
	if err != nil {
		s.fail(w, err)
		return
	}
	out := delegationJSON{
		Address:      address,
		Delegate:     d.Delegate,
		Delegators:   d.Delegators,
		History:      d.History,
		HistoryTotal: d.HistoryTotal,
	}
	if out.Delegators == nil {
		out.Delegators = []store.Delegation{}
	}
	if out.History == nil {
		out.History = []store.Delegation{}
	}
	writeJSON(w, http.StatusOK, out)
}
