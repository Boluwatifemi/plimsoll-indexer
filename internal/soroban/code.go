package soroban

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"

	protocol "github.com/stellar/go-stellar-sdk/protocols/rpc"
	"github.com/stellar/go-stellar-sdk/xdr"
)

// LedgerEntryGetter is the RPC call that reads ledger entries directly.
// *rpcclient.Client satisfies it.
type LedgerEntryGetter interface {
	GetLedgerEntries(ctx context.Context, req protocol.GetLedgerEntriesRequest) (protocol.GetLedgerEntriesResponse, error)
}

// CodeRPC is what CodeReader needs: the instance entry, and a simulation of
// the contract's version().
type CodeRPC interface {
	Simulator
	LedgerEntryGetter
}

// ContractCode is the code a contract runs at Ledger (#283).
type ContractCode struct {
	// WasmHash is the hex sha256 of the installed wasm.
	WasmHash string
	// Version is what the contract's version() returns, nil when it does not
	// export one: of the Plimsoll contracts only the coverage ledger does.
	Version *uint32
	// Ledger is the latest ledger RPC had closed when the instance was read.
	Ledger uint32
}

// ErrNotWasm is returned for a contract whose executable is not uploaded
// wasm, such as a Stellar Asset Contract.
var ErrNotWasm = errors.New("contract executable is not wasm")

// CodeReader reads which code a contract runs from its instance entry.
type CodeReader struct {
	RPC CodeRPC
}

// ContractCode reads contractID's instance entry for its wasm hash, then
// calls version() by simulation. A contract that does not export version()
// is not an error; its Version is nil.
func (c *CodeReader) ContractCode(ctx context.Context, contractID string) (ContractCode, error) {
	var out ContractCode
	addr, err := ScAddress(contractID)
	if err != nil {
		return out, fmt.Errorf("contract id: %w", err)
	}
	key := xdr.LedgerKey{
		Type: xdr.LedgerEntryTypeContractData,
		ContractData: &xdr.LedgerKeyContractData{
			Contract:   addr,
			Key:        xdr.ScVal{Type: xdr.ScValTypeScvLedgerKeyContractInstance},
			Durability: xdr.ContractDataDurabilityPersistent,
		},
	}
	keyXDR, err := xdr.MarshalBase64(key)
	if err != nil {
		return out, fmt.Errorf("encode instance key: %w", err)
	}
	resp, err := c.RPC.GetLedgerEntries(ctx, protocol.GetLedgerEntriesRequest{Keys: []string{keyXDR}})
	if err != nil {
		return out, fmt.Errorf("get instance of %s: %w", contractID, err)
	}
	if len(resp.Entries) != 1 {
		return out, fmt.Errorf("get instance of %s: %d entries, want 1", contractID, len(resp.Entries))
	}
	var data xdr.LedgerEntryData
	if err := xdr.SafeUnmarshalBase64(resp.Entries[0].DataXDR, &data); err != nil {
		return out, fmt.Errorf("decode instance of %s: %w", contractID, err)
	}
	if data.ContractData == nil || data.ContractData.Val.Instance == nil {
		return out, fmt.Errorf("instance of %s: not a contract instance", contractID)
	}
	exec := data.ContractData.Val.Instance.Executable
	if exec.Type != xdr.ContractExecutableTypeContractExecutableWasm || exec.WasmHash == nil {
		return out, fmt.Errorf("instance of %s: %w", contractID, ErrNotWasm)
	}
	out.WasmHash = hex.EncodeToString(exec.WasmHash[:])
	out.Ledger = resp.LatestLedger

	v, err := simulateRead(ctx, c.RPC, placeholderSource, contractID, "version", nil)
	switch {
	case IsMissingFunction(err):
		return out, nil
	case err != nil:
		return out, fmt.Errorf("version of %s: %w", contractID, err)
	}
	version, err := AsU32(v)
	if err != nil {
		return out, fmt.Errorf("version of %s: %w", contractID, err)
	}
	out.Version = &version
	return out, nil
}
