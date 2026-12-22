package soroban

import (
	"context"
	"errors"
	"strings"
	"testing"

	protocol "github.com/stellar/go-stellar-sdk/protocols/rpc"
	"github.com/stellar/go-stellar-sdk/xdr"
)

// codeRPC serves one contract instance entry and answers version().
type codeRPC struct {
	t        *testing.T
	exec     xdr.ContractExecutable
	entries  int
	version  *xdr.ScVal
	simError string
	keys     []string
}

func (f *codeRPC) GetLedgerEntries(_ context.Context, req protocol.GetLedgerEntriesRequest) (protocol.GetLedgerEntriesResponse, error) {
	f.keys = append(f.keys, req.Keys...)
	addr, err := ScAddress(cAddr)
	if err != nil {
		f.t.Fatal(err)
	}
	data := xdr.LedgerEntryData{
		Type: xdr.LedgerEntryTypeContractData,
		ContractData: &xdr.ContractDataEntry{
			Contract:   addr,
			Durability: xdr.ContractDataDurabilityPersistent,
			Key:        xdr.ScVal{Type: xdr.ScValTypeScvLedgerKeyContractInstance},
			Val: xdr.ScVal{
				Type:     xdr.ScValTypeScvContractInstance,
				Instance: &xdr.ScContractInstance{Executable: f.exec},
			},
		},
	}
	b64, err := xdr.MarshalBase64(data)
	if err != nil {
		f.t.Fatal(err)
	}
	resp := protocol.GetLedgerEntriesResponse{LatestLedger: 4_242}
	for i := 0; i < f.entries; i++ {
		resp.Entries = append(resp.Entries, protocol.LedgerEntryResult{DataXDR: b64})
	}
	return resp, nil
}

func (f *codeRPC) SimulateTransaction(context.Context, protocol.SimulateTransactionRequest) (protocol.SimulateTransactionResponse, error) {
	if f.simError != "" {
		return protocol.SimulateTransactionResponse{Error: f.simError}, nil
	}
	ret := b64(f.t, *f.version)
	return protocol.SimulateTransactionResponse{Results: []protocol.SimulateHostFunctionResult{{ReturnValueXDR: &ret}}}, nil
}

// wasmExec is an executable whose wasm hash is 32 bytes of 0x0b.
func wasmExec() xdr.ContractExecutable {
	var h xdr.Hash
	for i := range h {
		h[i] = 0x0b
	}
	return xdr.ContractExecutable{Type: xdr.ContractExecutableTypeContractExecutableWasm, WasmHash: &h}
}

// The live code is the instance's wasm hash, and the version is what
// version() returns; a contract without version() has a nil version (#283).
func TestCodeReaderReadsHashAndVersion(t *testing.T) {
	version := U32Val(3)
	rpc := &codeRPC{t: t, exec: wasmExec(), entries: 1, version: &version}
	code, err := (&CodeReader{RPC: rpc}).ContractCode(context.Background(), cAddr)
	if err != nil {
		t.Fatal(err)
	}
	if code.WasmHash != strings.Repeat("0b", 32) || code.Version == nil || *code.Version != 3 || code.Ledger != 4_242 {
		t.Fatalf("code = %+v", code)
	}
	// The key asked for is the contract's persistent instance entry.
	var key xdr.LedgerKey
	if err := xdr.SafeUnmarshalBase64(rpc.keys[0], &key); err != nil {
		t.Fatal(err)
	}
	if key.ContractData == nil || key.ContractData.Key.Type != xdr.ScValTypeScvLedgerKeyContractInstance ||
		key.ContractData.Durability != xdr.ContractDataDurabilityPersistent {
		t.Fatalf("key = %+v", key)
	}

	rpc.simError = "HostError: Error(WasmVm, MissingValue)"
	code, err = (&CodeReader{RPC: rpc}).ContractCode(context.Background(), cAddr)
	if err != nil || code.Version != nil || code.WasmHash == "" {
		t.Fatalf("without version() = %+v, %v", code, err)
	}
}

func TestCodeReaderRefusesWhatItCannotRead(t *testing.T) {
	ctx := context.Background()
	version := U32Val(1)
	if _, err := (&CodeReader{RPC: &codeRPC{t: t, exec: wasmExec(), entries: 0, version: &version}}).ContractCode(ctx, cAddr); err == nil {
		t.Fatal("a missing instance read as code")
	}
	sac := xdr.ContractExecutable{Type: xdr.ContractExecutableTypeContractExecutableStellarAsset}
	if _, err := (&CodeReader{RPC: &codeRPC{t: t, exec: sac, entries: 1, version: &version}}).ContractCode(ctx, cAddr); !errors.Is(err, ErrNotWasm) {
		t.Fatalf("a Stellar Asset Contract = %v, want ErrNotWasm", err)
	}
	failing := &codeRPC{t: t, exec: wasmExec(), entries: 1, simError: "HostError: Error(Storage, MissingValue)"}
	if _, err := (&CodeReader{RPC: failing}).ContractCode(ctx, cAddr); err == nil {
		t.Fatal("a failing version() read was not reported")
	}
	if _, err := (&CodeReader{RPC: failing}).ContractCode(ctx, "not-a-contract"); err == nil {
		t.Fatal("a bad contract id was accepted")
	}
}
