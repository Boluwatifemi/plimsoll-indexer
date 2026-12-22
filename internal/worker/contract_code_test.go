package worker

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/soroban"
)

type fakeCode struct {
	code  map[string]soroban.ContractCode
	fail  map[string]error
	calls []string
}

func (f *fakeCode) ContractCode(_ context.Context, id string) (soroban.ContractCode, error) {
	f.calls = append(f.calls, id)
	if err := f.fail[id]; err != nil {
		return soroban.ContractCode{}, err
	}
	return f.code[id], nil
}

type fakeCodeStore struct {
	need     map[string]bool
	recorded map[string]soroban.ContractCode
}

func (f *fakeCodeStore) ContractCodeNeedsRead(_ context.Context, id string) (bool, error) {
	return f.need[id], nil
}

func (f *fakeCodeStore) RecordContractCode(_ context.Context, id string, code soroban.ContractCode) error {
	f.recorded[id] = code
	f.need[id] = false
	return nil
}

// Only contracts that need it are read, a failure for one does not stop the
// other, and a second run makes no calls at all (#283).
func TestContractCodeReadsOnlyWhatItNeeds(t *testing.T) {
	v := uint32(4)
	code := &fakeCode{
		code: map[string]soroban.ContractCode{"CLEDGER": {WasmHash: "aa", Version: &v, Ledger: 9}},
		fail: map[string]error{"CREGISTRY": errors.New("rpc down")},
	}
	st := &fakeCodeStore{need: map[string]bool{"CLEDGER": true, "CREGISTRY": true, "CDONE": false},
		recorded: map[string]soroban.ContractCode{}}
	w := &ContractCode{Code: code, Store: st, ContractIDs: []string{"CLEDGER", "CREGISTRY", "CDONE", ""},
		Log: slog.New(slog.NewTextHandler(io.Discard, nil))}

	if err := w.Run(context.Background()); err == nil {
		t.Fatal("a failed read was not reported")
	}
	if got := st.recorded["CLEDGER"]; got.WasmHash != "aa" || *got.Version != 4 {
		t.Fatalf("recorded = %+v", st.recorded)
	}
	if _, ok := st.recorded["CREGISTRY"]; ok {
		t.Fatal("a failed read recorded something")
	}
	if len(code.calls) != 2 {
		t.Fatalf("calls = %v, want the two contracts that needed a read", code.calls)
	}

	code.fail = nil
	code.code["CREGISTRY"] = soroban.ContractCode{WasmHash: "bb"}
	code.calls = nil
	if err := w.Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := w.Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(code.calls) != 1 || code.calls[0] != "CREGISTRY" {
		t.Fatalf("later runs called %v, want only the one still needed, once", code.calls)
	}
}
