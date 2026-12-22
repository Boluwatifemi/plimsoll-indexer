package soroban

import (
	"math/big"
	"strings"
	"testing"

	"github.com/stellar/go-stellar-sdk/xdr"
)

func ptr[T any](v T) *T { return &v }

func TestReservePostedProofHash(t *testing.T) {
	hash := strings.Repeat("ab", 32)
	short := xdr.ScBytes{1, 2}
	for name, tc := range map[string]struct {
		proof *xdr.ScVal
		want  string
	}{
		"attached":    {ptr(check(t)(BytesN32Val(hash))), hash},
		"unset":       {&xdr.ScVal{Type: xdr.ScValTypeScvVoid}, ""},
		"absent":      {nil, ""},
		"wrong type":  {ptr(u64(7)), ""},
		"wrong width": {&xdr.ScVal{Type: xdr.ScValTypeScvBytes, Bytes: &short}, ""},
	} {
		t.Run(name, func(t *testing.T) {
			fields := []any{
				"amount", check(t)(I128Val(big.NewInt(1000))), "as_of", u64(1_790_000_000),
				"reporter", check(t)(AddressVal(gAddr)), "doc_hash", check(t)(BytesN32Val(hash)), "doc_uri", str("https://acme.example/r.pdf"),
			}
			if tc.proof != nil {
				fields = append(fields, "proof_hash", *tc.proof)
			}
			data := mapVal(fields...)
			got, err := Decode(eventInfo(t, &data, sym("reserve_posted"), check(t)(AddressVal(cAddr)), U32Val(3)))
			if err != nil {
				t.Fatal(err)
			}
			r := got.(ReservePosted)
			if r.Amount.Int64() != 1000 || r.DocURI != "https://acme.example/r.pdf" {
				t.Fatalf("report = %+v", r)
			}
			if (r.ProofHash == nil) != (tc.want == "") || r.ProofHash != nil && *r.ProofHash != tc.want {
				t.Errorf("proof hash = %v, want %q", r.ProofHash, tc.want)
			}
		})
	}
}
