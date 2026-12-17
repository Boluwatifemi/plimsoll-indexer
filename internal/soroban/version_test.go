package soroban

import (
	"math/big"
	"testing"

	protocol "github.com/stellar/go-stellar-sdk/protocols/rpc"
	"github.com/stellar/go-stellar-sdk/xdr"
)

func versionedRevocation(t *testing.T, data xdr.ScVal) protocol.EventInfo {
	t.Helper()
	encode := func(v xdr.ScVal) string {
		s, err := xdr.MarshalBase64(v)
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	name := xdr.ScSymbol(EventReporterRevoked)
	reporter, err := AddressVal("GDACI55IMI5DDZWMZ2EAXWK57AV75VE4626YYBAHQJYDV7QFPNNFK6HJ")
	if err != nil {
		t.Fatal(err)
	}
	return protocol.EventInfo{
		ID:       "0023421401557905408-0000000000",
		Ledger:   5453220,
		TopicXDR: []string{encode(xdr.ScVal{Type: xdr.ScValTypeScvSymbol, Sym: &name}), encode(reporter)},
		ValueXDR: encode(data),
	}
}

func dataMap(entries ...xdr.ScMapEntry) xdr.ScVal {
	m := xdr.ScMap(entries)
	p := &m
	return xdr.ScVal{Type: xdr.ScValTypeScvMap, Map: &p}
}

func versionEntry(v xdr.ScVal) xdr.ScMapEntry {
	key := xdr.ScSymbol(FieldProtocolVersion)
	return xdr.ScMapEntry{Key: xdr.ScVal{Type: xdr.ScValTypeScvSymbol, Sym: &key}, Val: v}
}

func scString(s string) xdr.ScVal {
	v := xdr.ScString(s)
	return xdr.ScVal{Type: xdr.ScValTypeScvString, Str: &v}
}

// A version that is missing or unusable reads as unknown. It must never fail
// the event: ingestion would stop at that ledger.
func TestProtocolVersionIsOptional(t *testing.T) {
	for name, tc := range map[string]struct {
		data xdr.ScVal
		want string
	}{
		"release":           {dataMap(versionEntry(scString("1.2.0"))), "1.2.0"},
		"pre-release":       {dataMap(versionEntry(scString("2.0.0-rc.1+build.5"))), "2.0.0-rc.1+build.5"},
		"absent":            {dataMap(), ""},
		"no data map":       {xdr.ScVal{Type: xdr.ScValTypeScvVoid}, ""},
		"two parts":         {dataMap(versionEntry(scString("1.2"))), ""},
		"leading zero":      {dataMap(versionEntry(scString("1.02.0"))), ""},
		"v prefix":          {dataMap(versionEntry(scString("v1.2.0"))), ""},
		"trailing new line": {dataMap(versionEntry(scString("1.2.0\n"))), ""},
		"not a string":      {dataMap(versionEntry(U32Val(1))), ""},
	} {
		t.Run(name, func(t *testing.T) {
			info := versionedRevocation(t, tc.data)
			ev, err := Decode(info)
			if err != nil {
				t.Fatalf("the version failed the event: %v", err)
			}
			raw := NewRawEvent(info)
			for source, got := range map[string]*string{
				"decoded": ev.(ReporterRevoked).ProtocolVersion,
				"raw":     raw.ProtocolVersion,
			} {
				if tc.want == "" && got != nil {
					t.Errorf("%s version = %q, want unknown", source, *got)
				}
				if tc.want != "" && (got == nil || *got != tc.want) {
					t.Errorf("%s version = %v, want %q", source, got, tc.want)
				}
			}
			if raw.ValueXDR != info.ValueXDR {
				t.Error("raw event does not keep the data as received")
			}
		})
	}
}

func TestDecodeStakeChanged(t *testing.T) {
	info := versionedRevocation(t, xdr.ScVal{Type: xdr.ScValTypeScvVoid})
	name := xdr.ScSymbol(EventStakeChanged)
	topic, err := xdr.MarshalBase64(xdr.ScVal{Type: xdr.ScValTypeScvSymbol, Sym: &name})
	if err != nil {
		t.Fatal(err)
	}
	entry := func(field string, n int64) xdr.ScMapEntry {
		v, err := I128Val(big.NewInt(n))
		if err != nil {
			t.Fatal(err)
		}
		key := xdr.ScSymbol(field)
		return xdr.ScMapEntry{Key: xdr.ScVal{Type: xdr.ScValTypeScvSymbol, Sym: &key}, Val: v}
	}
	info.TopicXDR[0] = topic
	if info.ValueXDR, err = xdr.MarshalBase64(dataMap(entry("new_stake", 750), entry("old_stake", 500))); err != nil {
		t.Fatal(err)
	}
	ev, err := Decode(info)
	if err != nil {
		t.Fatal(err)
	}
	got, ok := ev.(StakeChanged)
	if !ok || got.OldStake.Int64() != 500 || got.NewStake.Int64() != 750 ||
		got.Reporter != "GDACI55IMI5DDZWMZ2EAXWK57AV75VE4626YYBAHQJYDV7QFPNNFK6HJ" {
		t.Fatalf("decoded %+v", ev)
	}
}
