package store

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/coverage"
	"github.com/plimsoll-protocol/plimsoll-indexer/internal/soroban"
)

func TestStakeLocksFollowDisputes(t *testing.T) {
	s, _ := openStore(t)
	ctx := context.Background()
	at := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	asOf := at.Add(-time.Hour)
	set := func(addr string) soroban.ReporterSet {
		return soroban.ReporterSet{Meta: soroban.Meta{ID: "set-" + addr, Ledger: 1, ClosedAt: at}, Reporter: addr, Role: coverage.RoleAuditor, Name: addr}
	}
	report := func(id, addr string, tier uint32, asOf time.Time) soroban.ReservePosted {
		r := reportAt(t, id, testSAC, tier, 1000, asOf, 10)
		r.Reporter = addr
		return r
	}
	dispute := func(id string, ledger uint32, asOf time.Time, hold uint32) soroban.ReportDisputed {
		return soroban.ReportDisputed{Meta: soroban.Meta{ID: id, Ledger: ledger, ClosedAt: at, TxHash: "tx-" + id},
			SAC: testSAC, AsOf: asOf, Disputer: "GWATCH", HoldUntilLedger: hold}
	}
	resolve := func(id string, ledger uint32) soroban.DisputeResolved {
		return soroban.DisputeResolved{Meta: soroban.Meta{ID: id, Ledger: ledger, ClosedAt: at}, SAC: testSAC, AsOf: asOf}
	}
	locks := func(addr string, ledger uint32, want ...uint32) []StakeLock {
		t.Helper()
		got, err := s.StakeLocks(ctx, addr, ledger)
		if err != nil {
			t.Fatal(err)
		}
		if len(got) != len(want) {
			t.Fatalf("%s at %d: locks = %+v, want holds %v", addr, ledger, got, want)
		}
		for i := range want {
			if got[i].HoldUntilLedger != want[i] {
				t.Fatalf("%s at %d: lock %d = %+v, want hold %d", addr, ledger, i, got[i], want[i])
			}
		}
		return got
	}

	first := dispute("0000000020-1", 20, asOf, 100)
	applyForTest(t, s, listed(t, testSAC, "PUSD", 1, at), set("GAUD"), set("GTRANS"), set("GOTHER"),
		report("r1", "GAUD", coverage.TierAuditorSigned, asOf),
		report("r2", "GTRANS", coverage.TierTranscribed, asOf),
		report("r3", "GAUD", coverage.TierAuditorSigned, at),
		report("r4", "GOTHER", coverage.TierTranscribed, at.Add(time.Hour)),
		first, dispute("0000000021-1", 21, at, 150))

	// Longest hold first; both reporters of the disputed as_of are held.
	got := locks("GAUD", 50, 150, 100)
	if got[1].Disputer != "GWATCH" || got[1].SAC != testSAC || !got[1].ReportAsOf.Equal(asOf) || got[1].TxHash != "tx-0000000020-1" {
		t.Errorf("lock = %+v", got[1])
	}
	locks("GTRANS", 50, 100)
	locks("GOTHER", 50)
	// The hold ends at hold_until_ledger itself.
	locks("GTRANS", 99, 100)
	locks("GTRANS", 100)

	if _, err := s.StakeLocks(ctx, "GNOBODY", 50); !errors.Is(err, ErrNotFound) {
		t.Errorf("unknown reporter: err = %v, want ErrNotFound", err)
	}

	// The disputes endpoint reads the same rows and names the stronger signer.
	list, err := s.Disputes(ctx, testSAC, "open", 10, 0)
	if err != nil || len(list) != 2 || list[0].Reporter != "GAUD" || list[1].Reporter != "GAUD" {
		t.Fatalf("disputes = %+v, %v", list, err)
	}

	// Resolved, disputed again, then the whole history replayed: the second
	// dispute stays open and the first stays resolved.
	done, again := resolve("0000000030-1", 30), dispute("0000000040-1", 40, asOf, 200)
	applyForTest(t, s, done)
	locks("GTRANS", 50)
	applyForTest(t, s, again)
	applyForTest(t, s, first, done, again)
	locks("GTRANS", 50, 200)
}

// A dispute whose report was lost to an ingestion gap is still stored, and
// holds the reporter once the report is recovered.
func TestStakeLockWithLateReport(t *testing.T) {
	s, _ := openStore(t)
	at := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	applyForTest(t, s, listed(t, testSAC, "PUSD", 1, at),
		soroban.ReportDisputed{Meta: soroban.Meta{ID: "d", Ledger: 20, ClosedAt: at}, SAC: testSAC, AsOf: at, Disputer: "GWATCH", HoldUntilLedger: 90})
	applyForTest(t, s, reportAt(t, "r", testSAC, coverage.TierTranscribed, 1000, at, 10))
	got, err := s.StakeLocks(context.Background(), "GREPORTER", 50)
	if err != nil || len(got) != 1 {
		t.Fatalf("locks = %+v, %v; want the dispute", got, err)
	}
}
