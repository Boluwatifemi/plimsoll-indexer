package store

import (
	"context"
	"errors"
	"fmt"
	"math/big"
	"testing"
	"time"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/soroban"
)

const (
	extReporter = "GBIE3ANCRVCBWETUZXWYKRMP27LQVJHX757XXAQUT3LYHVTNFPPPXEY4"
	extHotA     = "GAAZI4TCR3TY5OJHCTJC2A4QSY6CJWJH5IAJTGKIN2ER7LBNVKOCCWN7"
	extHotB     = "GDQNY3PBOJOKYZSRMK2S7LHHGWZIUISD4QORETLMXEWXBI7KFZZMKTL3"
)

// extMeta builds the metadata of an event at ledger, the n-th event in it.
// Ids are zero-padded like RPC's, so they sort in chain order as strings.
func extMeta(ledger uint32, n int) soroban.Meta {
	return soroban.Meta{
		ID:       fmt.Sprintf("%019d-%010d", uint64(ledger)<<32, n),
		Ledger:   ledger,
		ClosedAt: time.Date(2026, 12, 1, 0, 0, int(ledger), 0, time.UTC),
		TxHash:   fmt.Sprintf("tx%d", ledger),
		Contract: "CCHPT4TEJDPZQDSUVW3NP6A35ROGV4WEFZKT45SKWYCFZSUB7R5HIM7S",
	}
}

// applyExt applies events one transaction at a time and returns how many
// rows each one wrote.
func applyExt(t *testing.T, s *Store, events ...any) []int64 {
	t.Helper()
	ctx := context.Background()
	out := make([]int64, 0, len(events))
	for _, ev := range events {
		tx, err := s.pool.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		tag, handled, err := applyRegistryEvent(ctx, tx, ev)
		if err != nil || !handled {
			_ = tx.Rollback(ctx)
			t.Fatalf("apply %T: handled=%v err=%v", ev, handled, err)
		}
		if err := tx.Commit(ctx); err != nil {
			t.Fatal(err)
		}
		out = append(out, tag.RowsAffected())
	}
	return out
}

func TestApplyRegistryEventIgnoresOtherEvents(t *testing.T) {
	s, _ := openStore(t)
	ctx := context.Background()
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, handled, err := applyRegistryEvent(ctx, tx, soroban.AssetListed{}); handled || err != nil {
		t.Fatalf("handled=%v err=%v", handled, err)
	}
}

func TestDelegationLifecycle(t *testing.T) {
	s, _ := openStore(t)
	ctx := context.Background()

	setA := soroban.DelegateSet{Meta: extMeta(10, 0), Reporter: extReporter, Delegate: extHotA}
	setB := soroban.DelegateSet{Meta: extMeta(20, 0), Reporter: extReporter, Delegate: extHotB}
	revoke := soroban.DelegateRevoked{Meta: extMeta(30, 0), Reporter: extReporter}

	if got := applyExt(t, s, setA); got[0] != 1 {
		t.Fatalf("first set wrote %d rows", got[0])
	}
	d, err := s.ReporterDelegation(ctx, extReporter, 10)
	if err != nil {
		t.Fatal(err)
	}
	if d.Delegate == nil || d.Delegate.Delegate != extHotA || !d.Delegate.Active {
		t.Fatalf("current delegate = %+v", d.Delegate)
	}
	if d.Delegate.SetLedger != 10 || d.Delegate.SetAt.Location() != time.UTC {
		t.Errorf("set fields = %+v", d.Delegate)
	}
	delegators, err := s.ReporterDelegation(ctx, extHotA, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(delegators.Delegators) != 1 || delegators.Delegators[0].Reporter != extReporter {
		t.Fatalf("delegators of hot wallet A = %+v", delegators.Delegators)
	}

	// Setting another delegate replaces the first.
	applyExt(t, s, setB)
	d, err = s.ReporterDelegation(ctx, extReporter, 10)
	if err != nil {
		t.Fatal(err)
	}
	if d.Delegate == nil || d.Delegate.Delegate != extHotB {
		t.Fatalf("current delegate after replace = %+v", d.Delegate)
	}
	if d.HistoryTotal != 2 || len(d.History) != 2 {
		t.Fatalf("history = %d rows, total %d", len(d.History), d.HistoryTotal)
	}
	old := d.History[1]
	if old.Delegate != extHotA || old.Active || old.EndReason == nil || *old.EndReason != "replaced" ||
		old.EndedLedger == nil || *old.EndedLedger != 20 {
		t.Fatalf("replaced delegation = %+v", old)
	}
	if a, _ := s.ReporterDelegation(ctx, extHotA, 10); len(a.Delegators) != 0 {
		t.Fatalf("hot wallet A still has delegators: %+v", a.Delegators)
	}

	// Revoking ends the active one; the reporter has no delegate left.
	if got := applyExt(t, s, revoke); got[0] != 1 {
		t.Fatalf("revoke ended %d rows", got[0])
	}
	d, err = s.ReporterDelegation(ctx, extReporter, 1)
	if err != nil {
		t.Fatal(err)
	}
	if d.Delegate != nil {
		t.Fatalf("delegate after revoke = %+v", d.Delegate)
	}
	if len(d.History) != 1 || d.HistoryTotal != 2 {
		t.Fatalf("limit 1: %d rows, total %d", len(d.History), d.HistoryTotal)
	}
	if h := d.History[0]; h.Delegate != extHotB || *h.EndReason != "revoked" || *h.EndedLedger != 30 {
		t.Fatalf("revoked delegation = %+v", h)
	}

	// Re-applying every event, as a re-ingested page or a replay does,
	// changes nothing: no duplicate rows, and the old revoke cannot end a
	// delegation set after it.
	setC := soroban.DelegateSet{Meta: extMeta(40, 0), Reporter: extReporter, Delegate: extHotA}
	applyExt(t, s, setC)
	if got := applyExt(t, s, setA, setB, revoke); got[0] != 0 || got[1] != 0 || got[2] != 0 {
		t.Fatalf("re-applied events wrote rows: %v", got)
	}
	d, err = s.ReporterDelegation(ctx, extReporter, 10)
	if err != nil {
		t.Fatal(err)
	}
	if d.HistoryTotal != 3 || d.Delegate == nil || d.Delegate.Delegate != extHotA || d.Delegate.SetLedger != 40 {
		t.Fatalf("after replay: total %d, delegate %+v", d.HistoryTotal, d.Delegate)
	}
}

func TestDelegateSetReplayedBeforeNewerStaysEnded(t *testing.T) {
	s, _ := openStore(t)
	ctx := context.Background()
	newer := soroban.DelegateSet{Meta: extMeta(50, 0), Reporter: extReporter, Delegate: extHotB}
	older := soroban.DelegateSet{Meta: extMeta(5, 0), Reporter: extReporter, Delegate: extHotA}
	applyExt(t, s, newer, older)

	d, err := s.ReporterDelegation(ctx, extReporter, 10)
	if err != nil {
		t.Fatal(err)
	}
	if d.Delegate == nil || d.Delegate.Delegate != extHotB {
		t.Fatalf("current delegate = %+v, want the newer one", d.Delegate)
	}
	if len(d.History) != 2 || d.History[1].Active || *d.History[1].EndReason != "replaced" {
		t.Fatalf("older delegation = %+v", d.History)
	}
}

func TestDelegateRevokedNamingAnotherDelegateIsIgnored(t *testing.T) {
	s, _ := openStore(t)
	ctx := context.Background()
	applyExt(t, s, soroban.DelegateSet{Meta: extMeta(10, 0), Reporter: extReporter, Delegate: extHotA})
	got := applyExt(t, s, soroban.DelegateRevoked{Meta: extMeta(11, 0), Reporter: extReporter, Delegate: extHotB})
	if got[0] != 0 {
		t.Fatalf("revoke of a different delegate ended %d rows", got[0])
	}
	d, err := s.ReporterDelegation(ctx, extReporter, 10)
	if err != nil {
		t.Fatal(err)
	}
	if d.Delegate == nil || d.Delegate.Delegate != extHotA {
		t.Fatalf("delegate = %+v", d.Delegate)
	}
}

func TestReporterDelegationUnknownAddress(t *testing.T) {
	s, _ := openStore(t)
	d, err := s.ReporterDelegation(context.Background(), extReporter, 10)
	if err != nil {
		t.Fatal(err)
	}
	if d.Delegate != nil || len(d.History) != 0 || len(d.Delegators) != 0 || d.HistoryTotal != 0 {
		t.Fatalf("%+v", d)
	}
	if d.History == nil || d.Delegators == nil {
		t.Fatal("empty lists must be non-nil so they encode as []")
	}
}

func bond(ledger uint32, kind string, amount, balance int64) soroban.BondChanged {
	return soroban.BondChanged{
		Meta: extMeta(ledger, 0), Reporter: extReporter, Kind: kind,
		Amount: big.NewInt(amount), BalanceAfter: big.NewInt(balance),
	}
}

func TestCoverageBondDepositsAndForfeitures(t *testing.T) {
	s, _ := openStore(t)
	ctx := context.Background()

	if _, err := s.CoverageBond(ctx, extReporter); !errors.Is(err, ErrNotFound) {
		t.Fatalf("bond before any event: %v", err)
	}
	d1 := bond(10, soroban.BondKindDeposit, 1000, 1000)
	d2 := bond(20, soroban.BondKindDeposit, 500, 1500)
	f1 := bond(30, soroban.BondKindForfeit, 1500, 0)
	applyExt(t, s, d1, d2, f1)

	b, err := s.CoverageBond(ctx, extReporter)
	if err != nil {
		t.Fatal(err)
	}
	if b.Balance.Int64() != 0 || b.TotalDeposited.Int64() != 1500 || b.TotalForfeited.Int64() != 1500 ||
		b.ForfeitCount != 1 || b.UpdatedLedger != 30 || b.UpdatedAt.Location() != time.UTC {
		t.Fatalf("bond = %+v (balance %s deposited %s forfeited %s)", b, b.Balance, b.TotalDeposited, b.TotalForfeited)
	}

	// A re-ingested page and an older event arriving late change neither the
	// totals nor the balance taken from the newest event.
	if got := applyExt(t, s, d1, d2, f1); got[0]+got[1]+got[2] != 0 {
		t.Fatalf("re-applied bond events wrote rows: %v", got)
	}
	late := bond(5, soroban.BondKindDeposit, 7, 7)
	applyExt(t, s, late)
	b, err = s.CoverageBond(ctx, extReporter)
	if err != nil {
		t.Fatal(err)
	}
	if b.Balance.Int64() != 0 || b.TotalDeposited.Int64() != 1507 || b.UpdatedLedger != 30 {
		t.Fatalf("after late event: balance %s deposited %s ledger %d", b.Balance, b.TotalDeposited, b.UpdatedLedger)
	}
}

func TestCoverageBondKeepsI128Precision(t *testing.T) {
	s, _ := openStore(t)
	huge, _ := new(big.Int).SetString("170141183460469231731687303715884105727", 10) // i128 max
	ev := soroban.BondChanged{Meta: extMeta(10, 0), Reporter: extReporter, Kind: soroban.BondKindDeposit,
		Amount: huge, BalanceAfter: huge}
	applyExt(t, s, ev)
	b, err := s.CoverageBond(context.Background(), extReporter)
	if err != nil {
		t.Fatal(err)
	}
	if b.Balance.Cmp(huge) != 0 || b.TotalDeposited.Cmp(huge) != 0 {
		t.Fatalf("balance %s deposited %s", b.Balance, b.TotalDeposited)
	}
}

func TestBannedReporters(t *testing.T) {
	s, _ := openStore(t)
	ctx := context.Background()

	list, total, err := s.BannedReporters(ctx, 10, 0)
	if err != nil {
		t.Fatal(err)
	}
	if total != 0 || list == nil || len(list) != 0 {
		t.Fatalf("empty table: %v, %d", list, total)
	}

	base := time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC)
	for i, addr := range []string{extReporter, extHotA, extHotB} {
		if _, err := s.pool.Exec(ctx, `
			INSERT INTO reporter_bans (address, reason, banned_ledger, banned_at, event_id, tx_hash)
			VALUES ($1, $2, $3, $4, $5, $6)`,
			addr, fmt.Sprintf("reason %d", i), 100+i, base.Add(time.Duration(i)*time.Hour),
			fmt.Sprintf("ev%d", i), fmt.Sprintf("tx%d", i)); err != nil {
			t.Fatal(err)
		}
	}
	list, total, err = s.BannedReporters(ctx, 2, 0)
	if err != nil {
		t.Fatal(err)
	}
	if total != 3 || len(list) != 2 || list[0].Address != extHotB || list[1].Address != extHotA {
		t.Fatalf("first page: %+v, total %d", list, total)
	}
	if list[0].BannedLedger != 102 || list[0].Reason != "reason 2" || list[0].BannedAt.Location() != time.UTC {
		t.Fatalf("row = %+v", list[0])
	}
	list, _, err = s.BannedReporters(ctx, 2, 2)
	if err != nil {
		t.Fatal(err)
	}
	if len(list) != 1 || list[0].Address != extReporter {
		t.Fatalf("second page: %+v", list)
	}
}
