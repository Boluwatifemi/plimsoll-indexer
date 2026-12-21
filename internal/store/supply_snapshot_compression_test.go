package store

import (
	"context"
	"fmt"
	"math/big"
	"testing"
	"testing/fstest"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/soroban"
)

func TestSupplyHistoryReconstructsDeltasAndOutOfOrderInsertions(t *testing.T) {
	ctx := context.Background()
	s, url := openStore(t)
	events := []soroban.SupplyPosted{
		compressedSupplyEvent("snapshot-1", 1, 100, 1),
		compressedSupplyEvent("snapshot-3", 3, 80, 3),
		compressedSupplyEvent("snapshot-2", 2, 90, 2),
	}
	if err := s.ApplyEvents(ctx, "compression", "", 3, nil, asAny(events)); err != nil {
		t.Fatal(err)
	}

	got, err := s.SupplyHistory(ctx, "asset", 10)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"80", "90", "100"}
	if len(got) != len(want) {
		t.Fatalf("history length = %d, want %d", len(got), len(want))
	}
	for i := range want {
		if got[i].Amount.String() != want[i] {
			t.Errorf("history[%d] = %s, want %s", i, got[i].Amount, want[i])
		}
	}

	conn, err := pgx.Connect(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(ctx)
	var fullAmountRows int
	if err := conn.QueryRow(ctx, `SELECT count(*) FROM supply_snapshots WHERE amount IS NOT NULL`).Scan(&fullAmountRows); err != nil {
		t.Fatal(err)
	}
	if fullAmountRows != 0 {
		t.Fatalf("%d rows retain full amounts, want all snapshot amounts stored as deltas", fullAmountRows)
	}
	var delta string
	if err := conn.QueryRow(ctx, `SELECT amount_delta::text FROM supply_snapshots WHERE event_id = 'snapshot-2'`).Scan(&delta); err != nil {
		t.Fatal(err)
	}
	if delta != "-10" {
		t.Fatalf("out-of-order snapshot delta = %s, want -10", delta)
	}
}

func TestSupplySnapshotCheckpointsBoundDeltaChains(t *testing.T) {
	ctx := context.Background()
	s, url := openStore(t)
	events := make([]soroban.SupplyPosted, supplySnapshotCheckpointInterval+1)
	for i := range events {
		ledger := uint32(i + 1)
		events[i] = compressedSupplyEvent(snapshotEventID(i+1), ledger, int64(1000+i), ledger)
	}
	if err := s.ApplyEvents(ctx, "compression", "", uint32(len(events)), nil, asAny(events)); err != nil {
		t.Fatal(err)
	}

	conn, err := pgx.Connect(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(ctx)
	rows, err := conn.Query(ctx, `
		SELECT event_id, is_checkpoint
		FROM supply_snapshots
		WHERE event_id IN ('snapshot-001', 'snapshot-002', 'snapshot-101')
		ORDER BY event_id`)
	if err != nil {
		t.Fatal(err)
	}
	type checkpointRow struct {
		id         string
		checkpoint bool
	}
	var got []checkpointRow
	for rows.Next() {
		var row checkpointRow
		if err := rows.Scan(&row.id, &row.checkpoint); err != nil {
			t.Fatal(err)
		}
		got = append(got, row)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	want := []checkpointRow{{"snapshot-001", true}, {"snapshot-002", false}, {"snapshot-101", true}}
	if len(got) != len(want) {
		t.Fatalf("checkpoint rows = %+v", got)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("checkpoint row %d = %+v, want %+v", i, got[i], want[i])
		}
	}
}

func TestRetentionAndReindexKeepDeltaHistoryReadable(t *testing.T) {
	ctx := context.Background()
	s, _ := openStore(t)
	events := []soroban.SupplyPosted{
		compressedSupplyEvent("retained-1", 1, 100, 1),
		compressedSupplyEvent("retained-2", 2, 90, 2),
		compressedSupplyEvent("retained-3", 3, 80, 3),
	}
	for i := range events {
		events[i].ClosedAt = time.Unix(int64(i+1), 0).UTC()
	}
	if err := s.ApplyEvents(ctx, "compression", "", 3, nil, asAny(events)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Prune(ctx, time.Unix(2, 0).UTC()); err != nil {
		t.Fatal(err)
	}
	history, err := s.SupplyHistory(ctx, "asset", 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(history) != 2 || history[0].Amount.String() != "80" || history[1].Amount.String() != "90" {
		t.Fatalf("pruned history = %+v", history)
	}

	outOfOrder := compressedSupplyEvent("reindex-middle", 2, 85, 5)
	if err := s.ApplyEvents(ctx, "compression", "", 5, nil, []any{outOfOrder}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.DeleteEventsFromLedger(ctx, 5); err != nil {
		t.Fatal(err)
	}
	history, err = s.SupplyHistory(ctx, "asset", 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(history) != 2 || history[0].Amount.String() != "80" || history[1].Amount.String() != "90" {
		t.Fatalf("reindexed history = %+v", history)
	}
}

func TestMigrationCompressesExistingSnapshots(t *testing.T) {
	ctx := context.Background()
	url := newDatabase(t)
	pool, err := migrationPool(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()

	beforeCompression := testMigrationsBefore(t, 19)
	if err := migrate(ctx, pool, beforeCompression); err != nil {
		t.Fatal(err)
	}
	_, err = pool.Exec(ctx, `
		INSERT INTO supply_snapshots
		  (event_id, sac, amount, at_ledger, breakdown_hash, poster, posted_ledger, posted_at, tx_hash)
		VALUES
		  ('legacy-supply-1', 'legacy-asset', 100, 1, 'hash', 'poster', 1, now(), 'tx1'),
		  ('legacy-supply-2', 'legacy-asset', 90, 2, 'hash', 'poster', 2, now(), 'tx2')`)
	if err != nil {
		t.Fatal(err)
	}
	if err := migrate(ctx, pool, migrationsFS()); err != nil {
		t.Fatal(err)
	}

	s, err := Open(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	history, err := s.SupplyHistory(ctx, "legacy-asset", 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(history) != 2 || history[0].Amount.String() != "90" || history[1].Amount.String() != "100" {
		t.Fatalf("migrated supply history = %+v", history)
	}
}

func testMigrationsBefore(t *testing.T, version int) fstest.MapFS {
	t.Helper()
	all, err := loadMigrations(migrationsFS())
	if err != nil {
		t.Fatal(err)
	}
	before := fstest.MapFS{}
	for _, migration := range all {
		if migration.Version >= version {
			continue
		}
		before[migration.key()+".sql"] = &fstest.MapFile{Data: []byte(migration.SQL)}
	}
	return before
}

func compressedSupplyEvent(id string, atLedger uint32, amount int64, postedLedger uint32) soroban.SupplyPosted {
	return soroban.SupplyPosted{
		Meta:          soroban.Meta{ID: id, Ledger: postedLedger, ClosedAt: time.Unix(int64(postedLedger), 0).UTC(), TxHash: "tx-" + id},
		SAC:           "asset",
		Amount:        big.NewInt(amount),
		AtLedger:      atLedger,
		BreakdownHash: "hash",
		Poster:        "poster",
	}
}

func asAny(events []soroban.SupplyPosted) []any {
	out := make([]any, len(events))
	for i := range events {
		out[i] = events[i]
	}
	return out
}

func snapshotEventID(n int) string {
	return fmt.Sprintf("snapshot-%03d", n)
}
