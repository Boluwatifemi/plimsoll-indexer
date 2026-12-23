package store

import (
	"context"
	"testing"

	"github.com/jackc/pgx/v5"
)

func TestMigrationCompactsExistingRawEventPayloads(t *testing.T) {
	ctx := context.Background()
	url := newDatabase(t)
	pool, err := migrationPool(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()

	if err := migrate(ctx, pool, testMigrationsBefore(t, 20)); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `
		INSERT INTO raw_events (id, contract, ledger, tx_hash, topics_xdr, value_xdr)
		VALUES
		  ('legacy-raw-1', 'contract', 1, 'tx1', ARRAY['topic'], 'value'),
		  ('legacy-raw-2', 'contract', 2, 'tx2', ARRAY['topic'], 'value'),
		  ('legacy-raw-3', 'contract', 3, 'tx3', ARRAY['other'], 'other-value')`); err != nil {
		t.Fatal(err)
	}
	if err := migrate(ctx, pool, migrationsFS()); err != nil {
		t.Fatal(err)
	}

	var payloadCount int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM raw_event_payloads`).Scan(&payloadCount); err != nil {
		t.Fatal(err)
	}
	if payloadCount != 2 {
		t.Fatalf("migrated payload count = %d, want 2", payloadCount)
	}
	s, err := Open(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	raw, err := s.rawEventsAfter(ctx, "", 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(raw) != 3 || raw[0].ValueXDR != "value" || raw[1].ValueXDR != "value" || raw[2].ValueXDR != "other-value" {
		t.Fatalf("migrated raw events = %+v", raw)
	}

	conn, err := pgx.Connect(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(ctx)
	var first, second string
	if err := conn.QueryRow(ctx, `SELECT payload_id FROM raw_events WHERE id = 'legacy-raw-1'`).Scan(&first); err != nil {
		t.Fatal(err)
	}
	if err := conn.QueryRow(ctx, `SELECT payload_id FROM raw_events WHERE id = 'legacy-raw-2'`).Scan(&second); err != nil {
		t.Fatal(err)
	}
	if first != second {
		t.Fatalf("consecutive migrated events reference %q and %q, want shared payload", first, second)
	}
}
