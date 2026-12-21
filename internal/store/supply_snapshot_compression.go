package store

import (
	"context"
	"fmt"
	"math/big"
	"sort"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/soroban"
)

const supplySnapshotCheckpointInterval = 100

type supplySnapshotValue struct {
	eventID string
	ledger  int64
	amount  *big.Int
}

func insertSupplySnapshot(ctx context.Context, tx pgx.Tx, event soroban.SupplyPosted, source string) (pgconn.CommandTag, error) {
	if event.Amount == nil || event.Amount.Sign() < 0 {
		return pgconn.CommandTag{}, fmt.Errorf("supply snapshot %s has invalid amount", event.ID)
	}
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`, event.SAC); err != nil {
		return pgconn.CommandTag{}, fmt.Errorf("lock supply snapshots for %s: %w", event.SAC, err)
	}

	var exists bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM supply_snapshots WHERE event_id = $1)`, event.ID).Scan(&exists); err != nil {
		return pgconn.CommandTag{}, fmt.Errorf("check supply snapshot %s: %w", event.ID, err)
	}
	if exists {
		return tx.Exec(ctx, `SELECT 1 WHERE false`)
	}

	values, err := supplySnapshotValues(ctx, tx, event.SAC)
	if err != nil {
		return pgconn.CommandTag{}, err
	}
	position := sort.Search(len(values), func(i int) bool {
		return values[i].ledger > int64(event.AtLedger) ||
			(values[i].ledger == int64(event.AtLedger) && values[i].eventID >= event.ID)
	})
	if position < len(values) {
		values = append(values, supplySnapshotValue{})
		copy(values[position+1:], values[position:])
		values[position] = supplySnapshotValue{eventID: event.ID, ledger: int64(event.AtLedger), amount: new(big.Int).Set(event.Amount)}
		tag, err := tx.Exec(ctx, `
			INSERT INTO supply_snapshots
			  (event_id, sac, amount, amount_delta, is_checkpoint, at_ledger, breakdown_hash, poster,
			   posted_ledger, posted_at, tx_hash, source, protocol_version)
			VALUES ($1, $2, NULL, $3::numeric, true, $4, $5, $6, $7, $8, $9, $10, $11)
			ON CONFLICT (event_id) DO NOTHING`,
			event.ID, event.SAC, event.Amount.String(), int64(event.AtLedger), event.BreakdownHash, event.Poster,
			int64(event.Ledger), event.ClosedAt, event.TxHash, source, event.ProtocolVersion)
		if err != nil {
			return pgconn.CommandTag{}, fmt.Errorf("insert out-of-order supply snapshot %s: %w", event.ID, err)
		}
		if tag.RowsAffected() == 0 {
			return tag, nil
		}
		if err := reencodeSupplySnapshotValues(ctx, tx, event.SAC, values); err != nil {
			return pgconn.CommandTag{}, err
		}
		return tag, nil
	}

	var previous *big.Int
	if len(values) > 0 {
		previous = values[len(values)-1].amount
	}
	var count int64
	if err := tx.QueryRow(ctx, `SELECT count(*) FROM supply_snapshots WHERE sac = $1`, event.SAC).Scan(&count); err != nil {
		return pgconn.CommandTag{}, fmt.Errorf("count supply snapshots for %s: %w", event.SAC, err)
	}
	checkpoint := previous == nil || count%supplySnapshotCheckpointInterval == 0
	delta := new(big.Int).Set(event.Amount)
	if !checkpoint {
		delta.Sub(event.Amount, previous)
	}
	tag, err := tx.Exec(ctx, `
		INSERT INTO supply_snapshots
		  (event_id, sac, amount, amount_delta, is_checkpoint, at_ledger, breakdown_hash, poster,
		   posted_ledger, posted_at, tx_hash, source, protocol_version)
		VALUES ($1, $2, NULL, $3::numeric, $4, $5, $6, $7, $8, $9, $10, $11, $12)
		ON CONFLICT (event_id) DO NOTHING`,
		event.ID, event.SAC, delta.String(), checkpoint, int64(event.AtLedger), event.BreakdownHash, event.Poster,
		int64(event.Ledger), event.ClosedAt, event.TxHash, source, event.ProtocolVersion)
	if err != nil {
		return pgconn.CommandTag{}, fmt.Errorf("insert supply snapshot %s: %w", event.ID, err)
	}
	return tag, nil
}

func supplySnapshotValues(ctx context.Context, tx pgx.Tx, sac string) ([]supplySnapshotValue, error) {
	rows, err := tx.Query(ctx, `
		SELECT event_id, at_ledger, amount::text
		FROM supply_snapshot_values
		WHERE sac = $1
		ORDER BY at_ledger, event_id`, sac)
	if err != nil {
		return nil, fmt.Errorf("read supply snapshot values for %s: %w", sac, err)
	}
	defer rows.Close()
	var values []supplySnapshotValue
	for rows.Next() {
		var value supplySnapshotValue
		var amount string
		if err := rows.Scan(&value.eventID, &value.ledger, &amount); err != nil {
			return nil, fmt.Errorf("scan supply snapshot value for %s: %w", sac, err)
		}
		value.amount, err = parseAmount(amount)
		if err != nil {
			return nil, fmt.Errorf("parse supply snapshot amount for %s: %w", sac, err)
		}
		values = append(values, value)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate supply snapshot values for %s: %w", sac, err)
	}
	return values, nil
}

func reencodeSupplySnapshotValues(ctx context.Context, tx pgx.Tx, sac string, values []supplySnapshotValue) error {
	sort.Slice(values, func(i, j int) bool {
		if values[i].ledger != values[j].ledger {
			return values[i].ledger < values[j].ledger
		}
		return values[i].eventID < values[j].eventID
	})
	var previous *big.Int
	for i, value := range values {
		checkpoint := i%supplySnapshotCheckpointInterval == 0
		delta := new(big.Int).Set(value.amount)
		if !checkpoint {
			delta.Sub(value.amount, previous)
		}
		if _, err := tx.Exec(ctx, `
			UPDATE supply_snapshots
			SET amount = NULL, amount_delta = $2::numeric, is_checkpoint = $3
			WHERE event_id = $1`, value.eventID, delta.String(), checkpoint); err != nil {
			return fmt.Errorf("re-encode supply snapshot %s for %s: %w", value.eventID, sac, err)
		}
		previous = value.amount
	}
	return nil
}

func checkpointFirstRetainedSupply(ctx context.Context, tx pgx.Tx, cutoff any, reindexFrom *uint32) error {
	var rows pgx.Rows
	var err error
	if reindexFrom == nil {
		rows, err = tx.Query(ctx, `
			SELECT DISTINCT ON (sac) event_id, amount::text
			FROM supply_snapshot_values
			WHERE posted_at >= $1
			ORDER BY sac, at_ledger, event_id`, cutoff)
	} else {
		rows, err = tx.Query(ctx, `
			WITH ordered AS (
			    SELECT s.event_id, s.sac, s.at_ledger, s.posted_ledger, v.amount,
			           lag(s.event_id) OVER (PARTITION BY s.sac ORDER BY s.at_ledger, s.event_id) AS previous_id
			    FROM supply_snapshots s
			    JOIN supply_snapshot_values v USING (event_id)
			),
			retained AS (
			    SELECT * FROM ordered
			    WHERE NOT (at_ledger >= $1 OR posted_ledger >= $1)
			)
			SELECT retained.event_id, retained.amount::text
			FROM retained
			WHERE retained.previous_id IS NULL
			   OR EXISTS (
			       SELECT 1 FROM supply_snapshots previous
			       WHERE previous.event_id = retained.previous_id
			         AND (previous.at_ledger >= $1 OR previous.posted_ledger >= $1)
			   )`, int64(*reindexFrom))
	}
	if err != nil {
		return fmt.Errorf("find supply snapshot checkpoint boundaries: %w", err)
	}
	defer rows.Close()

	type checkpoint struct {
		eventID string
		amount  string
	}
	var checkpoints []checkpoint
	for rows.Next() {
		var item checkpoint
		if err := rows.Scan(&item.eventID, &item.amount); err != nil {
			return fmt.Errorf("read supply snapshot checkpoint boundary: %w", err)
		}
		checkpoints = append(checkpoints, item)
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("iterate supply snapshot checkpoint boundaries: %w", err)
	}
	for _, item := range checkpoints {
		if _, err := tx.Exec(ctx, `
			UPDATE supply_snapshots
			SET amount_delta = $2::numeric, is_checkpoint = true
			WHERE event_id = $1`, item.eventID, item.amount); err != nil {
			return fmt.Errorf("set supply snapshot checkpoint %s: %w", item.eventID, err)
		}
	}
	return nil
}
