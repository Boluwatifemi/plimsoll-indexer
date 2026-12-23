package store

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/jackc/pgx/v5"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/soroban"
)

func rawEventPayloadID(ctx context.Context, tx pgx.Tx, event soroban.RawEvent) (string, error) {
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1, 1))`, event.Contract); err != nil {
		return "", fmt.Errorf("lock raw events for contract %s: %w", event.Contract, err)
	}

	var existing string
	if err := tx.QueryRow(ctx, `SELECT payload_id FROM raw_events WHERE id = $1`, event.ID).Scan(&existing); err == nil {
		return existing, nil
	} else if !errors.Is(err, pgx.ErrNoRows) {
		return "", fmt.Errorf("check raw event %s: %w", event.ID, err)
	}

	topics := event.TopicXDR
	if topics == nil {
		topics = []string{}
	}

	var previousID, previousPayloadID string
	var previousTopics []string
	var previousValue string
	err := tx.QueryRow(ctx, `
		SELECT e.id, e.payload_id, p.topics_xdr, p.value_xdr
		FROM raw_events e
		JOIN raw_event_payloads p ON p.id = e.payload_id
		WHERE e.contract = $1
		ORDER BY e.id DESC
		LIMIT 1`, event.Contract).Scan(&previousID, &previousPayloadID, &previousTopics, &previousValue)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return "", fmt.Errorf("read previous raw event for %s: %w", event.Contract, err)
	}
	if err == nil && event.ID > previousID &&
		slices.Equal(topics, previousTopics) && event.ValueXDR == previousValue {
		return previousPayloadID, nil
	}

	if _, err := tx.Exec(ctx, `
		INSERT INTO raw_event_payloads (id, contract, topics_xdr, value_xdr)
		VALUES ($1, $2, $3, $4)`, event.ID, event.Contract, topics, event.ValueXDR); err != nil {
		return "", fmt.Errorf("save raw event payload %s: %w", event.ID, err)
	}
	return event.ID, nil
}
