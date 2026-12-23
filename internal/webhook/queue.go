package webhook

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"time"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/store"
)

type QueueProcessor struct {
	Store      *store.Store
	HTTPClient *http.Client
	Log        *slog.Logger
}

func NewQueueProcessor(db *store.Store, client *http.Client, log *slog.Logger) *QueueProcessor {
	if client == nil {
		client = &http.Client{Timeout: 10 * time.Second}
	}
	return &QueueProcessor{
		Store:      db,
		HTTPClient: client,
		Log:        log,
	}
}

func (qp *QueueProcessor) Run(ctx context.Context, interval time.Duration) error {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			if err := qp.ProcessBatch(ctx); err != nil {
				qp.Log.Error("process webhook batch failed", "err", err)
			}
		}
	}
}

func (qp *QueueProcessor) ProcessBatch(ctx context.Context) error {
	item, err := qp.Store.DequeueWebhookDelivery(ctx)
	if err != nil {
		return err
	}
	if item == nil {
		return nil
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, item.URL, bytes.NewBufferString(item.Payload))
	if err != nil {
		return qp.handleFailure(ctx, item.ID, item.Attempts, item.MaxAttempts, err.Error())
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := qp.HTTPClient.Do(req)
	if err != nil {
		return qp.handleFailure(ctx, item.ID, item.Attempts, item.MaxAttempts, err.Error())
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return qp.handleFailure(ctx, item.ID, item.Attempts, item.MaxAttempts, fmt.Sprintf("bad status code: %d", resp.StatusCode))
	}

	return qp.Store.CompleteWebhookDelivery(ctx, item.ID)
}

func (qp *QueueProcessor) handleFailure(ctx context.Context, id int64, attempts, maxAttempts int, errMsg string) error {
	nextAttempts := attempts + 1
	if nextAttempts >= maxAttempts {
		qp.Log.Warn("webhook delivery dead lettered", "id", id, "attempts", nextAttempts, "err", errMsg)
		return qp.Store.DeadLetterWebhookDelivery(ctx, id, errMsg)
	}

	backoff := time.Duration(1<<uint(attempts)) * 5 * time.Second
	nextRetry := time.Now().Add(backoff)
	qp.Log.Warn("webhook delivery failed, retrying", "id", id, "attempts", nextAttempts, "next_retry", nextRetry, "err", errMsg)
	return qp.Store.RetryWebhookDelivery(ctx, id, nextRetry, errMsg)
}
