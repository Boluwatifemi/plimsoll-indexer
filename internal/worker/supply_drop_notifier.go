package worker

import (
	"context"
	"fmt"
	"net/http"
	"time"
)

// NotifySupplyDrop sends a supply anomaly to configured Slack or Discord
// destinations.
func (n *CoverageDropNotifier) NotifySupplyDrop(ctx context.Context, ev SupplyDropEvent) error {
	if n == nil || (n.SlackURL == "" && n.DiscordURL == "") {
		return nil
	}

	text := fmt.Sprintf("🚨 Supply Drop Alert\nAsset: %s\nPrevious: %s\nCurrent: %s\nDrop: %.2f%%",
		ev.Asset, ev.Previous, ev.Current, ev.DropFraction*100)
	var errs []error
	client := n.HTTPClient
	if client == nil {
		client = &http.Client{Timeout: 10 * time.Second}
	}
	if n.SlackURL != "" {
		payload := map[string]any{
			"attachments": []map[string]any{{
				"color": "danger",
				"title": "Supply Drop Alert",
				"text":  text,
			}},
		}
		if err := postWebhook(ctx, client, n.SlackURL, payload); err != nil {
			errs = append(errs, fmt.Errorf("slack webhook: %w", err))
		}
	}
	if n.DiscordURL != "" {
		payload := map[string]any{"embeds": []map[string]any{{
			"title":       "Supply Drop Alert",
			"description": text,
			"color":       15158332,
		}}}
		if err := postWebhook(ctx, client, n.DiscordURL, payload); err != nil {
			errs = append(errs, fmt.Errorf("discord webhook: %w", err))
		}
	}
	return errorsJoin(errs...)
}
