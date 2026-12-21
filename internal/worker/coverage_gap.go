package worker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"sync"
	"time"

	protocol "github.com/stellar/go-stellar-sdk/protocols/rpc"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/store"
)

type coverageGapStore interface {
	CoverageGaps(context.Context, uint32, uint32) ([]store.CoverageGap, error)
}

type coverageGapRPC interface {
	GetLatestLedger(context.Context) (protocol.GetLatestLedgerResponse, error)
}

type coverageGapNotifier interface {
	NotifyCoverageGap(context.Context, CoverageGapEvent) error
}

// CoverageGapEvent describes an asset with no current report in the
// configured ledger window.
type CoverageGapEvent struct {
	Asset            string
	LastReportLedger uint32
	CurrentLedger    uint32
	GapLedgers       uint32
	Threshold        uint32
}

// NotifyCoverageGap sends a stale-report alert to configured Slack or Discord
// destinations.
func (n *CoverageDropNotifier) NotifyCoverageGap(ctx context.Context, ev CoverageGapEvent) error {
	if n == nil || (n.SlackURL == "" && n.DiscordURL == "") {
		return nil
	}

	text := fmt.Sprintf("🚨 Coverage Gap Alert\nAsset: %s\nLast report ledger: %d\nCurrent ledger: %d\nGap: %d ledgers (threshold: %d)",
		ev.Asset, ev.LastReportLedger, ev.CurrentLedger, ev.GapLedgers, ev.Threshold)
	var errs []error
	client := n.HTTPClient
	if client == nil {
		client = &http.Client{Timeout: 10 * time.Second}
	}
	if n.SlackURL != "" {
		payload := map[string]any{
			"attachments": []map[string]any{{
				"color": "danger",
				"title": "Coverage Gap Alert",
				"text":  text,
			}},
		}
		if err := postWebhook(ctx, client, n.SlackURL, payload); err != nil {
			errs = append(errs, fmt.Errorf("slack webhook: %w", err))
		}
	}
	if n.DiscordURL != "" {
		payload := map[string]any{"embeds": []map[string]any{{
			"title":       "Coverage Gap Alert",
			"description": text,
			"color":       15158332,
		}}}
		if err := postWebhook(ctx, client, n.DiscordURL, payload); err != nil {
			errs = append(errs, fmt.Errorf("discord webhook: %w", err))
		}
	}
	return errorsJoin(errs...)
}

// CoverageGapMonitor alerts once when an asset crosses into a report gap and
// re-arms after its report becomes current again.
type CoverageGapMonitor struct {
	Store     coverageGapStore
	RPC       coverageGapRPC
	Threshold uint32
	Notifier  coverageGapNotifier
	Log       *slog.Logger

	mu      sync.Mutex
	alerted map[string]struct{}
}

func (m *CoverageGapMonitor) Run(ctx context.Context) error {
	if m.Store == nil || m.RPC == nil {
		return fmt.Errorf("coverage gap monitor requires a store and RPC client")
	}
	if m.Threshold == 0 {
		return fmt.Errorf("coverage gap threshold must be positive")
	}
	latest, err := m.RPC.GetLatestLedger(ctx)
	if err != nil {
		return fmt.Errorf("read latest ledger for coverage gaps: %w", err)
	}
	gaps, err := m.Store.CoverageGaps(ctx, latest.Sequence, m.Threshold)
	if err != nil {
		return fmt.Errorf("find coverage gaps: %w", err)
	}

	current := make(map[string]struct{}, len(gaps))
	var notify []CoverageGapEvent
	m.mu.Lock()
	if m.alerted == nil {
		m.alerted = make(map[string]struct{})
	}
	for _, gap := range gaps {
		current[gap.SAC] = struct{}{}
		if _, alreadyAlerted := m.alerted[gap.SAC]; alreadyAlerted {
			continue
		}
		m.alerted[gap.SAC] = struct{}{}
		notify = append(notify, CoverageGapEvent{
			Asset:            gap.SAC,
			LastReportLedger: gap.LastReportLedger,
			CurrentLedger:    gap.CurrentLedger,
			GapLedgers:       gap.GapLedgers,
			Threshold:        m.Threshold,
		})
	}
	for asset := range m.alerted {
		if _, stillMissing := current[asset]; !stillMissing {
			delete(m.alerted, asset)
		}
	}
	m.mu.Unlock()

	log := m.Log
	if log == nil {
		log = slog.Default()
	}
	var failures []error
	for _, event := range notify {
		log.Warn("asset coverage report gap detected",
			"sac", event.Asset,
			"last_report_ledger", event.LastReportLedger,
			"current_ledger", event.CurrentLedger,
			"gap_ledgers", event.GapLedgers,
			"threshold", event.Threshold)
		if m.Notifier != nil {
			if err := m.Notifier.NotifyCoverageGap(ctx, event); err != nil {
				m.mu.Lock()
				delete(m.alerted, event.Asset)
				m.mu.Unlock()
				failures = append(failures, fmt.Errorf("notify coverage gap for %s: %w", event.Asset, err))
			}
		}
	}
	return errors.Join(failures...)
}
