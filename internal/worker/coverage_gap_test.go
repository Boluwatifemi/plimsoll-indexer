package worker

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	protocol "github.com/stellar/go-stellar-sdk/protocols/rpc"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/store"
)

func TestCoverageGapMonitorAlertsOnceAndRearmsAfterRecovery(t *testing.T) {
	ctx := context.Background()
	gapStore := &coverageGapFixture{gaps: []store.CoverageGap{{
		SAC: "asset", LastReportLedger: 100, CurrentLedger: 200, GapLedgers: 100,
	}}}
	notifier := &coverageGapNotifierFixture{}
	monitor := &CoverageGapMonitor{
		Store:     gapStore,
		RPC:       coverageGapRPCFixture{sequence: 200},
		Threshold: 100,
		Notifier:  notifier,
		Log:       slog.New(slog.NewTextHandler(io.Discard, nil)),
	}

	for range 2 {
		if err := monitor.Run(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if len(notifier.events) != 1 {
		t.Fatalf("notified %d times while gap stayed open, want once", len(notifier.events))
	}
	if notifier.events[0].GapLedgers != 100 || notifier.events[0].Threshold != 100 {
		t.Fatalf("notification = %+v", notifier.events[0])
	}

	gapStore.gaps = nil
	if err := monitor.Run(ctx); err != nil {
		t.Fatal(err)
	}
	gapStore.gaps = []store.CoverageGap{{
		SAC: "asset", LastReportLedger: 200, CurrentLedger: 300, GapLedgers: 100,
	}}
	if err := monitor.Run(ctx); err != nil {
		t.Fatal(err)
	}
	if len(notifier.events) != 2 {
		t.Fatalf("notified %d times after recovery and new gap, want 2", len(notifier.events))
	}
}

func TestCoverageGapMonitorReturnsNotifierErrors(t *testing.T) {
	monitor := &CoverageGapMonitor{
		Store:     &coverageGapFixture{gaps: []store.CoverageGap{{SAC: "asset", GapLedgers: 100}}},
		RPC:       coverageGapRPCFixture{sequence: 100},
		Threshold: 100,
		Notifier:  &coverageGapNotifierFixture{err: errors.New("offline")},
	}
	if err := monitor.Run(context.Background()); err == nil {
		t.Fatal("Run() returned nil after notification failed")
	}
}

type coverageGapFixture struct {
	gaps []store.CoverageGap
	err  error
}

func (f *coverageGapFixture) CoverageGaps(context.Context, uint32, uint32) ([]store.CoverageGap, error) {
	return f.gaps, f.err
}

type coverageGapRPCFixture struct {
	sequence uint32
	err      error
}

func (f coverageGapRPCFixture) GetLatestLedger(context.Context) (protocol.GetLatestLedgerResponse, error) {
	return protocol.GetLatestLedgerResponse{Sequence: f.sequence}, f.err
}

type coverageGapNotifierFixture struct {
	events []CoverageGapEvent
	err    error
}

func (f *coverageGapNotifierFixture) NotifyCoverageGap(_ context.Context, event CoverageGapEvent) error {
	f.events = append(f.events, event)
	return f.err
}

func TestCoverageGapNotifierIncludesLedgerWindow(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		for _, want := range []string{"Coverage Gap Alert", "asset", "100", "200", "50"} {
			if !strings.Contains(string(body), want) {
				t.Errorf("webhook body %q does not contain %q", body, want)
			}
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	notifier := &CoverageDropNotifier{DiscordURL: server.URL}
	if err := notifier.NotifyCoverageGap(context.Background(), CoverageGapEvent{
		Asset: "asset", LastReportLedger: 100, CurrentLedger: 200, GapLedgers: 100, Threshold: 50,
	}); err != nil {
		t.Fatal(err)
	}
}
