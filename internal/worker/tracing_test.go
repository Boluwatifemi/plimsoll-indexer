package worker

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/coverage"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

type emptyBreakdownStore struct{}

func (emptyBreakdownStore) ListAssets(context.Context) ([]coverage.Asset, error) {
	return nil, nil
}

func (emptyBreakdownStore) HasBreakdown(context.Context, string) (bool, error) {
	return false, nil
}

func (emptyBreakdownStore) SaveBreakdown(context.Context, string, string, []byte) error {
	return nil
}

func (emptyBreakdownStore) ConfirmBreakdown(context.Context, string) error {
	return nil
}

func (emptyBreakdownStore) DeleteUnconfirmedBreakdowns(context.Context, time.Duration) (int64, error) {
	return 0, nil
}

func TestWorkerRunsCreateSpans(t *testing.T) {
	exporter := tracetest.NewInMemoryExporter()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exporter))
	previous := otel.GetTracerProvider()
	otel.SetTracerProvider(provider)
	t.Cleanup(func() {
		otel.SetTracerProvider(previous)
		if err := provider.Shutdown(context.Background()); err != nil {
			t.Errorf("shut down test tracer provider: %v", err)
		}
	})

	if err := (&Ingester{}).Run(context.Background()); err != nil {
		t.Fatalf("run ingester: %v", err)
	}
	if err := (&Poster{
		Store: emptyBreakdownStore{},
		Log:   slog.New(slog.NewTextHandler(io.Discard, nil)),
	}).Run(context.Background()); err != nil {
		t.Fatalf("run poster: %v", err)
	}

	spans := exporter.GetSpans()
	if len(spans) != 2 {
		t.Fatalf("recorded %d spans, want 2", len(spans))
	}
	names := map[string]bool{}
	for _, span := range spans {
		names[span.Name] = true
	}
	for _, name := range []string{"ingest.run", "poster.run"} {
		if !names[name] {
			t.Errorf("missing %q span", name)
		}
	}
}

func TestReporterIngestErrorsAreMarkedOnSpan(t *testing.T) {
	exporter := tracetest.NewInMemoryExporter()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exporter))
	previous := otel.GetTracerProvider()
	otel.SetTracerProvider(provider)
	t.Cleanup(func() {
		otel.SetTracerProvider(previous)
		if err := provider.Shutdown(context.Background()); err != nil {
			t.Errorf("shut down test tracer provider: %v", err)
		}
	})

	if err := (&Ingester{}).RunReporters(context.Background()); err == nil {
		t.Fatal("RunReporters succeeded without a registry ID")
	}
	spans := exporter.GetSpans()
	if len(spans) != 1 || spans[0].Name != "ingest.reporters" || spans[0].Status.Code.String() != "Error" {
		t.Fatalf("reporter span = %+v", spans)
	}
}
