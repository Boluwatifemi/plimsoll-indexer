package telemetry

import "testing"

func TestTracesConfigured(t *testing.T) {
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "")
	t.Setenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", "")
	if TracesConfigured() {
		t.Fatal("tracing configured without an endpoint")
	}

	t.Setenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", "http://collector/v1/traces")
	if !TracesConfigured() {
		t.Fatal("signal-specific endpoint did not enable tracing")
	}

	t.Setenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", "")
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://collector")
	if !TracesConfigured() {
		t.Fatal("shared endpoint did not enable tracing")
	}
}
