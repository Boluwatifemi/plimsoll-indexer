package metrics

import (
	"math"
	"testing"

	dto "github.com/prometheus/client_model/go"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.opentelemetry.io/otel/sdk/resource"
)

func TestPrometheusResourceMetricsPreservesTypesLabelsAndBuckets(t *testing.T) {
	label := &dto.LabelPair{Name: stringPtr("route"), Value: stringPtr("/healthz")}
	families := []*dto.MetricFamily{
		{
			Name: stringPtr("requests_total"), Help: stringPtr("Request count"),
			Type:   dto.MetricType_COUNTER.Enum(),
			Metric: []*dto.Metric{{Label: []*dto.LabelPair{label}, Counter: &dto.Counter{Value: floatPtr(3)}}},
		},
		{
			Name: stringPtr("latency_seconds"), Help: stringPtr("Request latency"),
			Type: dto.MetricType_HISTOGRAM.Enum(),
			Metric: []*dto.Metric{{Label: []*dto.LabelPair{label}, Histogram: &dto.Histogram{
				SampleCount: uint64Ptr(3), SampleSum: floatPtr(4.5),
				Bucket: []*dto.Bucket{
					{UpperBound: floatPtr(1), CumulativeCount: uint64Ptr(2)},
					{UpperBound: floatPtr(2), CumulativeCount: uint64Ptr(3)},
					{UpperBound: floatPtr(math.Inf(1)), CumulativeCount: uint64Ptr(3)},
				},
			}}},
		},
	}
	got, err := prometheusResourceMetrics(families, resource.Empty())
	if err != nil {
		t.Fatal(err)
	}
	if len(got.ScopeMetrics) != 1 || len(got.ScopeMetrics[0].Metrics) != 2 {
		t.Fatalf("scope metrics = %+v", got.ScopeMetrics)
	}
	counter, ok := got.ScopeMetrics[0].Metrics[0].Data.(metricdata.Sum[float64])
	if !ok || !counter.IsMonotonic || counter.DataPoints[0].Value != 3 {
		t.Fatalf("counter conversion = %+v", got.ScopeMetrics[0].Metrics[0].Data)
	}
	histogram, ok := got.ScopeMetrics[0].Metrics[1].Data.(metricdata.Histogram[float64])
	if !ok || histogram.DataPoints[0].Count != 3 ||
		len(histogram.DataPoints[0].Bounds) != 2 ||
		len(histogram.DataPoints[0].BucketCounts) != 3 ||
		histogram.DataPoints[0].BucketCounts[0] != 2 ||
		histogram.DataPoints[0].BucketCounts[1] != 1 ||
		histogram.DataPoints[0].BucketCounts[2] != 0 {
		t.Fatalf("histogram conversion = %+v", got.ScopeMetrics[0].Metrics[1].Data)
	}
}

func stringPtr(s string) *string  { return &s }
func floatPtr(v float64) *float64 { return &v }
func uint64Ptr(v uint64) *uint64  { return &v }
