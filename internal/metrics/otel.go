package metrics

import (
	"context"
	"errors"
	"fmt"
	"math"
	"os"

	dto "github.com/prometheus/client_model/go"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetrichttp"
	"go.opentelemetry.io/otel/sdk/instrumentation"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.opentelemetry.io/otel/sdk/resource"
)

type OTLPExporter struct {
	exporter *otlpmetrichttp.Exporter
	resource *resource.Resource
}

func OTLPConfigured() bool {
	return os.Getenv("OTEL_EXPORTER_OTLP_METRICS_ENDPOINT") != "" ||
		os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT") != ""
}

func NewOTLPExporter(ctx context.Context) (*OTLPExporter, error) {
	exporter, err := otlpmetrichttp.New(ctx)
	if err != nil {
		return nil, fmt.Errorf("create OTLP HTTP metrics exporter: %w", err)
	}
	res, err := resource.New(ctx, resource.WithFromEnv(), resource.WithTelemetrySDK())
	if err != nil {
		_ = exporter.Shutdown(ctx)
		return nil, fmt.Errorf("create OpenTelemetry resource: %w", err)
	}
	return &OTLPExporter{exporter: exporter, resource: res}, nil
}

func (e *OTLPExporter) Export(ctx context.Context, m *Metrics) error {
	families, err := m.gather()
	if err != nil {
		return fmt.Errorf("gather Prometheus metrics for OTLP: %w", err)
	}
	rm, err := prometheusResourceMetrics(families, e.resource)
	if err != nil {
		return err
	}
	if err := e.exporter.Export(ctx, &rm); err != nil {
		return fmt.Errorf("export OTLP metrics: %w", err)
	}
	return nil
}

func (e *OTLPExporter) Shutdown(ctx context.Context) error {
	if err := e.exporter.Shutdown(ctx); err != nil {
		return fmt.Errorf("shut down OTLP metrics exporter: %w", err)
	}
	return nil
}

func prometheusResourceMetrics(families []*dto.MetricFamily, res *resource.Resource) (metricdata.ResourceMetrics, error) {
	out := metricdata.ResourceMetrics{
		Resource: res,
		ScopeMetrics: []metricdata.ScopeMetrics{{
			Scope: instrumentation.Scope{Name: "plimsoll-indexer"},
		}},
	}
	metrics := make([]metricdata.Metrics, 0, len(families))
	for _, family := range families {
		points := make([]metricdata.DataPoint[float64], 0, len(family.GetMetric()))
		for _, sample := range family.GetMetric() {
			attributes := make([]attribute.KeyValue, 0, len(sample.GetLabel()))
			for _, label := range sample.GetLabel() {
				attributes = append(attributes, attribute.String(label.GetName(), label.GetValue()))
			}
			point := metricdata.DataPoint[float64]{
				Attributes: attribute.NewSet(attributes...),
			}
			switch family.GetType() {
			case dto.MetricType_GAUGE:
				point.Value = sample.GetGauge().GetValue()
			case dto.MetricType_UNTYPED:
				point.Value = sample.GetUntyped().GetValue()
			case dto.MetricType_COUNTER:
				point.Value = sample.GetCounter().GetValue()
			}
			points = append(points, point)
		}
		metric := metricdata.Metrics{
			Name:        family.GetName(),
			Description: family.GetHelp(),
		}
		switch family.GetType() {
		case dto.MetricType_GAUGE, dto.MetricType_UNTYPED:
			metric.Data = metricdata.Gauge[float64]{DataPoints: points}
		case dto.MetricType_COUNTER:
			metric.Data = metricdata.Sum[float64]{
				DataPoints: points, Temporality: metricdata.CumulativeTemporality, IsMonotonic: true,
			}
		case dto.MetricType_HISTOGRAM:
			dataPoints := make([]metricdata.HistogramDataPoint[float64], 0, len(family.GetMetric()))
			for _, sample := range family.GetMetric() {
				attributes := make([]attribute.KeyValue, 0, len(sample.GetLabel()))
				for _, label := range sample.GetLabel() {
					attributes = append(attributes, attribute.String(label.GetName(), label.GetValue()))
				}
				histogram := sample.GetHistogram()
				point := metricdata.HistogramDataPoint[float64]{
					Attributes: attribute.NewSet(attributes...),
					Count:      histogram.GetSampleCount(),
					Sum:        histogram.GetSampleSum(),
				}
				var previous uint64
				for _, bucket := range histogram.GetBucket() {
					count := bucket.GetCumulativeCount()
					if math.IsInf(bucket.GetUpperBound(), 1) {
						point.BucketCounts = append(point.BucketCounts, count-previous)
					} else {
						point.Bounds = append(point.Bounds, bucket.GetUpperBound())
						point.BucketCounts = append(point.BucketCounts, count-previous)
					}
					previous = count
				}
				if len(point.BucketCounts) == len(point.Bounds) {
					point.BucketCounts = append(point.BucketCounts, point.Count-previous)
				}
				dataPoints = append(dataPoints, point)
			}
			metric.Data = metricdata.Histogram[float64]{
				DataPoints: dataPoints, Temporality: metricdata.CumulativeTemporality,
			}
		case dto.MetricType_SUMMARY:
			dataPoints := make([]metricdata.SummaryDataPoint, 0, len(family.GetMetric()))
			for _, sample := range family.GetMetric() {
				attributes := make([]attribute.KeyValue, 0, len(sample.GetLabel()))
				for _, label := range sample.GetLabel() {
					attributes = append(attributes, attribute.String(label.GetName(), label.GetValue()))
				}
				summary := sample.GetSummary()
				point := metricdata.SummaryDataPoint{
					Attributes: attribute.NewSet(attributes...),
					Count:      summary.GetSampleCount(),
					Sum:        summary.GetSampleSum(),
				}
				for _, quantile := range summary.GetQuantile() {
					point.QuantileValues = append(point.QuantileValues, metricdata.QuantileValue{
						Quantile: quantile.GetQuantile(), Value: quantile.GetValue(),
					})
				}
				dataPoints = append(dataPoints, point)
			}
			metric.Data = metricdata.Summary{DataPoints: dataPoints}
		default:
			return metricdata.ResourceMetrics{}, fmt.Errorf("unsupported Prometheus metric type %s for %q",
				family.GetType().String(), family.GetName())
		}
		metrics = append(metrics, metric)
	}
	if len(metrics) == 0 {
		return metricdata.ResourceMetrics{}, errors.New("no Prometheus metrics to export")
	}
	out.ScopeMetrics[0].Metrics = metrics
	return out, nil
}
