package metrics

import (
	"io"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	dto "github.com/prometheus/client_model/go"
	"github.com/prometheus/common/expfmt"
)

// Metrics is the request, ingest and poster instrumentation of one process. It
// has its own registry, so it never collides with the collectors above.
type Metrics struct {
	registry       *prometheus.Registry
	ingestedLedger prometheus.Gauge
	ingestLag      prometheus.Gauge
	postAttempts   prometheus.Counter
	postSucceeded  prometheus.Counter
	postFailed     prometheus.Counter
	requests       *prometheus.CounterVec
	requestLatency *prometheus.HistogramVec
	lastPosts      *lastPostCollector
}

func New() *Metrics {
	m := &Metrics{
		registry: prometheus.NewRegistry(),
		ingestedLedger: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "plimsoll_ingested_ledger",
			Help: "Latest ledger reached by the event ingester.",
		}),
		ingestLag: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "plimsoll_ingest_lag_ledgers",
			Help: "Number of ledgers between the latest known ledger and the ingester position.",
		}),
		postAttempts: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "plimsoll_supply_posts_attempted_total",
			Help: "Supply post transactions attempted.",
		}),
		postSucceeded: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "plimsoll_supply_posts_succeeded_total",
			Help: "Supply post transactions that succeeded.",
		}),
		postFailed: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "plimsoll_supply_posts_failed_total",
			Help: "Supply post transactions that failed.",
		}),
		requests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "plimsoll_http_requests_total",
			Help: "HTTP requests served by the indexer.",
		}, []string{"method", "path", "status"}),
		requestLatency: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "plimsoll_http_request_duration_seconds",
			Help:    "HTTP request latency in seconds.",
			Buckets: prometheus.DefBuckets,
		}, []string{"method", "path"}),
		lastPosts: newLastPostCollector(),
	}
	m.registry.MustRegister(
		m.ingestedLedger,
		m.ingestLag,
		m.postAttempts,
		m.postSucceeded,
		m.postFailed,
		m.requests,
		m.requestLatency,
		m.lastPosts,
	)
	return m
}

func (m *Metrics) SetIngestProgress(ingested, latest uint32) {
	m.ingestedLedger.Set(float64(ingested))
	lag := uint32(0)
	if latest > ingested {
		lag = latest - ingested
	}
	m.ingestLag.Set(float64(lag))
}

func (m *Metrics) SupplyPostAttempted() { m.postAttempts.Inc() }
func (m *Metrics) SupplyPostSucceeded() { m.postSucceeded.Inc() }
func (m *Metrics) SupplyPostFailed()    { m.postFailed.Inc() }

func (m *Metrics) RecordLastSupplyPost(assetSAC string, at time.Time) {
	if assetSAC != "" && !at.IsZero() {
		m.lastPosts.set(assetSAC, at)
	}
}

// Handler serves WritePrometheus over HTTP.
func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(prometheus.GathererFunc(m.gather), promhttp.HandlerOpts{})
}

// WritePrometheus writes this instance's metrics and the process-wide ones,
// Go runtime metrics included, in the text exposition format.
func (m *Metrics) WritePrometheus(w io.Writer) error {
	families, err := m.gather()
	if err != nil {
		return err
	}
	for _, f := range families {
		if _, err := expfmt.MetricFamilyToText(w, f); err != nil {
			return err
		}
	}
	return nil
}

// gather adds the process-wide collectors to this instance's. Two names exist
// in both, with different labels, which one scrape may not contain; the
// instance's own metric wins.
func (m *Metrics) gather() ([]*dto.MetricFamily, error) {
	families, err := m.registry.Gather()
	if err != nil {
		return nil, err
	}
	process, err := prometheus.DefaultGatherer.Gather()
	if err != nil {
		return nil, err
	}
	own := make(map[string]bool, len(families))
	for _, f := range families {
		own[f.GetName()] = true
	}
	for _, f := range process {
		if !own[f.GetName()] {
			families = append(families, f)
		}
	}
	return families, nil
}

func (m *Metrics) Middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		recorder := &statusRecorder{ResponseWriter: w}
		next.ServeHTTP(recorder, r)
		status := recorder.status
		if status == 0 {
			status = http.StatusOK
		}
		path := r.Pattern
		if path == "" {
			path = "unmatched"
		}
		m.requests.WithLabelValues(r.Method, path, strconv.Itoa(status)).Inc()
		m.requestLatency.WithLabelValues(r.Method, path).Observe(time.Since(start).Seconds())
	})
}

type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (w *statusRecorder) WriteHeader(status int) {
	if w.status != 0 {
		return
	}
	w.status = status
	w.ResponseWriter.WriteHeader(status)
}

func (w *statusRecorder) Write(body []byte) (int, error) {
	if w.status == 0 {
		w.WriteHeader(http.StatusOK)
	}
	return w.ResponseWriter.Write(body)
}

func (w *statusRecorder) Flush() {
	if w.status == 0 {
		w.WriteHeader(http.StatusOK)
	}
	if flusher, ok := w.ResponseWriter.(http.Flusher); ok {
		flusher.Flush()
	}
}

func (w *statusRecorder) Unwrap() http.ResponseWriter { return w.ResponseWriter }

type lastPostCollector struct {
	desc *prometheus.Desc
	mu   sync.RWMutex
	last map[string]time.Time
}

func newLastPostCollector() *lastPostCollector {
	return &lastPostCollector{
		desc: prometheus.NewDesc(
			"plimsoll_supply_post_last_age_seconds",
			"Seconds since the last successful supply post for the asset.",
			[]string{"asset_sac"},
			nil,
		),
		last: make(map[string]time.Time),
	}
}

func (c *lastPostCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- c.desc
}

func (c *lastPostCollector) Collect(ch chan<- prometheus.Metric) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	now := time.Now()
	for sac, postedAt := range c.last {
		age := now.Sub(postedAt).Seconds()
		if age < 0 {
			age = 0
		}
		ch <- prometheus.MustNewConstMetric(c.desc, prometheus.GaugeValue, age, sac)
	}
}

func (c *lastPostCollector) set(sac string, at time.Time) {
	c.mu.Lock()
	c.last[sac] = at
	c.mu.Unlock()
}
