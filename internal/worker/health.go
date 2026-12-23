package worker

import (
	"sort"
	"sync"
	"time"
)

// EndpointHealth tracks latency and error rate for an RPC endpoint.
type EndpointHealth struct {
	URL          string
	mu           sync.Mutex
	TotalReqs    uint64
	ErrorReqs    uint64
	TotalLatency time.Duration
	LastDuration time.Duration
}

// Score computes a weight or score for the endpoint. Lower score or higher score depending on convention;
// here we define health score where lower latency and lower error rate yield a better score.
func (e *EndpointHealth) Score() float64 {
	e.mu.Lock()
	defer e.mu.Unlock()

	if e.TotalReqs == 0 {
		return 1.0
	}
	errorRate := float64(e.ErrorReqs) / float64(e.TotalReqs)
	avgLatency := float64(e.TotalLatency) / float64(e.TotalReqs)
	// Simple heuristic: score = (1.0 + avgLatency_ms) * (1.0 + errorRate * 10)
	// Lower is better (more healthy).
	ms := avgLatency / float64(time.Millisecond)
	return (1.0 + ms) * (1.0 + errorRate*100.0)
}

func (e *EndpointHealth) Record(duration time.Duration, err error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.TotalReqs++
	e.TotalLatency += duration
	e.LastDuration = duration
	if err != nil {
		e.ErrorReqs++
	}
}

// HealthRegistry manages multiple endpoint health scorers.
type HealthRegistry struct {
	mu        sync.Mutex
	endpoints map[string]*EndpointHealth
}

func NewHealthRegistry(urls []string) *HealthRegistry {
	m := make(map[string]*EndpointHealth, len(urls))
	for _, u := range urls {
		m[u] = &EndpointHealth{URL: u}
	}
	return &HealthRegistry{endpoints: m}
}

func (h *HealthRegistry) Record(url string, duration time.Duration, err error) {
	h.mu.Lock()
	e, ok := h.endpoints[url]
	if !ok {
		e = &EndpointHealth{URL: url}
		h.endpoints[url] = e
	}
	h.mu.Unlock()
	e.Record(duration, err)
}

// BestEndpoints returns the list of URLs sorted by health score (best/lowest score first).
func (h *HealthRegistry) BestEndpoints() []string {
	h.mu.Lock()
	list := make([]*EndpointHealth, 0, len(h.endpoints))
	for _, e := range h.endpoints {
		list = append(list, e)
	}
	h.mu.Unlock()

	sort.Slice(list, func(i, j int) bool {
		return list[i].Score() < list[j].Score()
	})

	res := make([]string, len(list))
	for i, e := range list {
		res[i] = e.URL
	}
	return res
}
