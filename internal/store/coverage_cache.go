package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/coverage"
)

const (
	coverageCacheEpochKey = "plimsoll:coverage:v1:epoch"
	coverageCacheKeyBase  = "plimsoll:coverage:v1:data:"
	// defaultCoverageCacheTTL bounds how long stale entries can survive after
	// TTL expiry; writes that go through the indexer invalidate them earlier
	// by bumping the epoch.
	defaultCoverageCacheTTL       = 30 * time.Second
	coverageCacheOperationTimeout = 250 * time.Millisecond
)

// coverageCache is a Redis read-through cache for the hot latest-coverage
// reads. Entries live under an epoch prefix so one INCR invalidates every
// cached asset after any write, including writes made by another indexer
// instance sharing the same Redis.
type coverageCache struct {
	client *redis.Client
	ttl    time.Duration
	log    *slog.Logger
}

// EnableCoverageCache connects the store to Redis for hot coverage-status
// reads. REDIS_URL may be empty to leave the cache disabled. A connection
// failure is returned to the caller, which can log it and continue without the
// cache; runtime cache errors never fail a read or write and fall back to
// Postgres.
func (s *Store) EnableCoverageCache(ctx context.Context, rawURL string, ttl time.Duration, log *slog.Logger) error {
	rawURL = strings.TrimSpace(rawURL)
	if rawURL == "" {
		return nil
	}
	opts, err := redis.ParseURL(rawURL)
	if err != nil {
		return fmt.Errorf("parse redis url: %w", err)
	}
	// The cache is an optimization, not a dependency: bound every operation so
	// a slow or unreachable Redis cannot hold up an API request.
	opts.DialTimeout = 2 * time.Second
	opts.ReadTimeout = coverageCacheOperationTimeout
	opts.WriteTimeout = coverageCacheOperationTimeout
	opts.PoolTimeout = time.Second
	opts.MaxRetries = 1
	if ttl <= 0 {
		ttl = defaultCoverageCacheTTL
	}
	if log == nil {
		log = slog.Default()
	}
	client := redis.NewClient(opts)
	pingCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if err := client.Ping(pingCtx).Err(); err != nil {
		_ = client.Close()
		return fmt.Errorf("ping redis: %w", err)
	}
	s.cacheMu.Lock()
	old := s.cache
	s.cache = &coverageCache{client: client, ttl: ttl, log: log}
	s.cacheMu.Unlock()
	if old != nil {
		_ = old.client.Close()
	}
	return nil
}

func (s *Store) coverageCache() *coverageCache {
	s.cacheMu.RLock()
	defer s.cacheMu.RUnlock()
	return s.cache
}

// invalidateCoverageCache bumps the cache epoch so every reader, on this
// instance or another sharing the Redis, misses the old entries. Failure is
// only logged: the TTL still bounds any stale result.
func (s *Store) invalidateCoverageCache(ctx context.Context) {
	c := s.coverageCache()
	if c == nil {
		return
	}
	// A request or worker context may be canceled right after a commit; use a
	// short background context so the invalidation still reaches Redis.
	bg, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
	defer cancel()
	if err := c.client.Incr(bg, coverageCacheEpochKey).Err(); err != nil {
		c.log.Debug("invalidate coverage cache", "err", err)
	}
}

// ---- cached read wrappers -------------------------------------------------

// LatestSupply returns nil when nothing has been posted.
func (s *Store) LatestSupply(ctx context.Context, sac string) (*coverage.Supply, error) {
	if s.coverageCache() == nil {
		return s.latestSupplyDB(ctx, sac)
	}
	supplies, err := s.LatestSupplies(ctx, []string{sac})
	if err != nil {
		return nil, err
	}
	return supplies[sac], nil
}

// LatestSupplies returns the newest supply snapshot for each requested SAC.
func (s *Store) LatestSupplies(ctx context.Context, sacs []string) (map[string]*coverage.Supply, error) {
	if s.coverageCache() == nil {
		return s.latestSuppliesDB(ctx, sacs)
	}
	data, err := s.BatchCoverage(ctx, sacs)
	if err != nil {
		return nil, err
	}
	out := make(map[string]*coverage.Supply, len(data))
	for sac, d := range data {
		if d.Supply != nil {
			out[sac] = d.Supply
		}
	}
	return out, nil
}

// LatestReportsBySAC returns the newest report for each tier of each requested SAC.
func (s *Store) LatestReportsBySAC(ctx context.Context, sacs []string) (map[string]map[uint32]coverage.Report, error) {
	if s.coverageCache() == nil {
		return s.latestReportsBySACDB(ctx, sacs)
	}
	data, err := s.BatchCoverage(ctx, sacs)
	if err != nil {
		return nil, err
	}
	out := make(map[string]map[uint32]coverage.Report, len(data))
	for sac, d := range data {
		reports := make(map[uint32]coverage.Report, len(d.Reports))
		for tier, rep := range d.Reports {
			reports[tier] = rep
		}
		out[sac] = reports
	}
	return out, nil
}

// LatestReports returns the newest report (by as_of) for each tier.
func (s *Store) LatestReports(ctx context.Context, sac string) (map[uint32]coverage.Report, error) {
	if s.coverageCache() == nil {
		return s.latestReportsDB(ctx, sac)
	}
	bySAC, err := s.LatestReportsBySAC(ctx, []string{sac})
	if err != nil {
		return nil, err
	}
	if reports, ok := bySAC[sac]; ok {
		return reports, nil
	}
	return map[uint32]coverage.Report{}, nil
}

// BatchCoverage returns the latest supply and reserve reports for each SAC.
// With Redis enabled the per-asset coverage entries are read through the cache
// and only missing SACs are queried from Postgres in one batch.
func (s *Store) BatchCoverage(ctx context.Context, sacs []string) (map[string]CoverageData, error) {
	c := s.coverageCache()
	if c == nil {
		return s.batchCoverageDB(ctx, sacs)
	}
	if len(sacs) == 0 {
		return map[string]CoverageData{}, nil
	}

	unique := uniqueStrings(sacs)
	found, missing, epoch, ok := c.load(ctx, unique)
	if !ok {
		return s.batchCoverageDB(ctx, sacs)
	}
	if len(missing) > 0 {
		loaded, err := s.batchCoverageDB(ctx, missing)
		if err != nil {
			return nil, err
		}
		c.store(ctx, epoch, loaded)
		for sac, data := range loaded {
			found[sac] = data
		}
	}
	out := make(map[string]CoverageData, len(unique))
	for _, sac := range unique {
		data, ok := found[sac]
		if !ok {
			data = CoverageData{Reports: map[uint32]coverage.Report{}}
		}
		if data.Reports == nil {
			data.Reports = map[uint32]coverage.Report{}
		}
		out[sac] = data
	}
	return out, nil
}

func uniqueStrings(in []string) []string {
	seen := make(map[string]bool, len(in))
	out := make([]string, 0, len(in))
	for _, v := range in {
		if seen[v] {
			continue
		}
		seen[v] = true
		out = append(out, v)
	}
	return out
}

// ---- Redis encoding -------------------------------------------------------

type coverageCacheWire struct {
	Supply  *supplyCacheWire  `json:"supply,omitempty"`
	Reports []reportCacheWire `json:"reports,omitempty"`
}

type supplyCacheWire struct {
	Amount          string    `json:"amount"`
	Ledger          uint32    `json:"ledger"`
	PostedAt        time.Time `json:"posted_at"`
	BreakdownHash   string    `json:"breakdown_hash"`
	Poster          string    `json:"poster"`
	TxHash          string    `json:"tx_hash"`
	Source          string    `json:"source"`
	ProtocolVersion *string   `json:"protocol_version,omitempty"`
}

type reportCacheWire struct {
	Tier            uint32    `json:"tier"`
	Amount          string    `json:"amount"`
	AsOf            time.Time `json:"as_of"`
	PostedAt        time.Time `json:"posted_at"`
	Reporter        string    `json:"reporter"`
	DocHash         string    `json:"doc_hash"`
	DocURI          string    `json:"doc_uri"`
	TxHash          string    `json:"tx_hash"`
	Source          string    `json:"source"`
	DocCheck        string    `json:"doc_check,omitempty"`
	ProtocolVersion *string   `json:"protocol_version,omitempty"`
}

func encodeCoverageCache(data CoverageData) ([]byte, error) {
	wire := coverageCacheWire{Reports: make([]reportCacheWire, 0, len(data.Reports))}
	if data.Supply != nil {
		wire.Supply = &supplyCacheWire{
			Amount:          data.Supply.Amount.String(),
			Ledger:          data.Supply.Ledger,
			PostedAt:        data.Supply.PostedAt,
			BreakdownHash:   data.Supply.BreakdownHash,
			Poster:          data.Supply.Poster,
			TxHash:          data.Supply.TxHash,
			Source:          data.Supply.Source,
			ProtocolVersion: data.Supply.ProtocolVersion,
		}
	}
	for _, tier := range []uint32{coverage.TierTranscribed, coverage.TierIssuerSigned, coverage.TierAuditorSigned} {
		rep, ok := data.Reports[tier]
		if !ok {
			continue
		}
		wire.Reports = append(wire.Reports, reportCacheWire{
			Tier:            rep.Tier,
			Amount:          rep.Amount.String(),
			AsOf:            rep.AsOf,
			PostedAt:        rep.PostedAt,
			Reporter:        rep.Reporter,
			DocHash:         rep.DocHash,
			DocURI:          rep.DocURI,
			TxHash:          rep.TxHash,
			Source:          rep.Source,
			DocCheck:        rep.DocCheck,
			ProtocolVersion: rep.ProtocolVersion,
		})
	}
	return json.Marshal(wire)
}

func decodeCoverageCache(raw string) (CoverageData, error) {
	var wire coverageCacheWire
	if err := json.Unmarshal([]byte(raw), &wire); err != nil {
		return CoverageData{}, err
	}
	data := CoverageData{Reports: make(map[uint32]coverage.Report, len(wire.Reports))}
	if wire.Supply != nil {
		amount, err := parseAmount(wire.Supply.Amount)
		if err != nil {
			return CoverageData{}, fmt.Errorf("supply amount: %w", err)
		}
		data.Supply = &coverage.Supply{
			Amount:          amount,
			Ledger:          wire.Supply.Ledger,
			PostedAt:        wire.Supply.PostedAt,
			BreakdownHash:   wire.Supply.BreakdownHash,
			Poster:          wire.Supply.Poster,
			TxHash:          wire.Supply.TxHash,
			Source:          wire.Supply.Source,
			ProtocolVersion: wire.Supply.ProtocolVersion,
		}
	}
	for _, w := range wire.Reports {
		amount, err := parseAmount(w.Amount)
		if err != nil {
			return CoverageData{}, fmt.Errorf("report tier %d amount: %w", w.Tier, err)
		}
		data.Reports[w.Tier] = coverage.Report{
			Tier:            w.Tier,
			Amount:          amount,
			AsOf:            w.AsOf,
			PostedAt:        w.PostedAt,
			Reporter:        w.Reporter,
			DocHash:         w.DocHash,
			DocURI:          w.DocURI,
			TxHash:          w.TxHash,
			Source:          w.Source,
			DocCheck:        w.DocCheck,
			ProtocolVersion: w.ProtocolVersion,
		}
	}
	return data, nil
}

func coverageCacheDataKey(epoch uint64, sac string) string {
	return fmt.Sprintf("%s%d:%s", coverageCacheKeyBase, epoch, sac)
}

// load reads the epoch and every requested asset from Redis. ok is false when
// Redis could not be read, in which case the caller queries Postgres and skips
// writing to the cache.
func (c *coverageCache) load(ctx context.Context, sacs []string) (found map[string]CoverageData, missing []string, epoch uint64, ok bool) {
	opCtx, cancel := context.WithTimeout(ctx, coverageCacheOperationTimeout)
	defer cancel()

	rawEpoch, err := c.client.Get(opCtx, coverageCacheEpochKey).Uint64()
	switch {
	case errors.Is(err, redis.Nil):
		// No epoch yet means no entries have been written.
	case err != nil:
		c.log.Debug("read coverage cache epoch", "err", err)
		return nil, sacs, 0, false
	default:
		epoch = rawEpoch
	}

	keys := make([]string, len(sacs))
	for i, sac := range sacs {
		keys[i] = coverageCacheDataKey(epoch, sac)
	}
	values, err := c.client.MGet(opCtx, keys...).Result()
	if err != nil {
		c.log.Debug("read coverage cache", "err", err)
		return nil, sacs, epoch, false
	}
	found = make(map[string]CoverageData, len(sacs))
	for i, v := range values {
		if v == nil {
			missing = append(missing, sacs[i])
			continue
		}
		s, ok := v.(string)
		if !ok {
			missing = append(missing, sacs[i])
			continue
		}
		data, err := decodeCoverageCache(s)
		if err != nil {
			c.log.Debug("decode coverage cache entry", "sac", sacs[i], "err", err)
			missing = append(missing, sacs[i])
			continue
		}
		found[sacs[i]] = data
	}
	return found, missing, epoch, true
}

func (c *coverageCache) store(ctx context.Context, epoch uint64, data map[string]CoverageData) {
	if len(data) == 0 {
		return
	}
	opCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), coverageCacheOperationTimeout)
	defer cancel()
	pipe := c.client.Pipeline()
	for sac, d := range data {
		raw, err := encodeCoverageCache(d)
		if err != nil {
			c.log.Debug("encode coverage cache entry", "sac", sac, "err", err)
			continue
		}
		pipe.Set(opCtx, coverageCacheDataKey(epoch, sac), raw, c.ttl)
	}
	if _, err := pipe.Exec(opCtx); err != nil && !errors.Is(err, redis.Nil) {
		c.log.Debug("write coverage cache", "err", err)
	}
}
