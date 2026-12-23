package api

import (
	"crypto/sha256"
	"encoding/hex"
	"math"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Default rate limits applied when a limiter is configured without explicit
// values. They are deliberately generous for legitimate API use while still
// bounding abusive traffic from one address or key.
const (
	DefaultRateLimitPerIP  = 120
	DefaultRateLimitPerKey = 600
	DefaultRateLimitWindow = time.Minute
)

// RateLimitConfig controls a RateLimiter.
//
// PerIP and PerKey are the maximum number of requests allowed per Window.
// Zero disables that bucket. Requests carrying an API key are limited by
// PerKey and have an independent quota from every other key; requests without
// one are limited by PerIP. Window defaults to DefaultRateLimitWindow, and a
// nil Now uses time.Now.
type RateLimitConfig struct {
	PerIP  int
	PerKey int
	Window time.Duration
	Now    func() time.Time
}

type rateBucket struct {
	start time.Time
	count int
}

// RateLimiter is an in-process fixed-window rate limiter used by the HTTP
// middleware. It is safe for concurrent use. One instance holds the quota
// state of one service process; separate instances keep independent quotas.
type RateLimiter struct {
	cfg RateLimitConfig

	mu          sync.Mutex
	buckets     map[string]*rateBucket
	lastCleanup time.Time
}

// NewRateLimiter returns a limiter with cfg applied and defaults filled in.
func NewRateLimiter(cfg RateLimitConfig) *RateLimiter {
	if cfg.Window <= 0 {
		cfg.Window = DefaultRateLimitWindow
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	return &RateLimiter{
		cfg:         cfg,
		buckets:     make(map[string]*rateBucket),
		lastCleanup: cfg.Now(),
	}
}

// Middleware wraps next with rate limiting. Allowed requests continue to next
// with X-RateLimit-* and RateLimit-* headers attached. Rejected requests get
// 429 Too Many Requests with the same headers, Retry-After and the standard
// structured error body.
func (l *RateLimiter) Middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		now := l.cfg.Now()
		scope, bucketKey, limit := l.bucketFor(r)
		if limit <= 0 {
			next.ServeHTTP(w, r)
			return
		}
		allowed, remaining, reset, err := l.allow(scope, bucketKey, limit, now)
		if err != nil {
			writeError(w, http.StatusInternalServerError, codeInternal, "internal error")
			return
		}
		if remaining < 0 {
			remaining = 0
		}
		resetSeconds := int64(math.Ceil(reset.Seconds()))
		if resetSeconds < 0 {
			resetSeconds = 0
		}
		setRateLimitHeaders(w.Header(), limit, remaining, resetSeconds, now.Add(reset).Unix())
		if !allowed {
			retryAfter := resetSeconds
			if retryAfter < 1 {
				retryAfter = 1
			}
			w.Header().Set("Retry-After", strconv.FormatInt(retryAfter, 10))
			writeError(w, http.StatusTooManyRequests, codeRateLimited, "rate limit exceeded")
			return
		}
		next.ServeHTTP(w, r)
	})
}

// Handler is an alias for Middleware.
func (l *RateLimiter) Handler(next http.Handler) http.Handler {
	return l.Middleware(next)
}

// RateLimitMiddleware wraps next with limiter. A nil limiter leaves next
// unchanged.
func RateLimitMiddleware(limiter *RateLimiter, next http.Handler) http.Handler {
	if limiter == nil {
		return next
	}
	return limiter.Middleware(next)
}

func setRateLimitHeaders(h http.Header, limit, remaining int, resetSeconds, resetUnix int64) {
	h.Set("RateLimit-Limit", strconv.Itoa(limit))
	h.Set("RateLimit-Remaining", strconv.Itoa(remaining))
	h.Set("RateLimit-Reset", strconv.FormatInt(resetSeconds, 10))
	h.Set("X-RateLimit-Limit", strconv.Itoa(limit))
	h.Set("X-RateLimit-Remaining", strconv.Itoa(remaining))
	h.Set("X-RateLimit-Reset", strconv.FormatInt(resetUnix, 10))
}

func (l *RateLimiter) bucketFor(r *http.Request) (scope, key string, limit int) {
	if apiKey := requestAPIKey(r); apiKey != "" && l.cfg.PerKey > 0 {
		sum := sha256.Sum256([]byte(apiKey))
		return "key", hex.EncodeToString(sum[:]), l.cfg.PerKey
	}
	if l.cfg.PerIP > 0 {
		return "ip", clientIP(r), l.cfg.PerIP
	}
	return "", "", 0
}

func requestAPIKey(r *http.Request) string {
	if key := strings.TrimSpace(r.Header.Get("X-Api-Key")); key != "" {
		return key
	}
	auth := strings.TrimSpace(r.Header.Get("Authorization"))
	if len(auth) > len("Bearer ") && strings.EqualFold(auth[:len("Bearer ")], "Bearer ") {
		if key := strings.TrimSpace(auth[len("Bearer "):]); key != "" {
			return key
		}
	}
	return ""
}

// clientIP returns the client address used for the per-IP bucket. It honours
// the left-most X-Forwarded-For entry and X-Real-IP when present, which is how
// the service sees clients behind the hosting reverse proxy, and otherwise uses
// the socket address.
func clientIP(r *http.Request) string {
	if xff := r.Header.Get("X-Forwarded-For"); xff != "" {
		first, _, _ := strings.Cut(xff, ",")
		if ip := strings.TrimSpace(first); ip != "" {
			return ip
		}
	}
	if ip := strings.TrimSpace(r.Header.Get("X-Real-IP")); ip != "" {
		return ip
	}
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err == nil && host != "" {
		return host
	}
	return r.RemoteAddr
}

func (l *RateLimiter) allow(scope, key string, limit int, now time.Time) (bool, int, time.Duration, error) {
	l.mu.Lock()
	defer l.mu.Unlock()

	// Periodically drop expired buckets so a stream of unique addresses or keys
	// cannot grow the map without bound.
	if now.Sub(l.lastCleanup) >= l.cfg.Window {
		for k, b := range l.buckets {
			if now.Sub(b.start) >= l.cfg.Window {
				delete(l.buckets, k)
			}
		}
		l.lastCleanup = now
	}

	fullKey := scope + ":" + key
	b := l.buckets[fullKey]
	if b == nil {
		b = &rateBucket{start: now}
		l.buckets[fullKey] = b
	} else if now.Sub(b.start) >= l.cfg.Window {
		b.start = now
		b.count = 0
	}
	reset := l.cfg.Window - now.Sub(b.start)
	if reset < 0 {
		reset = 0
	}
	if b.count >= limit {
		return false, 0, reset, nil
	}
	b.count++
	return true, limit - b.count, reset, nil
}
