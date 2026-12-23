package config

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/stellar/go-stellar-sdk/keypair"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/secrets"
)

func TestEnvExampleDocumentsLoadVariables(t *testing.T) {
	configSource, err := os.ReadFile("config.go")
	if err != nil {
		t.Fatalf("read go: %v", err)
	}
	envExample, err := os.ReadFile("../../.env.example")
	if err != nil {
		t.Fatalf("read .env.example: %v", err)
	}

	// Every variable the indexer reads has an underscore except PORT and
	// NETWORK; requiring one keeps the report's column headings out.
	codeNames := regexp.MustCompile(`"([A-Z][A-Z0-9]*_[A-Z0-9_]*|PORT|NETWORK|ENVIRONMENT)"`)
	documentedNames := regexp.MustCompile(`(?m)^([A-Z][A-Z0-9_]*)=`)

	documented := make(map[string]bool)
	for _, match := range documentedNames.FindAllSubmatch(envExample, -1) {
		documented[string(match[1])] = true
	}

	var missing []string
	seen := make(map[string]bool)
	for _, match := range codeNames.FindAllSubmatch(configSource, -1) {
		name := string(match[1])
		if !seen[name] && !documented[name] {
			missing = append(missing, name)
		}
		seen[name] = true
	}
	sort.Strings(missing)

	if len(missing) > 0 {
		t.Errorf("variables read by Load are missing from .env.example: %s", strings.Join(missing, ", "))
	}
}

func TestKeepAwakeURL(t *testing.T) {
	cases := []struct {
		explicit, render, want string
	}{
		{"", "", ""},
		{"", "https://plimsoll-indexer.onrender.com", "https://plimsoll-indexer.onrender.com/healthz"},
		{"", "https://x.onrender.com/", "https://x.onrender.com/healthz"},
		{"https://example.org/ping", "https://x.onrender.com", "https://example.org/ping"},
		{"none", "https://x.onrender.com", ""},
	}
	for _, c := range cases {
		if got := keepAwakeURL(c.explicit, c.render); got != c.want {
			t.Errorf("keepAwakeURL(%q, %q) = %q, want %q", c.explicit, c.render, got, c.want)
		}
	}
}

const testContract = "CCHPT4TEJDPZQDSUVW3NP6A35ROGV4WEFZKT45SKWYCFZSUB7R5HIM7S"

func setBase(t *testing.T) {
	t.Helper()
	for _, k := range []string{
		"NETWORK", "STELLAR_RPC_URL", "RPC_URL", "RPC_URLS", "STELLAR_RPC_URLS",
		"HORIZON_URL", "STELLAR_NETWORK_PASSPHRASE",
		"WEBHOOK_ADMIN_TOKEN", "WEBHOOK_API_KEYS", "WEBHOOK_ENCRYPTION_KEY", "WEBHOOK_SIGNING_SECRET",
		"SECRETS_PROVIDER", "SUPPLY_POSTER_SECRET", "SUPPLY_POSTER_SECRET_FILE",
		"SUPPLY_POSTER_SECRET_NAME", "DATABASE_PASSWORD_SECRET_NAME",
		"DATABASE_READ_REPLICA_URL", "DATABASE_READ_REPLICA_PASSWORD_SECRET_NAME",
		"METRICS_ENABLED", "LOG_LEVEL", "LOG_LEVEL_API", "LOG_LEVEL_WORKER", "LOG_LEVEL_INGEST",
		"COVERAGE_GAP_LEDGERS",
		"RATE_LIMIT_ENABLED", "RATE_LIMITING_ENABLED",
		"RATE_LIMIT_PER_IP", "RATE_LIMIT_IP", "RATE_LIMIT_REQUESTS_PER_IP",
		"RATE_LIMIT_IP_RPM", "RATE_LIMIT_PER_IP_RPM", "RATE_LIMIT_IP_PER_MINUTE",
		"RATE_LIMIT_PER_IP_PER_MINUTE", "RATE_LIMIT_MAX_PER_IP",
		"RATE_LIMIT_PER_KEY", "RATE_LIMIT_KEY", "RATE_LIMIT_REQUESTS_PER_KEY",
		"RATE_LIMIT_KEY_RPM", "RATE_LIMIT_PER_KEY_RPM", "RATE_LIMIT_KEY_PER_MINUTE",
		"RATE_LIMIT_PER_KEY_PER_MINUTE", "RATE_LIMIT_MAX_PER_KEY",
		"RATE_LIMIT_WINDOW", "RATE_LIMIT_PERIOD",
	} {
		t.Setenv(k, "")
	}
	t.Setenv("DATABASE_URL", "postgres://x")
	t.Setenv("COVERAGE_LEDGER_ID", testContract)
	t.Setenv("REPORTER_REGISTRY_ID", testContract)
}

func TestRateLimitConfiguration(t *testing.T) {
	setBase(t)
	got, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if !got.RateLimitEnabled || got.RateLimitPerIP != 120 || got.RateLimitPerKey != 600 ||
		got.RateLimitWindow != time.Minute {
		t.Fatalf("rate limit defaults = enabled:%v perIP:%d perKey:%d window:%s",
			got.RateLimitEnabled, got.RateLimitPerIP, got.RateLimitPerKey, got.RateLimitWindow)
	}

	setBase(t)
	t.Setenv("RATE_LIMIT_ENABLED", "false")
	t.Setenv("RATE_LIMIT_PER_IP", "5")
	t.Setenv("RATE_LIMIT_PER_KEY", "0")
	t.Setenv("RATE_LIMIT_WINDOW", "30s")
	got, err = Load()
	if err != nil {
		t.Fatal(err)
	}
	if got.RateLimitEnabled || got.RateLimitPerIP != 5 || got.RateLimitPerKey != 0 ||
		got.RateLimitWindow != 30*time.Second {
		t.Fatalf("custom rate limits = %+v", got)
	}

	setBase(t)
	t.Setenv("RATE_LIMIT_IP", "7")
	t.Setenv("RATE_LIMIT_KEY_RPM", "70")
	got, err = Load()
	if err != nil {
		t.Fatal(err)
	}
	if got.RateLimitPerIP != 7 || got.RateLimitPerKey != 70 {
		t.Fatalf("alias rate limits = perIP:%d perKey:%d, want 7/70", got.RateLimitPerIP, got.RateLimitPerKey)
	}

	for _, tc := range []struct{ name, value string }{
		{"RATE_LIMIT_ENABLED", "maybe"},
		{"RATE_LIMIT_PER_IP", "-1"},
		{"RATE_LIMIT_PER_KEY", "nope"},
		{"RATE_LIMIT_WINDOW", "0s"},
		{"RATE_LIMIT_WINDOW", "soon"},
	} {
		t.Run(tc.name+"="+tc.value, func(t *testing.T) {
			setBase(t)
			t.Setenv(tc.name, tc.value)
			if _, err := Load(); err == nil || !strings.Contains(err.Error(), tc.name) {
				t.Fatalf("Load() error = %v, want error naming %s", err, tc.name)
			}
		})
	}
}

func TestCoverageGapLedgerThreshold(t *testing.T) {
	setBase(t)
	got, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if got.CoverageGapLedgers != 100 {
		t.Fatalf("default coverage gap threshold = %d, want 100", got.CoverageGapLedgers)
	}

	t.Setenv("COVERAGE_GAP_LEDGERS", "250")
	got, err = Load()
	if err != nil || got.CoverageGapLedgers != 250 {
		t.Fatalf("custom coverage gap threshold = %d, err = %v", got.CoverageGapLedgers, err)
	}

	for _, invalid := range []string{"0", "-1", "4294967296", "nope"} {
		t.Run(invalid, func(t *testing.T) {
			setBase(t)
			t.Setenv("COVERAGE_GAP_LEDGERS", invalid)
			if _, err := Load(); err == nil || !strings.Contains(err.Error(), "COVERAGE_GAP_LEDGERS") {
				t.Fatalf("Load() error = %v, want invalid threshold error", err)
			}
		})
	}
}

func TestWebhookConfigurationMustBeComplete(t *testing.T) {
	setBase(t)
	t.Setenv("WEBHOOK_ADMIN_TOKEN", "admin")
	if _, err := Load(); err == nil || !strings.Contains(err.Error(), "neither WEBHOOK_ENCRYPTION_KEY nor WEBHOOK_SIGNING_SECRET") {
		t.Fatalf("want an unusable admin token error, got %v", err)
	}

	setBase(t)
	t.Setenv("WEBHOOK_ENCRYPTION_KEY", "not-base64")
	if _, err := Load(); err == nil || !strings.Contains(err.Error(), "must be configured together") {
		t.Fatalf("want paired webhook configuration error, got %v", err)
	}

	setBase(t)
	t.Setenv("WEBHOOK_ADMIN_TOKEN", "admin")
	t.Setenv("WEBHOOK_ENCRYPTION_KEY", "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=")
	if _, err := Load(); err != nil {
		t.Fatalf("valid webhook configuration: %v", err)
	}

	t.Setenv("WEBHOOK_ENCRYPTION_KEY", "short")
	if _, err := Load(); err == nil || !strings.Contains(err.Error(), "32-byte key") {
		t.Fatalf("want invalid key error, got %v", err)
	}
}

func TestWebhookAPIKeys(t *testing.T) {
	setBase(t)
	t.Setenv("WEBHOOK_ADMIN_TOKEN", "admin")
	t.Setenv("WEBHOOK_ENCRYPTION_KEY", "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=")
	t.Setenv("WEBHOOK_API_KEYS", " client-one ,client-two")
	got, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if len(got.WebhookAPIKeys) != 2 || got.WebhookAPIKeys[0] != "client-one" || got.WebhookAPIKeys[1] != "client-two" {
		t.Fatalf("WebhookAPIKeys = %q", got.WebhookAPIKeys)
	}

	for _, raw := range []string{"client-one,,client-two", "same,same", "admin"} {
		t.Setenv("WEBHOOK_API_KEYS", raw)
		if _, err := Load(); err == nil || !strings.Contains(err.Error(), "WEBHOOK_API_KEYS") {
			t.Errorf("WEBHOOK_API_KEYS=%q: want validation error, got %v", raw, err)
		}
	}

	setBase(t)
	t.Setenv("WEBHOOK_API_KEYS", "client-one")
	if _, err := Load(); err == nil || !strings.Contains(err.Error(), "requires WEBHOOK_ADMIN_TOKEN") {
		t.Fatalf("API keys without webhook management config: %v", err)
	}
}

func TestNetworkPresets(t *testing.T) {
	cases := []struct {
		network, rpc, horizon, pass string
	}{
		{"", TestnetRPC, TestnetHorizon, TestnetPassphrase},
		{"testnet", TestnetRPC, TestnetHorizon, TestnetPassphrase},
		{"TestNet", TestnetRPC, TestnetHorizon, TestnetPassphrase},
		{"standalone", StandaloneRPC, StandaloneHorizon, StandalonePassphrase},
	}
	for _, c := range cases {
		setBase(t)
		t.Setenv("NETWORK", c.network)
		got, err := Load()
		if err != nil {
			t.Fatalf("NETWORK=%q: %v", c.network, err)
		}
		if got.RPCURL != c.rpc || got.HorizonURL != c.horizon || got.NetworkPassphrase != c.pass {
			t.Errorf("NETWORK=%q: got %q %q %q", c.network, got.RPCURL, got.HorizonURL, got.NetworkPassphrase)
		}
	}
}

func TestMultiNetwork(t *testing.T) {
	setBase(t)
	// Provide RPC for mainnet since it has no default RPCURL in presets
	t.Setenv("STELLAR_RPC_URL", "https://rpc.mainnet.example.org")
	t.Setenv("NETWORK", "testnet,mainnet")
	got, err := Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if len(got.Networks) != 2 || got.Networks[0] != "testnet" || got.Networks[1] != "mainnet" {
		t.Errorf("Networks = %v, want [testnet, mainnet]", got.Networks)
	}
	if got.Network != "testnet" {
		t.Errorf("Network = %q, want testnet", got.Network)
	}
}

func TestNetworkPresetOverrides(t *testing.T) {
	setBase(t)
	t.Setenv("NETWORK", "standalone")
	t.Setenv("STELLAR_RPC_URL", "http://rpc:9000/")
	t.Setenv("HORIZON_URL", "http://horizon:9001/")
	t.Setenv("STELLAR_NETWORK_PASSPHRASE", "custom")
	got, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if got.RPCURL != "http://rpc:9000/" || got.HorizonURL != "http://horizon:9001" || got.NetworkPassphrase != "custom" {
		t.Errorf("overrides ignored: %+v", got)
	}
	if got.Network != "standalone" {
		t.Errorf("Network = %q", got.Network)
	}
}

func TestMainnetNeedsRPC(t *testing.T) {
	setBase(t)
	t.Setenv("NETWORK", "mainnet")
	if _, err := Load(); err == nil || !strings.Contains(err.Error(), "STELLAR_RPC_URL is required") {
		t.Fatalf("want missing RPC error, got %v", err)
	}
	t.Setenv("STELLAR_RPC_URL", "https://rpc.example.org")
	got, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if got.HorizonURL != MainnetHorizon || got.NetworkPassphrase != MainnetPassphrase {
		t.Errorf("mainnet defaults: %+v", got)
	}
}

func TestUnknownNetwork(t *testing.T) {
	setBase(t)
	t.Setenv("NETWORK", "futurenet")
	if _, err := Load(); err == nil || !strings.Contains(err.Error(), "NETWORK") {
		t.Fatalf("want unknown network error, got %v", err)
	}
}

func TestMultipleRPCURLs(t *testing.T) {
	setBase(t)
	t.Setenv("RPC_URLS", " https://rpc1.example.org , https://rpc2.example.org/rpc,https://rpc3.example.org ")
	got, err := Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	want := []string{
		"https://rpc1.example.org",
		"https://rpc2.example.org/rpc",
		"https://rpc3.example.org",
	}
	if len(got.RPCURLs) != len(want) {
		t.Fatalf("got %d URLs, want %d: %v", len(got.RPCURLs), len(want), got.RPCURLs)
	}
	for i, u := range want {
		if got.RPCURLs[i] != u {
			t.Errorf("RPCURLs[%d] = %q, want %q", i, got.RPCURLs[i], u)
		}
	}
	if got.RPCURL != want[0] {
		t.Errorf("RPCURL = %q, want %q", got.RPCURL, want[0])
	}
}

func TestSingleRPCURLFallback(t *testing.T) {
	cases := []struct {
		envKey, url string
	}{
		{"RPC_URL", "https://single-rpc.example.org"},
		{"STELLAR_RPC_URL", "https://stellar-rpc.example.org"},
	}
	for _, tc := range cases {
		setBase(t)
		t.Setenv(tc.envKey, tc.url)
		got, err := Load()
		if err != nil {
			t.Fatalf("%s: %v", tc.envKey, err)
		}
		if got.RPCURL != tc.url {
			t.Errorf("%s: RPCURL = %q, want %q", tc.envKey, got.RPCURL, tc.url)
		}
		if len(got.RPCURLs) != 1 || got.RPCURLs[0] != tc.url {
			t.Errorf("%s: RPCURLs = %v, want [%s]", tc.envKey, got.RPCURLs, tc.url)
		}
	}
}

// TestLoadDefaults verifies that all optional fields carry their documented
// defaults when only the required variables are set.
func TestLoadDefaults(t *testing.T) {
	setBase(t)
	got, err := Load()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got.Port != "8080" {
		t.Errorf("Port = %q, want 8080", got.Port)
	}
	if got.GRPCPort != "50051" {
		t.Errorf("GRPCPort = %q, want 50051", got.GRPCPort)
	}
	if got.LogLevel != "info" {
		t.Errorf("LogLevel = %q, want info", got.LogLevel)
	}
	if got.LogLevelAPI != "info" || got.LogLevelWorker != "info" || got.LogLevelIngest != "info" {
		t.Errorf("component log levels = (%q, %q, %q), want info", got.LogLevelAPI, got.LogLevelWorker, got.LogLevelIngest)
	}
	if len(got.CORSOrigins) != 1 || got.CORSOrigins[0] != "*" {
		t.Errorf("CORSOrigins = %v, want [*]", got.CORSOrigins)
	}
	if got.IngestInterval.String() != "10s" {
		t.Errorf("IngestInterval = %v, want 10s", got.IngestInterval)
	}
	if got.PostInterval.String() != "15m0s" {
		t.Errorf("PostInterval = %v, want 15m0s", got.PostInterval)
	}
	if got.ReconcileInterval.String() != "15m0s" {
		t.Errorf("ReconcileInterval = %v, want 15m0s", got.ReconcileInterval)
	}
	if got.RepostAfter.String() != "6h0m0s" {
		t.Errorf("RepostAfter = %v, want 6h0m0s", got.RepostAfter)
	}
	if got.TomlInterval.String() != "6h0m0s" {
		t.Errorf("TomlInterval = %v, want 6h0m0s", got.TomlInterval)
	}
	if got.KeepAwakeInterval.String() != "10m0s" {
		t.Errorf("KeepAwakeInterval = %v, want 10m0s", got.KeepAwakeInterval)
	}
	if got.ReporterInterval.String() != "5s" {
		t.Errorf("ReporterInterval = %v, want 5s", got.ReporterInterval)
	}
	if got.HTTPKeepAlive != 90*time.Second {
		t.Errorf("HTTPKeepAlive = %v, want 90s", got.HTTPKeepAlive)
	}
	if got.IngestWorkers != 2 {
		t.Errorf("IngestWorkers = %d, want 2", got.IngestWorkers)
	}
	if got.ReporterStaleThreshold.String() != "720h0m0s" {
		t.Errorf("ReporterStaleThreshold = %v, want 720h0m0s", got.ReporterStaleThreshold)
	}
	if got.ShutdownTimeout.String() != "30s" {
		t.Errorf("ShutdownTimeout = %v, want 30s", got.ShutdownTimeout)
	}
	if got.RetentionDays != 365 {
		t.Errorf("RetentionDays = %d, want 365", got.RetentionDays)
	}
	if got.Environment != "development" {
		t.Errorf("Environment = %q, want development", got.Environment)
	}
	if got.GraphQLEnabled {
		t.Error("GraphQLEnabled = true, want false by default")
	}
	if got.IsProduction() {
		t.Error("IsProduction() = true, want false by default")
	}
	if got.MetricsEnabled {
		t.Error("MetricsEnabled = true, want false by default")
	}
}

func TestLoadIngestWorkers(t *testing.T) {
	for _, value := range []string{"0", "-1", "many"} {
		t.Run(value, func(t *testing.T) {
			setBase(t)
			t.Setenv("INGEST_WORKERS", value)
			if _, err := Load(); err == nil || !strings.Contains(err.Error(), "INGEST_WORKERS") {
				t.Fatalf("want INGEST_WORKERS validation error, got %v", err)
			}
		})
	}
	setBase(t)
	t.Setenv("INGEST_WORKERS", "1")
	got, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if got.IngestWorkers != 1 {
		t.Errorf("IngestWorkers = %d, want 1", got.IngestWorkers)
	}
}

func TestLoadDatabaseReadReplica(t *testing.T) {
	setBase(t)
	t.Setenv("DATABASE_READ_REPLICA_URL", "postgresql://replica@db:5432/plimsoll")
	t.Setenv("DATABASE_READ_REPLICA_PASSWORD_SECRET_NAME", "/plimsoll/replica-db")

	got, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if got.DatabaseReadReplicaURL != "postgresql://replica@db:5432/plimsoll" ||
		got.DatabaseReadReplicaPasswordName != "/plimsoll/replica-db" {
		t.Fatalf("read replica config = %+v", got)
	}

	t.Setenv("DATABASE_READ_REPLICA_URL", "https://not-postgres.example")
	if _, err := Load(); err == nil || !strings.Contains(err.Error(), "DATABASE_READ_REPLICA_URL") {
		t.Fatalf("want invalid replica URL error, got %v", err)
	}

	setBase(t)
	t.Setenv("DATABASE_READ_REPLICA_PASSWORD_SECRET_NAME", "/plimsoll/replica-db")
	if _, err := Load(); err == nil || !strings.Contains(err.Error(), "requires DATABASE_READ_REPLICA_URL") {
		t.Fatalf("want replica password without URL error, got %v", err)
	}
}

func TestMetricsEnabledConfiguration(t *testing.T) {
	setBase(t)
	t.Setenv("METRICS_ENABLED", "true")
	got, err := Load()
	if err != nil || !got.MetricsEnabled {
		t.Fatalf("METRICS_ENABLED=true: enabled=%v err=%v", got.MetricsEnabled, err)
	}

	t.Setenv("METRICS_ENABLED", "maybe")
	if _, err := Load(); err == nil || !strings.Contains(err.Error(), "METRICS_ENABLED") {
		t.Fatalf("want invalid boolean error, got %v", err)
	}
}

// TestLoadRequiredMissing checks that each required variable produces an error
// when absent, and that all missing variables are reported together.
func TestLoadRequiredMissing(t *testing.T) {
	required := []struct {
		key     string
		wantMsg string
	}{
		{"DATABASE_URL", "DATABASE_URL is required"},
		{"COVERAGE_LEDGER_ID", "COVERAGE_LEDGER_ID is required"},
		{"REPORTER_REGISTRY_ID", "REPORTER_REGISTRY_ID is required"},
	}

	// Each variable alone.
	for _, r := range required {
		t.Run(r.key, func(t *testing.T) {
			setBase(t)
			t.Setenv(r.key, "")
			_, err := Load()
			if err == nil {
				t.Fatalf("Load() = nil error, want error containing %q", r.wantMsg)
			}
			if !strings.Contains(err.Error(), r.wantMsg) {
				t.Errorf("error = %q, want it to contain %q", err.Error(), r.wantMsg)
			}
		})
	}

	// All required variables absent at once — all messages must appear together.
	t.Run("all_missing", func(t *testing.T) {
		setBase(t)
		t.Setenv("DATABASE_URL", "")
		t.Setenv("COVERAGE_LEDGER_ID", "")
		t.Setenv("REPORTER_REGISTRY_ID", "")
		_, err := Load()
		if err == nil {
			t.Fatal("Load() = nil error, want combined error")
		}
		for _, r := range required {
			if !strings.Contains(err.Error(), r.wantMsg) {
				t.Errorf("combined error missing %q: %v", r.wantMsg, err)
			}
		}
	})
}

// TestLoadBadDurations checks that each malformed duration variable is reported.
func TestLoadBadDurations(t *testing.T) {
	durationVars := []string{
		"INGEST_INTERVAL",
		"POST_INTERVAL",
		"RECONCILE_INTERVAL",
		"REPOST_AFTER",
		"TOML_INTERVAL",
		"WEBHOOK_INTERVAL",
		"KEEP_AWAKE_INTERVAL",
		"REPORTER_INTERVAL",
		"HTTP_KEEPALIVE_TIMEOUT",
		"REPORTER_STALE_THRESHOLD",
	}
	for _, v := range durationVars {
		t.Run(v, func(t *testing.T) {
			setBase(t)
			t.Setenv(v, "notaduration")
			_, err := Load()
			if err == nil {
				t.Fatalf("Load() = nil error with bad %s", v)
			}
			if !strings.Contains(err.Error(), v) {
				t.Errorf("error = %q, want it to mention %q", err.Error(), v)
			}
		})
	}
}

// TestWebhookConfig checks that the admin token and signing secret are only
// accepted together, and that the notifier interval has a default.
func TestWebhookConfig(t *testing.T) {
	setBase(t)
	t.Setenv("WEBHOOK_ADMIN_TOKEN", "token")
	t.Setenv("WEBHOOK_SIGNING_SECRET", "")
	if _, err := Load(); err == nil || !strings.Contains(err.Error(), "neither WEBHOOK_ENCRYPTION_KEY nor WEBHOOK_SIGNING_SECRET") {
		t.Fatalf("want a half-configured webhook error, got %v", err)
	}

	t.Setenv("WEBHOOK_ADMIN_TOKEN", "")
	t.Setenv("WEBHOOK_SIGNING_SECRET", "secret")
	if _, err := Load(); err == nil || !strings.Contains(err.Error(), "WEBHOOK_ADMIN_TOKEN and WEBHOOK_SIGNING_SECRET") {
		t.Fatalf("want a half-configured webhook error, got %v", err)
	}

	t.Setenv("WEBHOOK_ADMIN_TOKEN", "token")
	t.Setenv("WEBHOOK_SIGNING_SECRET", "secret")
	got, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if got.WebhookAdminToken != "token" || got.WebhookSigningSecret != "secret" {
		t.Errorf("webhook config: %+v", got)
	}
	// A signing secret alone is a complete coverage-alert setup: it does not
	// need the encryption key that TOML change subscriptions use.
	if got.WebhookEncryptionKey != "" {
		t.Errorf("WebhookEncryptionKey = %q, want empty", got.WebhookEncryptionKey)
	}
	if got.WebhookInterval.String() != "1m0s" {
		t.Errorf("WebhookInterval = %v, want 1m0s", got.WebhookInterval)
	}
}

func TestReporterStaleThresholdConfiguration(t *testing.T) {
	setBase(t)
	t.Setenv("REPORTER_STALE_THRESHOLD", "48h")
	got, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if got.ReporterStaleThreshold.String() != "48h0m0s" {
		t.Errorf("ReporterStaleThreshold = %v, want 48h0m0s", got.ReporterStaleThreshold)
	}

	t.Setenv("REPORTER_STALE_THRESHOLD", "0")
	got, err = Load()
	if err != nil {
		t.Fatal(err)
	}
	if got.ReporterStaleThreshold != 0 {
		t.Errorf("ReporterStaleThreshold = %v, want 0", got.ReporterStaleThreshold)
	}

	t.Setenv("REPORTER_STALE_THRESHOLD", "-1h")
	if _, err := Load(); err == nil || !strings.Contains(err.Error(), "must not be negative") {
		t.Fatalf("want negative threshold error, got %v", err)
	}
}

func TestReconcileIntervalCanBeDisabled(t *testing.T) {
	setBase(t)
	t.Setenv("RECONCILE_INTERVAL", "0")
	got, err := Load()
	if err != nil {
		t.Fatalf("Load() with RECONCILE_INTERVAL=0: %v", err)
	}
	if got.ReconcileInterval != 0 {
		t.Fatalf("ReconcileInterval = %v, want 0", got.ReconcileInterval)
	}

	t.Setenv("RECONCILE_INTERVAL", "-1m")
	if _, err := Load(); err == nil || !strings.Contains(err.Error(), "must not be negative") {
		t.Fatalf("negative RECONCILE_INTERVAL error = %v", err)
	}

	t.Setenv("RECONCILE_INTERVAL", "500ms")
	if _, err := Load(); err == nil || !strings.Contains(err.Error(), "at least 1s") {
		t.Fatalf("short RECONCILE_INTERVAL error = %v", err)
	}
}

// TestLoadCORSParsing checks that CORS_ORIGINS is split on commas and trimmed.
func TestLoadCORSParsing(t *testing.T) {
	cases := []struct {
		value string
		want  []string
	}{
		{"*", []string{"*"}},
		{"https://app.example.com", []string{"https://app.example.com"}},
		{"https://a.example.com,https://b.example.com", []string{"https://a.example.com", "https://b.example.com"}},
		{"  https://a.example.com ,  https://b.example.com  ", []string{"https://a.example.com", "https://b.example.com"}},
	}
	for _, c := range cases {
		t.Run(c.value, func(t *testing.T) {
			setBase(t)
			t.Setenv("CORS_ORIGINS", c.value)
			got, err := Load()
			if err != nil {
				t.Fatalf("Load() error: %v", err)
			}
			if len(got.CORSOrigins) != len(c.want) {
				t.Fatalf("CORSOrigins = %v, want %v", got.CORSOrigins, c.want)
			}
			for i, o := range got.CORSOrigins {
				if o != c.want[i] {
					t.Errorf("CORSOrigins[%d] = %q, want %q", i, o, c.want[i])
				}
			}
		})
	}
}

// TestKeepAwakeURLIntegration tests all four KEEP_AWAKE_URL cases through Load.
func TestKeepAwakeURLIntegration(t *testing.T) {
	cases := []struct {
		name           string
		keepAwake      string
		renderExternal string
		want           string
	}{
		{
			name: "neither set",
		},
		{
			name:           "render_external_url_derived",
			renderExternal: "https://plimsoll-indexer.onrender.com",
			want:           "https://plimsoll-indexer.onrender.com/healthz",
		},
		{
			name:           "explicit_overrides_render",
			keepAwake:      "https://example.org/ping",
			renderExternal: "https://x.onrender.com",
			want:           "https://example.org/ping",
		},
		{
			name:           "none_disables",
			keepAwake:      "none",
			renderExternal: "https://x.onrender.com",
			want:           "",
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			setBase(t)
			t.Setenv("KEEP_AWAKE_URL", c.keepAwake)
			t.Setenv("RENDER_EXTERNAL_URL", c.renderExternal)
			got, err := Load()
			if err != nil {
				t.Fatalf("Load() error: %v", err)
			}
			if got.KeepAwakeURL != c.want {
				t.Errorf("KeepAwakeURL = %q, want %q", got.KeepAwakeURL, c.want)
			}
		})
	}
}

func TestDecimalCheckEnabled(t *testing.T) {
	setBase(t)
	got, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if !got.DecimalCheckEnabled {
		t.Error("DecimalCheckEnabled = false by default, want true")
	}

	setBase(t)
	t.Setenv("DECIMAL_CHECK_ENABLED", "false")
	got, err = Load()
	if err != nil {
		t.Fatal(err)
	}
	if got.DecimalCheckEnabled {
		t.Error("DecimalCheckEnabled = true with DECIMAL_CHECK_ENABLED=false")
	}

	setBase(t)
	t.Setenv("DECIMAL_CHECK_ENABLED", "sometimes")
	if _, err := Load(); err == nil || !strings.Contains(err.Error(), "DECIMAL_CHECK_ENABLED") {
		t.Fatalf("want an invalid boolean error, got %v", err)
	}
}

// TestPosterSecretFromFile verifies SUPPLY_POSTER_SECRET_FILE is read and its
// trailing whitespace trimmed, as a secret mounted by Docker or Kubernetes
// typically ends in a newline.
func TestPosterSecretFromFile(t *testing.T) {
	const secret = "SDI77RAE3QGECMUTGLLQMK47XU4ENI4I364MHOYZJLFLSSOWGOV5BR4B"
	path := filepath.Join(t.TempDir(), "poster_secret")
	if err := os.WriteFile(path, []byte(secret+"\n\r\n \t"), 0o600); err != nil {
		t.Fatal(err)
	}

	setBase(t)
	t.Setenv("SUPPLY_POSTER_SECRET_FILE", path)
	got, err := Load()
	if err != nil {
		t.Fatalf("Load() error: %v", err)
	}
	if got.PosterSecret != secret {
		t.Errorf("PosterSecret = %q, want %q", got.PosterSecret, secret)
	}
	if !got.PostingEnabled() {
		t.Error("PostingEnabled() = false with SUPPLY_POSTER_SECRET_FILE set, want true")
	}
}

// TestPosterSecretBothSet verifies that supplying the secret both directly and
// through a file is a startup error rather than an arbitrary winner.
func TestPosterSecretBothSet(t *testing.T) {
	path := filepath.Join(t.TempDir(), "poster_secret")
	if err := os.WriteFile(path, []byte("SBFILE"), 0o600); err != nil {
		t.Fatal(err)
	}

	setBase(t)
	t.Setenv("SUPPLY_POSTER_SECRET", "SBENV")
	t.Setenv("SUPPLY_POSTER_SECRET_FILE", path)
	_, err := Load()
	if err == nil {
		t.Fatal("Load() = nil error with both secret variables set")
	}
	for _, want := range []string{"SUPPLY_POSTER_SECRET", "SUPPLY_POSTER_SECRET_FILE"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error = %q, want it to mention %q", err.Error(), want)
		}
	}
}

// TestReportTableListsEveryVariable checks that a valid environment still
// produces a full four-column table.
func TestReportTableListsEveryVariable(t *testing.T) {
	setBase(t)
	_, report := Validate()
	if err := report.Err(); err != nil {
		t.Fatalf("valid environment: %v", err)
	}
	table := report.Table()
	for _, want := range []string{"VARIABLE", "EXPECTED", "VALUE", "ERROR", "DATABASE_URL", "LOG_LEVEL", "RECONCILE_INTERVAL"} {
		if !strings.Contains(table, want) {
			t.Errorf("table missing %q:\n%s", want, table)
		}
	}
	for _, f := range report.Fields {
		if !strings.Contains(table, f.Name) {
			t.Errorf("table missing variable %s:\n%s", f.Name, table)
		}
		if f.Err != nil {
			t.Errorf("valid variable %s has error %v", f.Name, f.Err)
		}
	}
}

// TestPosterSecretFileMissing verifies that an unreadable secret file is
// reported at startup.
func TestPosterSecretFileMissing(t *testing.T) {
	setBase(t)
	t.Setenv("SUPPLY_POSTER_SECRET_FILE", filepath.Join(t.TempDir(), "absent"))
	_, err := Load()
	if err == nil || !strings.Contains(err.Error(), "SUPPLY_POSTER_SECRET_FILE") {
		t.Fatalf("want secret file error, got %v", err)
	}
}

// TestStringOmitsSecret verifies that formatting a Config never reveals the
// poster secret, whether it came from the environment or a file.
func TestStringOmitsSecret(t *testing.T) {
	const secret = "SDI77RAE3QGECMUTGLLQMK47XU4ENI4I364MHOYZJLFLSSOWGOV5BR4B"

	t.Run("environment", func(t *testing.T) {
		setBase(t)
		t.Setenv("SUPPLY_POSTER_SECRET", secret)
		got, err := Load()
		if err != nil {
			t.Fatal(err)
		}
		for _, format := range []string{"%v", "%+v", "%#v"} {
			if s := fmt.Sprintf(format, got); strings.Contains(s, secret) {
				t.Errorf("Config formatted with %s leaks the secret: %s", format, s)
			}
		}
	})

	t.Run("file", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "poster_secret")
		if err := os.WriteFile(path, []byte(secret+"\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		setBase(t)
		t.Setenv("SUPPLY_POSTER_SECRET_FILE", path)
		got, err := Load()
		if err != nil {
			t.Fatal(err)
		}
		if s := fmt.Sprintf("%+v", got); strings.Contains(s, secret) {
			t.Errorf("Config formatted with %%+v leaks the secret: %s", s)
		}
	})
}

// TestReportRedactsSecretValues checks that no secret reaches the table.
func TestReportRedactsSecretValues(t *testing.T) {
	setBase(t)
	secrets := []string{
		"SDI77RAE3QGECMUTGLLQMK47XU4ENI4I364MHOYZJLFLSSOWGOV5BR4B",
		"admin-token-that-must-not-leak",
		"AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=",
		"postgres://plimsoll:s3cret-password@localhost/plimsoll",
	}
	t.Setenv("SUPPLY_POSTER_SECRET", secrets[0])
	t.Setenv("WEBHOOK_ADMIN_TOKEN", secrets[1])
	t.Setenv("WEBHOOK_ENCRYPTION_KEY", secrets[2])
	t.Setenv("DATABASE_URL", secrets[3])

	_, report := Validate()
	if err := report.Err(); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	table := report.Table()
	for _, secret := range secrets {
		if strings.Contains(table, secret) {
			t.Errorf("table leaks secret %q:\n%s", secret, table)
		}
	}
	if !strings.Contains(table, "<redacted>") {
		t.Errorf("table has no <redacted> marker:\n%s", table)
	}
}

// TestReportCollectsEveryProblem checks that every invalid variable is
// reported in one pass, in both the table and the joined error.
func TestReportCollectsEveryProblem(t *testing.T) {
	setBase(t)
	for _, k := range []string{"DATABASE_URL", "COVERAGE_LEDGER_ID", "REPORTER_REGISTRY_ID"} {
		t.Setenv(k, "")
	}
	t.Setenv("PORT", "nope")
	t.Setenv("INGEST_INTERVAL", "10")
	t.Setenv("LOG_LEVEL", "verbose")
	t.Setenv("CORS_ORIGINS", " ")
	t.Setenv("MAX_FEE_STROOPS", "-1")

	_, report := Validate()
	if report.OK() {
		t.Fatal("Validate() = valid report, want errors")
	}
	table := report.Table()
	want := []string{
		"DATABASE_URL is required",
		"COVERAGE_LEDGER_ID is required",
		"REPORTER_REGISTRY_ID is required",
		"PORT",
		"INGEST_INTERVAL",
		"LOG_LEVEL",
		"CORS_ORIGINS has no origins",
		"MAX_FEE_STROOPS",
	}
	joined := report.Err().Error()
	for _, w := range want {
		if !strings.Contains(table, w) {
			t.Errorf("table missing %q:\n%s", w, table)
		}
		if !strings.Contains(joined, w) {
			t.Errorf("error missing %q: %v", w, report.Err())
		}
	}
}

// TestValidateRejectsBadOptionalValues checks the optional variables are
// type-checked, not just the required ones.
func TestValidateRejectsBadOptionalValues(t *testing.T) {
	cases := []struct {
		name, value, want string
	}{
		{"PORT", "70000", "PORT"},
		{"GRPC_PORT", "70000", "GRPC_PORT"},
		{"GRPC_PORT", "nope", "GRPC_PORT"},
		{"STELLAR_RPC_URL", "not-a-url", "STELLAR_RPC_URL"},
		{"HORIZON_CHECK_URL", "ftp://example.org", "HORIZON_CHECK_URL"},
		{"KEEP_AWAKE_URL", "localhost:8080", "KEEP_AWAKE_URL"},
		{"LOG_LEVEL", "verbose", "LOG_LEVEL"},
		{"RESOURCE_FEE_MARGIN_PCT", "1.5", "RESOURCE_FEE_MARGIN_PCT"},
		{"CORS_ORIGINS", "app.example.com", "CORS_ORIGINS"},
		{"START_LEDGER", "-1", "START_LEDGER"},
		{"INGEST_INTERVAL", "0s", "INGEST_INTERVAL"},
		{"SUPPLY_POSTER_SECRET", "not-a-seed", "SUPPLY_POSTER_SECRET is not a valid secret seed"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			setBase(t)
			t.Setenv(c.name, c.value)
			_, report := Validate()
			if err := report.Err(); err == nil || !strings.Contains(err.Error(), c.want) {
				t.Fatalf("%s=%q: error = %v, want it to contain %q", c.name, c.value, err, c.want)
			}
		})
	}
}

// TestEnvExampleDocumentsEveryVariable keeps .env.example in step with the
// variables the indexer actually reads.
func TestEnvExampleDocumentsEveryVariable(t *testing.T) {
	setBase(t)
	_, report := Validate()
	data, err := os.ReadFile("../../.env.example")
	if err != nil {
		t.Fatalf("read .env.example: %v", err)
	}
	file := string(data)
	for _, f := range report.Fields {
		if !strings.Contains(file, f.Name+"=") {
			t.Errorf(".env.example does not document %s", f.Name)
		}
	}
}

// TestPostingEnabled verifies the PostingEnabled predicate.
func TestPostingEnabled(t *testing.T) {
	setBase(t)
	got, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if got.PostingEnabled() {
		t.Error("PostingEnabled() = true with no SUPPLY_POSTER_SECRET, want false")
	}

	t.Setenv("SUPPLY_POSTER_SECRET", "SDI77RAE3QGECMUTGLLQMK47XU4ENI4I364MHOYZJLFLSSOWGOV5BR4B")
	got, err = Load()
	if err != nil {
		t.Fatal(err)
	}
	if !got.PostingEnabled() {
		t.Error("PostingEnabled() = false with SUPPLY_POSTER_SECRET set, want true")
	}
}

// TestSecretsProviderSelection checks that SECRETS_PROVIDER accepts the three
// documented backends, defaults to env, and rejects anything else.
func TestSecretsProviderSelection(t *testing.T) {
	cases := []struct {
		value, want string
	}{
		{"", secrets.Env},
		{"env", secrets.Env},
		{"SSM", secrets.SSM},
		{" gcp ", secrets.GCP},
	}
	for _, c := range cases {
		setBase(t)
		t.Setenv("SECRETS_PROVIDER", c.value)
		got, err := Load()
		if err != nil {
			t.Fatalf("SECRETS_PROVIDER=%q: %v", c.value, err)
		}
		if got.SecretsProvider != c.want {
			t.Errorf("SECRETS_PROVIDER=%q: SecretsProvider = %q, want %q", c.value, got.SecretsProvider, c.want)
		}
	}

	setBase(t)
	t.Setenv("SECRETS_PROVIDER", "vault")
	if _, err := Load(); err == nil || !strings.Contains(err.Error(), "SECRETS_PROVIDER") {
		t.Fatalf("want unknown provider error, got %v", err)
	}
}

// stubProvider is a secrets.Provider backed by a map.
type stubProvider struct {
	values map[string]string
	err    error
	asked  []string
}

func (s *stubProvider) Get(_ context.Context, key string) (string, error) {
	s.asked = append(s.asked, key)
	if s.err != nil {
		return "", s.err
	}
	v, ok := s.values[key]
	if !ok {
		return "", fmt.Errorf("no such secret %q", key)
	}
	return v, nil
}

func (s *stubProvider) Name() string { return "stub" }
func (s *stubProvider) Close() error { return nil }

// TestResolveSecrets checks that named credentials replace the environment
// values and that an unnamed one keeps its environment fallback.
func TestResolveSecrets(t *testing.T) {
	p := &stubProvider{values: map[string]string{
		"/plimsoll/poster":     "poster-from-backend",
		"/plimsoll/db":         "db-from-backend",
		"/plimsoll/replica-db": "replica-db-from-backend",
	}}
	cfg := Config{
		SecretsProvider:                 secrets.SSM,
		PosterSecret:                    "poster-from-env",
		PosterSecretName:                "/plimsoll/poster",
		DatabasePasswordName:            "/plimsoll/db",
		DatabaseReadReplicaURL:          "postgres://replica@db/plimsoll",
		DatabaseReadReplicaPasswordName: "/plimsoll/replica-db",
	}
	if err := cfg.ResolveSecrets(context.Background(), p); err != nil {
		t.Fatalf("ResolveSecrets: %v", err)
	}
	if cfg.PosterSecret != "poster-from-backend" {
		t.Errorf("PosterSecret = %q, want the backend value", cfg.PosterSecret)
	}
	if cfg.DatabasePassword != "db-from-backend" {
		t.Errorf("DatabasePassword = %q, want the backend value", cfg.DatabasePassword)
	}
	if cfg.DatabaseReadReplicaPassword != "replica-db-from-backend" {
		t.Errorf("DatabaseReadReplicaPassword = %q, want the backend value", cfg.DatabaseReadReplicaPassword)
	}
}

func TestResolveSecretsReportsReplicaSecretFailure(t *testing.T) {
	p := &stubProvider{err: errors.New("access denied")}
	cfg := Config{
		DatabaseReadReplicaURL:          "postgres://replica@db/plimsoll",
		DatabaseReadReplicaPasswordName: "/plimsoll/replica-db",
	}
	err := cfg.ResolveSecrets(context.Background(), p)
	if err == nil || !strings.Contains(err.Error(), "DATABASE_READ_REPLICA_PASSWORD_SECRET_NAME") {
		t.Fatalf("want replica password lookup error, got %v", err)
	}
	if !strings.Contains(err.Error(), "/plimsoll/replica-db") {
		t.Fatalf("replica secret error should name its key: %v", err)
	}
}

func TestResolveSecretsKeepsEnvFallback(t *testing.T) {
	p := &stubProvider{}
	cfg := Config{SecretsProvider: secrets.SSM, PosterSecret: "poster-from-env"}
	if err := cfg.ResolveSecrets(context.Background(), p); err != nil {
		t.Fatalf("ResolveSecrets: %v", err)
	}
	if cfg.PosterSecret != "poster-from-env" {
		t.Errorf("PosterSecret = %q, want the environment fallback", cfg.PosterSecret)
	}
	if cfg.DatabasePassword != "" {
		t.Errorf("DatabasePassword = %q, want it unset", cfg.DatabasePassword)
	}
	if len(p.asked) != 0 {
		t.Errorf("asked for %v, want no lookups without a *_SECRET_NAME", p.asked)
	}
}

// TestResolveSecretsReportsKeysNotValues checks that a backend failure names the
// configuration variable and the secret key without changing either credential.
func TestResolveSecretsReportsKeysNotValues(t *testing.T) {
	p := &stubProvider{err: errors.New("access denied")}
	cfg := Config{
		PosterSecret:         "poster-from-env",
		PosterSecretName:     "/plimsoll/poster",
		DatabasePasswordName: "/plimsoll/db",
	}
	err := cfg.ResolveSecrets(context.Background(), p)
	if err == nil {
		t.Fatal("ResolveSecrets = nil error, want error")
	}
	for _, want := range []string{"SUPPLY_POSTER_SECRET_NAME", "DATABASE_PASSWORD_SECRET_NAME", "/plimsoll/poster", "/plimsoll/db"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error = %q, want it to mention %q", err, want)
		}
	}
	if cfg.PosterSecret != "poster-from-env" {
		t.Errorf("PosterSecret = %q, want the failed lookup to leave it unchanged", cfg.PosterSecret)
	}
}

func TestResolveSecretsRejectsNilProvider(t *testing.T) {
	cfg := Config{PosterSecretName: "/plimsoll/poster"}
	if err := cfg.ResolveSecrets(context.Background(), nil); err == nil {
		t.Fatal("ResolveSecrets(nil) = nil error, want error")
	}
}

// TestConfigLogValueRedactsCredentials checks that logging a Config records
// whether credentials are set but never their values.
func TestConfigLogValueRedactsCredentials(t *testing.T) {
	cfg := Config{
		Network:                     "testnet",
		SecretsProvider:             secrets.SSM,
		DatabaseURL:                 "postgres://plimsoll:db-password-value@db:5432/plimsoll",
		DatabaseReadReplicaURL:      "postgres://plimsoll:replica-db-password-value@replica:5432/plimsoll",
		PosterSecret:                "poster-secret-value",
		DatabasePassword:            "db-password-value",
		DatabaseReadReplicaPassword: "replica-db-password-value",
		WebhookAdminToken:           "admin-token-value",
		WebhookEncryptionKey:        "encryption-key-value",
	}
	var buf bytes.Buffer
	slog.New(slog.NewJSONHandler(&buf, nil)).Info("config", "config", cfg)
	out := buf.String()
	for _, leaked := range []string{"poster-secret-value", "db-password-value", "replica-db-password-value", "admin-token-value", "encryption-key-value", "postgres://"} {
		if strings.Contains(out, leaked) {
			t.Errorf("log output %q leaks %q", out, leaked)
		}
	}
	for _, want := range []string{`"poster_secret_set":true`, `"database_password_set":true`, `"database_read_replica_url_set":true`, `"database_read_replica_password_set":true`, `"secrets_provider":"ssm"`} {
		if !strings.Contains(out, want) {
			t.Errorf("log output %q missing %q", out, want)
		}
	}
	formatted := fmt.Sprint(cfg)
	for _, leaked := range []string{"postgres://", "db-password-value", "replica-db-password-value"} {
		if strings.Contains(formatted, leaked) {
			t.Errorf("Config.String() output %q leaks %q", formatted, leaked)
		}
	}
}

func TestRetentionDaysAndGraphQL(t *testing.T) {
	t.Run("zero keeps forever", func(t *testing.T) {
		setBase(t)
		t.Setenv("RETENTION_DAYS", "0")
		got, err := Load()
		if err != nil {
			t.Fatal(err)
		}
		if got.RetentionDays != 0 {
			t.Errorf("RetentionDays = %d, want 0", got.RetentionDays)
		}
	})
	t.Run("custom window", func(t *testing.T) {
		setBase(t)
		t.Setenv("RETENTION_DAYS", "30")
		got, err := Load()
		if err != nil {
			t.Fatal(err)
		}
		if got.RetentionDays != 30 {
			t.Errorf("RetentionDays = %d, want 30", got.RetentionDays)
		}
	})
	t.Run("negative rejected", func(t *testing.T) {
		setBase(t)
		t.Setenv("RETENTION_DAYS", "-1")
		if _, err := Load(); err == nil || !strings.Contains(err.Error(), "RETENTION_DAYS") {
			t.Fatalf("want RETENTION_DAYS error, got %v", err)
		}
	})
	t.Run("malformed rejected", func(t *testing.T) {
		setBase(t)
		t.Setenv("RETENTION_DAYS", "soon")
		if _, err := Load(); err == nil || !strings.Contains(err.Error(), "RETENTION_DAYS") {
			t.Fatalf("want RETENTION_DAYS error, got %v", err)
		}
	})
	t.Run("graphql opt in", func(t *testing.T) {
		setBase(t)
		t.Setenv("ENABLE_GRAPHQL", "true")
		got, err := Load()
		if err != nil {
			t.Fatal(err)
		}
		if !got.GraphQLEnabled {
			t.Error("GraphQLEnabled = false, want true")
		}
	})
	t.Run("graphql malformed", func(t *testing.T) {
		setBase(t)
		t.Setenv("ENABLE_GRAPHQL", "yes please")
		if _, err := Load(); err == nil || !strings.Contains(err.Error(), "ENABLE_GRAPHQL") {
			t.Fatalf("want ENABLE_GRAPHQL error, got %v", err)
		}
	})
	t.Run("production", func(t *testing.T) {
		setBase(t)
		t.Setenv("ENVIRONMENT", "production")
		got, err := Load()
		if err != nil {
			t.Fatal(err)
		}
		if !got.IsProduction() {
			t.Error("IsProduction() = false, want true")
		}
	})
}

func TestLoadLogLevelsFallbackAndOverrides(t *testing.T) {
	setBase(t)
	t.Setenv("LOG_LEVEL", "warn")
	got, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if got.LogLevel != "warn" || got.LogLevelAPI != "warn" || got.LogLevelWorker != "warn" || got.LogLevelIngest != "warn" {
		t.Fatalf("fallback levels = %+v, want all warn", got)
	}

	t.Setenv("LOG_LEVEL_API", "debug")
	t.Setenv("LOG_LEVEL_INGEST", "error")
	got, err = Load()
	if err != nil {
		t.Fatal(err)
	}
	if got.LogLevelAPI != "debug" || got.LogLevelWorker != "warn" || got.LogLevelIngest != "error" {
		t.Fatalf("override levels = (api=%q worker=%q ingest=%q), want (debug warn error)",
			got.LogLevelAPI, got.LogLevelWorker, got.LogLevelIngest)
	}
}

func TestParseLogLevel(t *testing.T) {
	cases := []struct {
		in   string
		want slog.Level
	}{
		{"debug", slog.LevelDebug},
		{"DEBUG", slog.LevelDebug},
		{"info", slog.LevelInfo},
		{"warn", slog.LevelWarn},
		{" warning ", slog.LevelWarn},
		{"error", slog.LevelError},
		{"", slog.LevelInfo},
		{"unknown", slog.LevelInfo},
	}
	for _, tc := range cases {
		if got := ParseLogLevel(tc.in); got != tc.want {
			t.Errorf("ParseLogLevel(%q) = %v, want %v", tc.in, got, tc.want)
		}
	}
}

func TestRPCEndpointsListTheConfiguredURLFirst(t *testing.T) {
	setBase(t)
	t.Setenv("STELLAR_RPC_URL", "https://primary.example")
	t.Setenv("STELLAR_RPC_URLS", " https://second.example , https://primary.example ,")

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if want := []string{"https://primary.example", "https://second.example"}; !slices.Equal(cfg.RPCURLs, want) {
		t.Errorf("RPCURLs = %v, want %v", cfg.RPCURLs, want)
	}
}

func TestRPCEndpointsRejectNonHTTPURLs(t *testing.T) {
	setBase(t)
	t.Setenv("STELLAR_RPC_URLS", "ftp://nope.example")
	if _, err := Load(); err == nil || !strings.Contains(err.Error(), "STELLAR_RPC_URLS") {
		t.Fatalf("want an error naming STELLAR_RPC_URLS, got %v", err)
	}
}

func TestMaxRPCDriftLedgers(t *testing.T) {
	setBase(t)
	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.MaxRPCDriftLedgers != 10 {
		t.Errorf("MaxRPCDriftLedgers = %d, want the default 10", cfg.MaxRPCDriftLedgers)
	}

	t.Setenv("MAX_RPC_DRIFT_LEDGERS", "25")
	cfg, err = Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.MaxRPCDriftLedgers != 25 {
		t.Errorf("MaxRPCDriftLedgers = %d, want 25", cfg.MaxRPCDriftLedgers)
	}

	t.Setenv("MAX_RPC_DRIFT_LEDGERS", "-1")
	if _, err := Load(); err == nil || !strings.Contains(err.Error(), "MAX_RPC_DRIFT_LEDGERS") {
		t.Fatalf("want an error naming MAX_RPC_DRIFT_LEDGERS, got %v", err)
	}
}

func TestEventFilterConfiguration(t *testing.T) {
	setBase(t)
	got, err := Load()
	if err != nil || !got.EventFilter.All() {
		t.Fatalf("default filter = %v, %v; want every type", got.EventFilter.Names(), err)
	}

	t.Setenv("INGEST_EVENT_TYPES", "asset_listed,reserve_posted")
	got, err = Load()
	if err != nil {
		t.Fatal(err)
	}
	if !got.EventFilter.Allows("reserve_posted") || got.EventFilter.Allows("supply_posted") {
		t.Fatalf("filter = %v", got.EventFilter.Names())
	}

	// The poster decides whether to post from the snapshots it has indexed.
	t.Setenv("SUPPLY_POSTER_SECRET", keypair.MustRandom().Seed())
	if _, err := Load(); err == nil || !strings.Contains(err.Error(), "must include supply_posted") {
		t.Fatalf("posting without supply_posted: err = %v", err)
	}

	t.Setenv("INGEST_EVENT_TYPES", "nonsense")
	if _, err := Load(); err == nil || !strings.Contains(err.Error(), "INGEST_EVENT_TYPES") {
		t.Fatalf("unknown type: err = %v", err)
	}
}

func TestDatabasePoolAndMigrationConfiguration(t *testing.T) {
	setBase(t)
	got, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if got.DatabasePoolMaxConns != 0 || got.DatabasePoolMaxConnIdleTime != 30*time.Minute || !got.DatabaseAutoMigrate {
		t.Fatalf("defaults = max_conns %d, idle %v, auto_migrate %v", got.DatabasePoolMaxConns, got.DatabasePoolMaxConnIdleTime, got.DatabaseAutoMigrate)
	}

	t.Setenv("DATABASE_POOL_MAX_CONNS", "20")
	t.Setenv("DATABASE_POOL_MAX_CONN_IDLE_TIME", "5m")
	t.Setenv("DATABASE_AUTO_MIGRATE", "false")
	got, err = Load()
	if err != nil {
		t.Fatal(err)
	}
	if got.DatabasePoolMaxConns != 20 || got.DatabasePoolMaxConnIdleTime != 5*time.Minute || got.DatabaseAutoMigrate {
		t.Fatalf("configured = max_conns %d, idle %v, auto_migrate %v", got.DatabasePoolMaxConns, got.DatabasePoolMaxConnIdleTime, got.DatabaseAutoMigrate)
	}

	for name, value := range map[string]string{
		"DATABASE_POOL_MAX_CONNS":          "-1",
		"DATABASE_POOL_MAX_CONN_IDLE_TIME": "-5m",
		"DATABASE_AUTO_MIGRATE":            "maybe",
	} {
		t.Run(name, func(t *testing.T) {
			setBase(t)
			t.Setenv(name, value)
			if _, err := Load(); err == nil || !strings.Contains(err.Error(), name) {
				t.Fatalf("%s=%q: err = %v, want an error naming it", name, value, err)
			}
		})
	}
}

func TestAPIKeyAuthEnabledConfiguration(t *testing.T) {
	setBase(t)
	got, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if got.APIKeyAuthEnabled {
		t.Fatal("APIKeyAuthEnabled = true by default, want false")
	}
	t.Setenv("API_KEY_AUTH_ENABLED", "true")
	got, err = Load()
	if err != nil {
		t.Fatal(err)
	}
	if !got.APIKeyAuthEnabled {
		t.Fatal("APIKeyAuthEnabled = false with API_KEY_AUTH_ENABLED=true")
	}
}
