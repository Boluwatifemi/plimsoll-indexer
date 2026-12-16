// Command plimsoll-indexer ingests Plimsoll contract events, posts supply
// snapshots, syncs issuer stellar.toml data, and serves the read API.
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/stellar/go-stellar-sdk/clients/rpcclient"
	"github.com/stellar/go-stellar-sdk/keypair"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/api"
	"github.com/plimsoll-protocol/plimsoll-indexer/internal/changelog"
	"github.com/plimsoll-protocol/plimsoll-indexer/internal/config"
	"github.com/plimsoll-protocol/plimsoll-indexer/internal/events"
	"github.com/plimsoll-protocol/plimsoll-indexer/internal/graphql"
	"github.com/plimsoll-protocol/plimsoll-indexer/internal/horizon"
	"github.com/plimsoll-protocol/plimsoll-indexer/internal/netclient"
	"github.com/plimsoll-protocol/plimsoll-indexer/internal/secrets"
	"github.com/plimsoll-protocol/plimsoll-indexer/internal/metrics"
	"github.com/plimsoll-protocol/plimsoll-indexer/internal/soroban"
	"github.com/plimsoll-protocol/plimsoll-indexer/internal/stellartoml"
	"github.com/plimsoll-protocol/plimsoll-indexer/internal/store"
	"github.com/plimsoll-protocol/plimsoll-indexer/internal/webhook"
	"github.com/plimsoll-protocol/plimsoll-indexer/internal/worker"
)

func main() {
	if len(os.Args) > 1 && os.Args[1] == "verify" {
		os.Exit(runVerifyCommand(os.Args[2:]))
	}
	if len(os.Args) > 1 && os.Args[1] == "replay" {
		os.Exit(runReplayCommand(os.Args[2:], os.Stdout, os.Stderr))
	}
	if len(os.Args) > 1 && os.Args[1] == "healthcheck" {
		os.Exit(runHealthcheck())
	}
	if len(os.Args) > 1 && os.Args[1] == "keygen" {
		os.Exit(runKeygenCommand(os.Args[2:]))
	if len(os.Args) > 1 && os.Args[1] == "reindex" {
		os.Exit(runReindexCommand(os.Args[2:]))
	if len(os.Args) > 1 && os.Args[1] == "backfill" {
		os.Exit(runBackfillCommand(os.Args[2:]))
	}

	cfg, err := config.Load()
	loggers := newComponentLoggers(os.Stdout, config.LogLevels{
		Default: cfg.LogLevel,
		API:     cfg.LogLevelAPI,
		Worker:  cfg.LogLevelWorker,
		Ingest:  cfg.LogLevelIngest,
	})
	if err != nil {
		loggers.base.Error("invalid configuration", "err", err)
		os.Exit(1)
	}
	build := buildinfo.Get()
	log.Info("starting plimsoll-indexer", "version", build.Version, "commit", build.Commit, "go", build.Go)
	if err := run(cfg, build, log); err != nil {
	// Validate the environment before any I/O (database, RPC or listener) so
	// an operator gets every problem at once in a readable table.
	cfg, report := config.Validate()
	if err := report.Err(); err != nil {
		fmt.Fprintf(os.Stderr, "invalid configuration:\n\n%s", report.Table())
		os.Exit(1)
	}
	log := newLogger(cfg.LogLevel)
	if err := run(cfg, log); err != nil {
		log.Error("indexer stopped", "err", err)
	if err := run(cfg, loggers); err != nil {
		loggers.base.Error("indexer stopped", "err", err)
		os.Exit(1)
	}
}

func run(cfg config.Config, build buildinfo.Info, log *slog.Logger) error {
func run(cfg config.Config, loggers *componentLoggers) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	jobs := &jobGroup{}

	secretsProvider, err := secrets.New(ctx, cfg.SecretsProvider)
	if err != nil {
		return err
	}
	defer secretsProvider.Close()
	if err := cfg.ResolveSecrets(ctx, secretsProvider); err != nil {
		return fmt.Errorf("resolve secrets: %w", err)
	}
	if cfg.SecretsProvider != secrets.Env {
		log.Info("secrets loaded", "provider", cfg.SecretsProvider)
	}

	db, err := store.OpenWithPassword(ctx, cfg.DatabaseURL, cfg.DatabasePassword)
	stopReload := watchLogLevelReload(ctx, loggers, config.LoadLogLevels)
	defer stopReload()

	db, err := store.Open(ctx, cfg.DatabaseURL)
	if err != nil {
		return err
	}
	defer db.Close()

	// Every RPC call goes through the rate-limit transport, so a node that
	// answers 429 backs the caller off, honouring Retry-After, instead of
	// failing the tick and retrying on the next one. Underneath it the
	// keep-alive transport keeps connections open across ties and negotiates
	// HTTP/2, which the RPC endpoints and Horizon both support.
	rpcHTTP := &http.Client{
		Timeout: 30 * time.Second,
		Transport: soroban.NewRateLimitTransport(
			netclient.Transport(cfg.HTTPKeepAlive), log.With("component", "rpc")),
	}
	rpc := rpcclient.NewClient(cfg.RPCURL, rpcHTTP)
	// Ingestion publishes into this hub, and /v1/events streams from it. It is
	// in-process: one instance fans out to its own clients, and a reconnecting
	// client replays what it missed from Postgres.
	hub := events.NewHub(events.DefaultMaxSubscribers)
	db.Publisher = hub
	var rpcClients []worker.EventSource
	for _, u := range cfg.RPCURLs {
		c := rpcclient.NewClient(u, &http.Client{Timeout: 30 * time.Second})
		defer c.Close()
		rpcClients = append(rpcClients, c)
	}

	rpc := rpcclient.NewClient(cfg.RPCURL, &http.Client{Timeout: 30 * time.Second})
	defer rpc.Close()
	hz := horizon.NewClient(cfg.HorizonURL)
	hz.HTTP = netclient.New(20*time.Second, cfg.HTTPKeepAlive)

	var observations *metrics.Metrics
	if cfg.MetricsEnabled {
		observations = metrics.New()
		log.Info("Prometheus metrics enabled", "path", "/metrics")
	}

	// The gauges the API serves at /metrics. The drift monitor fills them from
	// the workers below.
	registry := metrics.NewRegistry()

	var webhookCodec *webhook.SecretCodec
	var webhookDispatcher *webhook.Dispatcher
	if cfg.WebhookEncryptionKey != "" {
		webhookCodec, err = webhook.NewSecretCodec(cfg.WebhookEncryptionKey)
		if err != nil {
			return err
		}
		webhookDispatcher = webhook.NewDispatcher(db, webhookCodec)
	}

	ingestLog := loggers.ingest.With("job", "ingest")
	ingester := &worker.Ingester{
		RPC:         rpc,
		RPCs:        rpcClients,
		RPCURLs:     cfg.RPCURLs,
		Store:       db,
		ContractIDs: []string{cfg.CoverageLedgerID, cfg.ReporterRegistryID},
		RegistryID:  cfg.ReporterRegistryID,
		StartLedger: cfg.StartLedger,
		Workers:     cfg.IngestWorkers,
		Log:         log.With("job", "ingest"),
		RPC:                    rpc,
		Store:                  db,
		ContractIDs:            []string{cfg.CoverageLedgerID, cfg.ReporterRegistryID},
		StartLedger:            cfg.StartLedger,
		ReporterStaleThreshold: cfg.ReporterStaleThreshold,
		Log:                    log.With("job", "ingest"),
		Metrics:     observations,
		Log:         ingestLog,
	}
	// Coverage bond events come from the bond contract, when one is
	// configured; without it ingestion follows the same contracts as before.
	bondContractID, err := config.BondContractID()
	if err != nil {
		return fmt.Errorf("load config: %w", err)
	}
	ingester.ContractIDs = worker.WithBondContract(ingester.ContractIDs, bondContractID)
	if bondContractID != "" {
		log.Info("coverage bond indexing enabled", "bond_contract_id", bondContractID)
	}
	// Every configured endpoint is asked for its latest ledger on each tick, so
	// an endpoint that falls behind the others is visible before it serves
	// stale events.
	rpcEndpoints := make(map[string]worker.LedgerSource, len(cfg.RPCURLs))
	for _, url := range cfg.RPCURLs {
		if url == cfg.RPCURL {
			rpcEndpoints[url] = rpc
			continue
		}
		extra := rpcclient.NewClient(url, rpcHTTP)
		defer extra.Close()
		rpcEndpoints[url] = extra
	}
	driftMonitor := worker.NewDriftMonitor(rpcEndpoints, cfg.MaxRPCDriftLedgers, registry, log.With("job", "rpc-drift"))
	if len(rpcEndpoints) > 1 {
		log.Info("RPC drift detection enabled", "endpoints", len(rpcEndpoints), "max_drift_ledgers", cfg.MaxRPCDriftLedgers)
	}
	go every(ctx, cfg.IngestInterval, log.With("job", "rpc-drift"), driftMonitor.Run)

	// Ingest once before the other jobs start, so they see the listed assets.
	if err := ingester.Run(ctx); err != nil {
		ingestLog.Error("initial ingest failed", "err", err)
	}
	jobs.startEvery(ctx, "ingest", cfg.IngestInterval, log.With("job", "ingest"), ingester.Run)

	// Reporter registrations get their own cursor and a shorter interval, so a
	// new reporter reaches /v1/reporters within about one ledger instead of
	// waiting for the next reconcile pass. It runs once here, like the main
	// ingester, so a registration made while the process was down is indexed
	// before the API starts answering.
	if cfg.ReporterRegistryID != "" {
		reporterIngester := &worker.Ingester{
			RPC:         rpc,
			Store:       db,
			ContractIDs: []string{cfg.ReporterRegistryID},
			RegistryID:  cfg.ReporterRegistryID,
			StartLedger: cfg.StartLedger,
			Log:         log.With("job", "reporters"),
		}
		if err := reporterIngester.RunReporters(ctx); err != nil {
			log.Error("initial reporter ingest failed", "err", err)
		}
		go every(ctx, cfg.ReporterInterval, log.With("job", "reporters"), reporterIngester.RunReporters)
	}
	go every(ctx, cfg.IngestInterval, ingestLog, ingester.Run)

	// Repairs what an ingestion gap lost by reading contract state back.
	// Reading is simulation, so this needs no key and runs even on an instance
	// that cannot sign.
	reconcileLog := loggers.worker.With("job", "reconcile")
	reconciler := &worker.Reconciler{
		Invoker:            &soroban.Reader{RPC: rpc},
		Store:              db,
		LedgerID:           cfg.CoverageLedgerID,
		ReporterRegistryID: cfg.ReporterRegistryID,
		Log:                log.With("job", "reconcile"),
		Invoker:  &soroban.Reader{RPC: rpc},
		Store:    db,
		LedgerID: cfg.CoverageLedgerID,
		Log:      reconcileLog,
	}
	if err := reconciler.Run(ctx); err != nil {
		reconcileLog.Error("initial reconcile failed", "err", err)
	}
	jobs.startEvery(ctx, "reconcile", cfg.ReconcileInterval, log.With("job", "reconcile"), reconciler.Run)
	go every(ctx, cfg.ReconcileInterval, reconcileLog, reconciler.Run)

	tomlLog := loggers.worker.With("job", "toml")
	tomlSync := &worker.TomlSync{
		Horizon:     hz,
		Fetcher:     stellartoml.NewFetcher(),
		Store:       db,
		Webhooks:    webhookDispatcher,
		Attestation: stellartoml.NewDocumentFetcher(),
		MaxAge:      cfg.TomlInterval,
		Log:         log.With("job", "toml"),
	}
	// Checks every minute; each asset is refreshed once per TOML_INTERVAL.
	jobs.startEvery(ctx, "toml", time.Minute, log.With("job", "toml"), tomlSync.Run)

	if cfg.WebhookSigningSecret != "" {
		notifier := &worker.WebhookNotifier{
			Store:  db,
			Secret: cfg.WebhookSigningSecret,
			Log:    log.With("job", "webhooks"),
			Now:    time.Now,
		}
		go every(ctx, cfg.WebhookInterval, log.With("job", "webhooks"), notifier.Run)
	}

	if cfg.RetentionDays > 0 {
		retention := &worker.Retention{
			Store: db,
			Days:  cfg.RetentionDays,
			Log:   log.With("job", "retention"),
			Now:   time.Now,
		}
		log.Info("retention enabled", "days", cfg.RetentionDays)
		go every(ctx, 24*time.Hour, log.With("job", "retention"), retention.Run)
	} else {
		log.Info("retention disabled (RETENTION_DAYS=0)")
	}
		Horizon:  hz,
		Fetcher:  stellartoml.NewFetcher(),
		Store:    db,
		Webhooks: webhookDispatcher,
		MaxAge:   cfg.TomlInterval,
		Log:      tomlLog,
	}
	// Checks every minute; each asset is refreshed once per TOML_INTERVAL.
	go every(ctx, time.Minute, tomlLog, tomlSync.Run)

	if cfg.KeepAwakeURL != "" {
		keepAwake := worker.NewKeepAwake(cfg.KeepAwakeURL)
		kaLog := loggers.worker.With("job", "keepawake")
		kaLog.Info("keep-awake enabled", "url", cfg.KeepAwakeURL, "interval", cfg.KeepAwakeInterval)
		jobs.start(ctx, "keepawake", func(ctx context.Context) error {
			// Wait one interval first: the HTTP server is not listening yet.
			select {
			case <-ctx.Done():
				return nil
			case <-time.After(cfg.KeepAwakeInterval):
			}
			everyTracked(jobs, ctx, "keepawake", cfg.KeepAwakeInterval, kaLog, keepAwake.Run)
			return nil
		})
	}

	if cfg.PostingEnabled() {
		signer, err := keypair.ParseFull(cfg.PosterSecret)
		if err != nil {
			return errors.New("SUPPLY_POSTER_SECRET is not a valid secret seed")
		}
		invoker := &soroban.Invoker{
			RPC:        rpc,
			Signer:     signer,
			Passphrase: cfg.NetworkPassphrase,
		}
		posterLog := loggers.worker.With("job", "poster")
		poster := &worker.Poster{
			Horizon:      hz,
			RPC:          rpc,
			Invoker:      invoker,
			Store:        db,
			LedgerID:     cfg.CoverageLedgerID,
			RepostAfter:  cfg.RepostAfter,
			DecimalCheck: cfg.DecimalCheckEnabled,
			Log:          log.With("job", "poster"),
			Now:          time.Now,
			Horizon:     hz,
			RPC:         rpc,
			Invoker:     invoker,
			Store:       db,
			LedgerID:    cfg.CoverageLedgerID,
			RepostAfter: cfg.RepostAfter,
			Log:         posterLog,
			Now:         time.Now,
			Metrics:     observations,
		}
		// Left nil when no second Horizon is configured: comparing hz against
		// itself would always agree and prove nothing.
		if cfg.HorizonCheckURL != "" {
			check := horizon.NewClient(cfg.HorizonCheckURL)
			check.HTTP = netclient.New(20*time.Second, cfg.HTTPKeepAlive)
			poster.HorizonCheck = check
			log.Info("supply cross-check enabled", "check_horizon", cfg.HorizonCheckURL)
			poster.HorizonCheck = horizon.NewClient(cfg.HorizonCheckURL)
			posterLog.Info("supply cross-check enabled", "check_horizon", cfg.HorizonCheckURL)
		} else {
			posterLog.Info("supply cross-check disabled (HORIZON_CHECK_URL not set)")
		}
		log.Info("supply posting enabled", "poster", signer.Address())
		jobs.startEvery(ctx, "poster", cfg.PostInterval, log.With("job", "poster"), poster.Run)

	} else {
		log.Info("supply posting disabled (no poster secret configured)")
		posterLog.Info("supply posting enabled", "poster", signer.Address())
		go every(ctx, cfg.PostInterval, posterLog, poster.Run)

	} else {
		loggers.worker.Info("supply posting disabled (SUPPLY_POSTER_SECRET not set)")
	}

	var graphqlHandler http.Handler
	if cfg.GraphQLEnabled {
		graphqlHandler = graphql.NewHandler(db, cfg.IsProduction())
		log.Info("graphql enabled", "introspection", !cfg.IsProduction())
	} else {
		log.Info("graphql disabled (ENABLE_GRAPHQL not set)")
	// A malformed changelog would break the published API contract, so refuse
	// to start rather than serve it.
	changes, err := changelog.Load()
	if err != nil {
		return err
	}

	srv := &http.Server{
		Addr: ":" + cfg.Port,
		Handler: (&api.Server{
			Store:             db,
			WebhookStore:      db,
			WebhookRetryer:    webhookDispatcher,
			WebhookAdminToken: cfg.WebhookAdminToken,
			WebhookAPIKeys:    cfg.WebhookAPIKeys,
			WebhookCodec:      webhookCodec,
			Network: api.NetworkInfo{
				NetworkPassphrase:  cfg.NetworkPassphrase,
				RPCURL:             cfg.RPCURL,
				HorizonURL:         cfg.HorizonURL,
				CoverageLedgerID:   cfg.CoverageLedgerID,
				ReporterRegistryID: cfg.ReporterRegistryID,
			},
			CoverageWebhooks:     db,
			WebhookSigningSecret: cfg.WebhookSigningSecret,
			Metrics:              registry,
			CORS:                 cfg.CORSOrigins,
			Log:                  log.With("component", "api"),
			Now:                  time.Now,
			Changelog:            changes,
			CORS:   cfg.CORSOrigins,
			Log:    log.With("component", "api"),
			Now:    time.Now,
			Events: hub,
			// Closing ctx ends live streams so shutdown does not wait on them.
			Done: ctx.Done(),
			CORS:    cfg.CORSOrigins,
			Log:     log.With("component", "api"),
			Now:     time.Now,
			GraphQL: graphqlHandler,
			CORS:      cfg.CORSOrigins,
			Log:       loggers.api.With("component", "api"),
			Now:       time.Now,
			Changelog: changes,
			CORS:    cfg.CORSOrigins,
			Metrics: observations,
			Log:     log.With("component", "api"),
			Now:     time.Now,
		}).Handler(),
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       30 * time.Second, // Bounds the time clients can spend sending request bodies.
		WriteTimeout:      30 * time.Second, // Closes connections when clients stall while receiving responses.
		IdleTimeout:       60 * time.Second, // Reclaims keep-alive connections that are left idle.
		MaxHeaderBytes:    1 << 20,          // Caps request headers at 1 MiB to limit per-connection memory use.
	}
	var shutdownDeadline atomic.Int64
	go func() {
		<-ctx.Done()
		shutdownDeadline.Store(time.Now().Add(cfg.ShutdownTimeout).UnixNano())
		shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
		defer cancel()
		_ = srv.Shutdown(shutdownCtx)
	}()
	loggers.api.Info("listening", "addr", srv.Addr)
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		stop()
		jobs.wait(shutdownRemaining(shutdownDeadline.Load(), cfg.ShutdownTimeout), log)
		return err
	}
	stop()
	jobs.wait(shutdownRemaining(shutdownDeadline.Load(), cfg.ShutdownTimeout), log)
	return nil
}

func shutdownRemaining(deadlineUnixNano int64, fallback time.Duration) time.Duration {
	if deadlineUnixNano == 0 {
		return fallback
	}
	return time.Until(time.Unix(0, deadlineUnixNano))
}

type jobGroup struct {
	mu       sync.Mutex
	running  map[string]bool
	active   int
	done     chan struct{}
	doneOnce sync.Once
}

func (g *jobGroup) start(ctx context.Context, name string, fn func(context.Context) error) {
	g.mu.Lock()
	if g.running == nil {
		g.running = make(map[string]bool)
		g.done = make(chan struct{})
	}
	g.active++
	g.mu.Unlock()

	go func() {
		defer func() {
			g.mu.Lock()
			delete(g.running, name)
			g.active--
			done := g.done
			finished := g.active == 0
			g.mu.Unlock()
			if finished {
				g.doneOnce.Do(func() { close(done) })
			}
		}()
		g.mu.Lock()
		g.running[name] = true
		g.mu.Unlock()
		_ = fn(ctx)
	}()
}

func (g *jobGroup) startEvery(ctx context.Context, name string, interval time.Duration, log *slog.Logger, fn func(context.Context) error) {
	g.start(ctx, name, func(ctx context.Context) error {
		everyTracked(g, ctx, name, interval, log, fn)
		return nil
	})
}

func everyTracked(g *jobGroup, ctx context.Context, name string, interval time.Duration, log *slog.Logger, fn func(context.Context) error) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		g.begin(name)
		err := fn(ctx)
		g.end(name)
		if err != nil && ctx.Err() == nil {
			log.Error("job failed", "err", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (g *jobGroup) begin(name string) {
	g.mu.Lock()
	g.running[name] = true
	g.mu.Unlock()
}

func (g *jobGroup) end(name string) {
	g.mu.Lock()
	delete(g.running, name)
	g.mu.Unlock()
}

func (g *jobGroup) wait(timeout time.Duration, log *slog.Logger) {
	g.mu.Lock()
	done := g.done
	g.mu.Unlock()
	if done == nil {
		return
	}
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-done:
		return
	case <-timer.C:
		g.mu.Lock()
		names := make([]string, 0, len(g.running))
		for name := range g.running {
			names = append(names, name)
		}
		sort.Strings(names)
		g.mu.Unlock()
		log.Error("shutdown deadline reached with jobs still running", "running_jobs", strings.Join(names, ","))
	}
}

// runHealthcheck requests /healthz on the local server and exits 0 on success
// or 1 on any failure. It honours the PORT environment variable so it matches
// whatever port the container is actually listening on.
func runHealthcheck() int {
	port := os.Getenv("PORT")
	if port == "" {
		port = "8080"
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://127.0.0.1:"+port+"/healthz", nil)
	if err != nil {
		fmt.Fprintf(os.Stderr, "healthcheck: %v\n", err)
		return 1
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		fmt.Fprintf(os.Stderr, "healthcheck: %v\n", err)
		return 1
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusOK {
		return 0
	}
	fmt.Fprintf(os.Stderr, "healthcheck: status %d\n", resp.StatusCode)
	return 1
}

type componentLoggers struct {
	base        *slog.Logger
	api         *slog.Logger
	worker      *slog.Logger
	ingest      *slog.Logger
	baseLevel   *slog.LevelVar
	apiLevel    *slog.LevelVar
	workerLevel *slog.LevelVar
	ingestLevel *slog.LevelVar
}

func newComponentLoggers(out io.Writer, levels config.LogLevels) *componentLoggers {
	c := &componentLoggers{
		baseLevel:   new(slog.LevelVar),
		apiLevel:    new(slog.LevelVar),
		workerLevel: new(slog.LevelVar),
		ingestLevel: new(slog.LevelVar),
	}
	c.base = slog.New(slog.NewJSONHandler(out, &slog.HandlerOptions{Level: c.baseLevel}))
	c.api = slog.New(slog.NewJSONHandler(out, &slog.HandlerOptions{Level: c.apiLevel}))
	c.worker = slog.New(slog.NewJSONHandler(out, &slog.HandlerOptions{Level: c.workerLevel}))
	c.ingest = slog.New(slog.NewJSONHandler(out, &slog.HandlerOptions{Level: c.ingestLevel}))
	c.apply(levels)
	return c
}

func (c *componentLoggers) apply(levels config.LogLevels) {
	c.baseLevel.Set(config.ParseLogLevel(levels.Default))
	c.apiLevel.Set(config.ParseLogLevel(levels.API))
	c.workerLevel.Set(config.ParseLogLevel(levels.Worker))
	c.ingestLevel.Set(config.ParseLogLevel(levels.Ingest))
}

func watchLogLevelReload(ctx context.Context, loggers *componentLoggers, reload func() config.LogLevels) func() {
	sighup := make(chan os.Signal, 1)
	signal.Notify(sighup, syscall.SIGHUP)
	quit := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			select {
			case <-ctx.Done():
				return
			case <-quit:
				return
			case <-sighup:
				levels := reload()
				loggers.apply(levels)
				loggers.base.Info("reloaded log levels",
					"default", levels.Default,
					"api", levels.API,
					"worker", levels.Worker,
					"ingest", levels.Ingest)
			}
		}
	}()
	return func() {
		signal.Stop(sighup)
		close(quit)
		<-done
	}
}
