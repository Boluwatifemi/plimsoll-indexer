// Command plimsoll-indexer ingests Plimsoll contract events, posts supply
// snapshots, syncs issuer stellar.toml data, and serves the read API.
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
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
	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/reflection"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/api"
	"github.com/plimsoll-protocol/plimsoll-indexer/internal/api/grpcv1"
	"github.com/plimsoll-protocol/plimsoll-indexer/internal/buildinfo"
	"github.com/plimsoll-protocol/plimsoll-indexer/internal/changelog"
	"github.com/plimsoll-protocol/plimsoll-indexer/internal/config"
	"github.com/plimsoll-protocol/plimsoll-indexer/internal/events"
	"github.com/plimsoll-protocol/plimsoll-indexer/internal/graphql"
	"github.com/plimsoll-protocol/plimsoll-indexer/internal/horizon"
	"github.com/plimsoll-protocol/plimsoll-indexer/internal/metrics"
	"github.com/plimsoll-protocol/plimsoll-indexer/internal/netclient"
	"github.com/plimsoll-protocol/plimsoll-indexer/internal/secrets"
	"github.com/plimsoll-protocol/plimsoll-indexer/internal/soroban"
	"github.com/plimsoll-protocol/plimsoll-indexer/internal/stellartoml"
	"github.com/plimsoll-protocol/plimsoll-indexer/internal/store"
	"github.com/plimsoll-protocol/plimsoll-indexer/internal/webhook"
	"github.com/plimsoll-protocol/plimsoll-indexer/internal/worker"
)

func main() {
	if len(os.Args) > 1 {
		args := os.Args[2:]
		switch os.Args[1] {
		case "verify":
			os.Exit(runVerifyCommand(args))
		case "replay":
			os.Exit(runReplayCommand(args, os.Stdout, os.Stderr))
		case "healthcheck":
			os.Exit(runHealthcheck())
		case "keygen":
			os.Exit(runKeygenCommand(args))
		case "migrate":
			os.Exit(runMigrateCommand(args, os.Stdout, os.Stderr))
		case "reindex":
			os.Exit(runReindexCommand(args))
		case "backfill":
			os.Exit(runBackfillCommand(args))
		case "backfill-event-type":
			os.Exit(runBackfillEventTypeCommand(args))
		}
	}

	// Validate the environment before any I/O (database, RPC or listener) so
	// an operator gets every problem at once in a readable table.
	cfg, report := config.Validate()
	if err := report.Err(); err != nil {
		fmt.Fprintf(os.Stderr, "invalid configuration:\n\n%s", report.Table())
		os.Exit(1)
	}
	loggers := newComponentLoggers(os.Stdout, config.LogLevels{
		Default: cfg.LogLevel,
		API:     cfg.LogLevelAPI,
		Worker:  cfg.LogLevelWorker,
		Ingest:  cfg.LogLevelIngest,
	})
	build := buildinfo.Get()
	loggers.base.Info("starting plimsoll-indexer", "version", build.Version, "commit", build.Commit, "go", build.Go)
	if cfg.MultiNetwork {
		if err := runMultiNetwork(cfg, build, loggers); err != nil {
			loggers.base.Error("multi-network indexer stopped", "err", err)
			os.Exit(1)
		}
	} else {
		if err := run(cfg, build, loggers); err != nil {
			loggers.base.Error("indexer stopped", "err", err)
			os.Exit(1)
		}
	}
}

func runMultiNetwork(cfg config.Config, build buildinfo.Info, loggers *componentLoggers) error {
	log := loggers.base
	log.Info("starting multi-network indexer", "version", build.Version)

	testnetCfg := cfg
	testnetCfg.RPCURL = cfg.TestnetRPCURL
	testnetCfg.RPCURLs = []string{cfg.TestnetRPCURL}
	testnetCfg.NetworkPassphrase = cfg.TestnetPassphrase
	if cfg.TestnetCoverageID != "" {
		testnetCfg.CoverageLedgerID = cfg.TestnetCoverageID
	}
	if cfg.TestnetRegistryID != "" {
		testnetCfg.ReporterRegistryID = cfg.TestnetRegistryID
	}

	mainnetCfg := cfg
	mainnetCfg.RPCURL = cfg.MainnetRPCURL
	mainnetCfg.RPCURLs = []string{cfg.MainnetRPCURL}
	mainnetCfg.NetworkPassphrase = cfg.MainnetPassphrase
	if cfg.MainnetCoverageID != "" {
		mainnetCfg.CoverageLedgerID = cfg.MainnetCoverageID
	}
	if cfg.MainnetRegistryID != "" {
		mainnetCfg.ReporterRegistryID = cfg.MainnetRegistryID
	}

	var wg sync.WaitGroup
	errChan := make(chan error, 2)

	wg.Add(1)
	go func() {
		defer wg.Done()
		testnetLoggers := &componentLoggers{
			base:        loggers.base.With("network", "testnet"),
			api:         loggers.api.With("network", "testnet"),
			worker:      loggers.worker.With("network", "testnet"),
			ingest:      loggers.ingest.With("network", "testnet"),
			baseLevel:   loggers.baseLevel,
			workerLevel: loggers.workerLevel,
			apiLevel:    loggers.apiLevel,
			ingestLevel: loggers.ingestLevel,
		}
		if err := run(testnetCfg, build, testnetLoggers); err != nil && !errors.Is(err, context.Canceled) {
			errChan <- fmt.Errorf("testnet: %w", err)
		}
	}()

	wg.Add(1)
	go func() {
		defer wg.Done()
		mainnetLoggers := &componentLoggers{
			base:        loggers.base.With("network", "mainnet"),
			api:         loggers.api.With("network", "mainnet"),
			worker:      loggers.worker.With("network", "mainnet"),
			ingest:      loggers.ingest.With("network", "mainnet"),
			baseLevel:   loggers.baseLevel,
			workerLevel: loggers.workerLevel,
			apiLevel:    loggers.apiLevel,
			ingestLevel: loggers.ingestLevel,
		}
		if err := run(mainnetCfg, build, mainnetLoggers); err != nil && !errors.Is(err, context.Canceled) {
			errChan <- fmt.Errorf("mainnet: %w", err)
		}
	}()

	wg.Wait()
	close(errChan)

	var errs []error
	for err := range errChan {
		errs = append(errs, err)
	}
	if len(errs) > 0 {
		return errors.Join(errs...)
	}
	return nil
}

func run(cfg config.Config, build buildinfo.Info, loggers *componentLoggers) error {
	log := loggers.base
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	jobs := &jobGroup{}

	stopReload := watchLogLevelReload(ctx, loggers, config.LoadLogLevels)
	defer stopReload()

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

	db, err := store.OpenWithOptions(ctx, cfg.DatabaseURL, cfg.DatabasePassword, store.OpenOptions{
		MaxConns:        cfg.DatabasePoolMaxConns,
		MaxConnIdleTime: cfg.DatabasePoolMaxConnIdleTime,
		SkipMigrations:  !cfg.DatabaseAutoMigrate,
	})
	if err != nil {
		return err
	}
	defer db.Close()
	if cfg.DatabaseAutoMigrate {
		log.Info("database migrations applied",
			"pool_max_conns", cfg.DatabasePoolMaxConns,
			"pool_idle_timeout", cfg.DatabasePoolMaxConnIdleTime.String())
	} else {
		log.Warn("automatic database migrations disabled (DATABASE_AUTO_MIGRATE=false)")
	}

	// The Redis cache is optional: if it cannot be reached at start-up, keep
	// serving from Postgres rather than failing the process.
	if cfg.RedisURL != "" {
		cacheLog := loggers.worker.With("component", "cache")
		if err := db.EnableCoverageCache(ctx, cfg.RedisURL, cfg.RedisCacheTTL, cacheLog); err != nil {
			log.Warn("redis coverage cache disabled", "err", err)
		} else {
			cacheLog.Info("redis coverage cache enabled", "ttl", cfg.RedisCacheTTL)
		}
	}

	// Ingestion publishes into this hub, and /v1/events streams from it. It is
	// in-process: one instance fans out to its own clients, and a reconnecting
	// client replays what it missed from Postgres.
	hub := events.NewHub(events.DefaultMaxSubscribers)
	db.Publisher = hub

	// Every RPC call goes through the rate-limit transport, so a node that
	// answers 429 backs the caller off, honouring Retry-After, instead of
	// failing the tick and retrying on the next one. Underneath it the
	// keep-alive transport keeps connections open across ticks and negotiates
	// HTTP/2, which the RPC endpoints and Horizon both support.
	rpcHTTP := &http.Client{
		Timeout: 30 * time.Second,
		Transport: soroban.NewRateLimitTransport(
			netclient.Transport(cfg.HTTPKeepAlive), log.With("component", "rpc")),
	}
	// One client per configured endpoint, primary first. Ingestion fails over
	// along the list and the drift monitor compares the endpoints.
	rpcClients := make([]worker.EventSource, 0, len(cfg.RPCURLs))
	rpcEndpoints := make(map[string]worker.LedgerSource, len(cfg.RPCURLs))
	var rpc *rpcclient.Client
	for _, url := range cfg.RPCURLs {
		client := rpcclient.NewClient(url, rpcHTTP)
		defer client.Close()
		rpcClients = append(rpcClients, client)
		rpcEndpoints[url] = client
		if rpc == nil {
			rpc = client
		}
	}
	hz := horizon.NewClient(cfg.HorizonURL)
	hz.HTTP = netclient.New(20*time.Second, cfg.HTTPKeepAlive)

	// observations stays nil unless METRICS_ENABLED. It is assigned to
	// interface fields below only when set: a nil *Metrics stored in an
	// interface is not a nil interface.
	var observations *metrics.Metrics
	if cfg.MetricsEnabled {
		observations = metrics.New()
		log.Info("Prometheus metrics enabled", "path", "/metrics")
	}
	if observations != nil && metrics.OTLPConfigured() {
		otlpExporter, err := metrics.NewOTLPExporter(ctx)
		if err != nil {
			return fmt.Errorf("configure OpenTelemetry metrics: %w", err)
		}
		defer func() {
			shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
			defer cancel()
			if err := otlpExporter.Shutdown(shutdownCtx); err != nil {
				log.Error("shut down OpenTelemetry metrics", "err", err)
			}
		}()
		otelLog := log.With("job", "otel-metrics")
		otelLog.Info("OpenTelemetry metrics export enabled")
		jobs.startEvery(ctx, "otel-metrics", time.Minute, otelLog,
			func(ctx context.Context) error { return otlpExporter.Export(ctx, observations) })
	} else if metrics.OTLPConfigured() {
		log.Warn("OTLP endpoint is set but METRICS_ENABLED is false; metrics export is disabled")
	}
	// The gauges the API always serves at /metrics. The drift monitor fills
	// them from the workers below.
	gauges := metrics.NewRegistry()

	var webhookCodec *webhook.SecretCodec
	var webhookDispatcher *webhook.Dispatcher
	if cfg.WebhookEncryptionKey != "" {
		webhookCodec, err = webhook.NewSecretCodec(cfg.WebhookEncryptionKey)
		if err != nil {
			return err
		}
		webhookDispatcher = webhook.NewDispatcher(db, webhookCodec)
	}

	// Every configured endpoint is asked for its latest ledger on each tick, so
	// an endpoint that falls behind the others is visible before it serves
	// stale events.
	driftLog := loggers.worker.With("job", "rpc-drift")
	driftMonitor := worker.NewDriftMonitor(rpcEndpoints, cfg.MaxRPCDriftLedgers, gauges, driftLog)
	if len(rpcEndpoints) > 1 {
		driftLog.Info("RPC drift detection enabled", "endpoints", len(rpcEndpoints), "max_drift_ledgers", cfg.MaxRPCDriftLedgers)
	}
	jobs.startEvery(ctx, "rpc-drift", cfg.IngestInterval, driftLog, driftMonitor.Run)

	// Ingest once before the other jobs start, so they see the listed assets.
	ingestLog := loggers.ingest.With("job", "ingest")
	if !cfg.EventFilter.All() {
		ingestLog.Info("event filter enabled", "event_types", cfg.EventFilter.Names())
	}
	ingester := &worker.Ingester{
		RPC:                    rpc,
		RPCs:                   rpcClients,
		RPCURLs:                cfg.RPCURLs,
		Store:                  db,
		ContractIDs:            []string{cfg.CoverageLedgerID, cfg.ReporterRegistryID},
		StartLedger:            cfg.StartLedger,
		Workers:                cfg.IngestWorkers,
		ReporterStaleThreshold: cfg.ReporterStaleThreshold,
		Events:                 cfg.EventFilter,
		Log:                    ingestLog,
	}
	if observations != nil {
		ingester.Metrics = observations
	}
	if err := ingester.Run(ctx); err != nil {
		ingestLog.Error("initial ingest failed", "err", err)
	}
	jobs.startEvery(ctx, "ingest", cfg.IngestInterval, ingestLog, ingester.Run)

	// Reporter registrations get their own cursor and a shorter interval, so a
	// new reporter reaches /v1/reporters within about one ledger instead of
	// waiting for the next reconcile pass. It runs once here, like the main
	// ingester, so a registration made while the process was down is indexed
	// before the API starts answering.
	reportersLog := loggers.ingest.With("job", "reporters")
	reporterIngester := &worker.Ingester{
		RPC:         rpc,
		RPCs:        rpcClients,
		RPCURLs:     cfg.RPCURLs,
		Store:       db,
		ContractIDs: []string{cfg.ReporterRegistryID},
		RegistryID:  cfg.ReporterRegistryID,
		StartLedger: cfg.StartLedger,
		Events:      cfg.EventFilter,
		Log:         reportersLog,
	}
	if err := reporterIngester.RunReporters(ctx); err != nil {
		reportersLog.Error("initial reporter ingest failed", "err", err)
	}
	jobs.startEvery(ctx, "reporters", cfg.ReporterInterval, reportersLog, reporterIngester.RunReporters)

	// Repairs what an ingestion gap lost by reading contract state back.
	// Reading is simulation, so this needs no key and runs even on an instance
	// that cannot sign. RECONCILE_INTERVAL=0 turns periodic reconciliation off.
	reconcileLog := loggers.worker.With("job", "reconcile")
	if cfg.ReconcileInterval > 0 {
		reconciler := &worker.Reconciler{
			Invoker:            &soroban.Reader{RPC: rpc},
			Store:              db,
			LedgerID:           cfg.CoverageLedgerID,
			ReporterRegistryID: cfg.ReporterRegistryID,
			Events:             cfg.EventFilter,
			Log:                reconcileLog,
		}
		if err := reconciler.Run(ctx); err != nil {
			reconcileLog.Error("initial reconcile failed", "err", err)
		}
		jobs.startEvery(ctx, "reconcile", cfg.ReconcileInterval, reconcileLog, reconciler.Run)
		reconcileLog.Info("periodic reconciliation enabled", "interval", cfg.ReconcileInterval)
	} else {
		reconcileLog.Info("periodic reconciliation disabled (RECONCILE_INTERVAL=0)")
	}

	// Records which code each contract runs, so stored events carry the
	// version that emitted them (#283). Reads the chain only for a contract
	// with no code history or after an upgrade, so most runs make no calls.
	codeLog := loggers.worker.With("job", "contract_code")
	contractCode := &worker.ContractCode{
		Code:        &soroban.CodeReader{RPC: rpc},
		Store:       db,
		ContractIDs: []string{cfg.CoverageLedgerID, cfg.ReporterRegistryID},
		Log:         codeLog,
	}
	if err := contractCode.Run(ctx); err != nil {
		codeLog.Error("initial contract code read failed", "err", err)
	}
	if cfg.ReconcileInterval > 0 {
		jobs.startEvery(ctx, "contract_code", cfg.ReconcileInterval, codeLog, contractCode.Run)
	}

	tomlLog := loggers.worker.With("job", "toml")
	tomlSync := &worker.TomlSync{
		Horizon:     hz,
		Fetcher:     stellartoml.NewFetcher(),
		Store:       db,
		Attestation: stellartoml.NewDocumentFetcher(),
		MaxAge:      cfg.TomlInterval,
		Log:         tomlLog,
		Now:         time.Now,
	}
	if webhookDispatcher != nil {
		tomlSync.Webhooks = webhookDispatcher
	}
	// Checks every minute; each asset is refreshed once per TOML_INTERVAL.
	jobs.startEvery(ctx, "toml", time.Minute, tomlLog, tomlSync.Run)

	if cfg.WebhookSigningSecret != "" {
		notifierLog := loggers.worker.With("job", "webhooks")
		notifier := &worker.WebhookNotifier{
			Store:  db,
			Secret: cfg.WebhookSigningSecret,
			Log:    notifierLog,
			Now:    time.Now,
		}
		jobs.startEvery(ctx, "webhooks", cfg.WebhookInterval, notifierLog, notifier.Run)
	}

	retentionLog := loggers.worker.With("job", "retention")
	if cfg.RetentionDays > 0 {
		retention := &worker.Retention{
			Store: db,
			Days:  cfg.RetentionDays,
			Log:   retentionLog,
			Now:   time.Now,
		}
		retentionLog.Info("retention enabled", "days", cfg.RetentionDays)
		jobs.startEvery(ctx, "retention", 24*time.Hour, retentionLog, retention.Run)
	} else {
		retentionLog.Info("retention disabled (RETENTION_DAYS=0)")
	}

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

	// Checks every minute; a new or changed registration is verified on the
	// next pass, the rest once per TOML_INTERVAL.
	anchorLog := loggers.worker.With("job", "anchors")
	anchorVerifier := &worker.AnchorVerifier{
		Horizon: hz,
		Fetcher: worker.NewAnchorFetcher(),
		Store:   db,
		MaxAge:  cfg.TomlInterval,
		Log:     anchorLog,
		Now:     time.Now,
	}
	jobs.startEvery(ctx, "anchors", time.Minute, anchorLog, anchorVerifier.Run)

	if cfg.PostingEnabled() {
		signer, err := keypair.ParseFull(cfg.PosterSecret)
		if err != nil {
			return errors.New("SUPPLY_POSTER_SECRET is not a valid secret seed")
		}
		posterLog := loggers.worker.With("job", "poster")
		poster := &worker.Poster{
			Horizon: hz,
			RPC:     rpc,
			Invoker: &soroban.Invoker{
				RPC:        rpc,
				Signer:     signer,
				Passphrase: cfg.NetworkPassphrase,
			},
			Store:        db,
			LedgerID:     cfg.CoverageLedgerID,
			RepostAfter:  cfg.RepostAfter,
			DecimalCheck: cfg.DecimalCheckEnabled,
			Log:          posterLog,
			Now:          time.Now,
		}
		if observations != nil {
			poster.Metrics = observations
		}
		// Left nil when no second Horizon is configured: comparing hz against
		// itself would always agree and prove nothing.
		if cfg.HorizonCheckURL != "" {
			check := horizon.NewClient(cfg.HorizonCheckURL)
			check.HTTP = netclient.New(20*time.Second, cfg.HTTPKeepAlive)
			poster.HorizonCheck = check
			posterLog.Info("supply cross-check enabled", "check_horizon", cfg.HorizonCheckURL)
		} else {
			posterLog.Info("supply cross-check disabled (HORIZON_CHECK_URL not set)")
		}
		posterLog.Info("supply posting enabled", "poster", signer.Address())
		jobs.startEvery(ctx, "poster", cfg.PostInterval, posterLog, poster.Run)
	} else {
		loggers.worker.Info("supply posting disabled (no poster secret configured)")
	}

	var graphqlHandler http.Handler
	if cfg.GraphQLEnabled {
		graphqlHandler = graphql.NewHandler(db, cfg.IsProduction())
		log.Info("graphql enabled", "introspection", !cfg.IsProduction())
	} else {
		log.Info("graphql disabled (ENABLE_GRAPHQL not set)")
	}

	// A malformed changelog would break the published API contract, so refuse
	// to start rather than serve it.
	changes, err := changelog.Load()
	if err != nil {
		return err
	}

	apiServer := &api.Server{
		Store: db,
		Network: api.NetworkInfo{
			NetworkPassphrase:  cfg.NetworkPassphrase,
			RPCURL:             cfg.RPCURL,
			HorizonURL:         cfg.HorizonURL,
			CoverageLedgerID:   cfg.CoverageLedgerID,
			ReporterRegistryID: cfg.ReporterRegistryID,
		},
		CORS:                 cfg.CORSOrigins,
		Log:                  loggers.api.With("component", "api"),
		Now:                  time.Now,
		Build:                build,
		GraphQL:              graphqlHandler,
		WebhookStore:         db,
		WebhookAdminToken:    cfg.WebhookAdminToken,
		WebhookAPIKeys:       cfg.WebhookAPIKeys,
		WebhookCodec:         webhookCodec,
		APIKeyAuthEnabled:    cfg.APIKeyAuthEnabled,
		APIKeyValidator:      db,
		CoverageWebhooks:     db,
		WebhookSigningSecret: cfg.WebhookSigningSecret,
		ReporterSuspensions:  db,
		Changelog:            changes,
		Events:               hub,
		// Closing ctx ends live streams so shutdown does not wait on them.
		Done:    ctx.Done(),
		Gauges:  gauges,
		Metrics: observations,
	}
	if cfg.RateLimitEnabled && (cfg.RateLimitPerIP > 0 || cfg.RateLimitPerKey > 0) {
		apiServer.RateLimit = api.NewRateLimiter(api.RateLimitConfig{
			PerIP:  cfg.RateLimitPerIP,
			PerKey: cfg.RateLimitPerKey,
			Window: cfg.RateLimitWindow,
		})
		loggers.api.Info("rate limiting enabled",
			"per_ip", cfg.RateLimitPerIP,
			"per_key", cfg.RateLimitPerKey,
			"window", cfg.RateLimitWindow.String())
	} else {
		loggers.api.Info("rate limiting disabled")
	}
	if webhookDispatcher != nil {
		apiServer.WebhookRetryer = webhookDispatcher
	}
	srv := &http.Server{
		Addr:              ":" + cfg.Port,
		Handler:           apiServer.Handler(),
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       30 * time.Second, // Bounds the time clients can spend sending request bodies.
		WriteTimeout:      30 * time.Second, // Closes connections when clients stall while receiving responses.
		IdleTimeout:       60 * time.Second, // Reclaims keep-alive connections that are left idle.
		MaxHeaderBytes:    1 << 20,          // Caps request headers at 1 MiB to limit per-connection memory use.
	}
	var (
		grpcServer *grpc.Server
		grpcErr    = make(chan error, 1)
	)
	if cfg.GRPCPort != "" && cfg.GRPCPort != "0" {
		lis, err := net.Listen("tcp", ":"+cfg.GRPCPort)
		if err != nil {
			return fmt.Errorf("listen gRPC: %w", err)
		}
		grpcServer = grpc.NewServer()
		grpcv1.RegisterIndexerServer(grpcServer, api.NewGRPCServer(apiServer))
		healthSrv := health.NewServer()
		healthSrv.SetServingStatus("", healthpb.HealthCheckResponse_SERVING)
		healthpb.RegisterHealthServer(grpcServer, healthSrv)
		reflection.Register(grpcServer)
		go func() {
			if err := grpcServer.Serve(lis); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
				grpcErr <- err
				stop()
			}
		}()
		loggers.api.Info("gRPC listening", "addr", lis.Addr())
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
	err = srv.ListenAndServe()
	stop()
	if grpcServer != nil {
		stopped := make(chan struct{})
		go func() {
			grpcServer.GracefulStop()
			close(stopped)
		}()
		select {
		case <-stopped:
		case <-time.After(cfg.ShutdownTimeout):
			grpcServer.Stop()
		}
	}
	jobs.wait(shutdownRemaining(shutdownDeadline.Load(), cfg.ShutdownTimeout), log)
	select {
	case err := <-grpcErr:
		return fmt.Errorf("serve gRPC: %w", err)
	default:
	}
	if err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}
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

// newLogger is the logger of the one-off subcommands, which have no components
// to tune separately.
func newLogger(level string) *slog.Logger {
	return slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: config.ParseLogLevel(level)}))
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
