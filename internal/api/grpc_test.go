package api

import (
	"context"
	"io"
	"log/slog"
	"math/big"
	"net"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/api/grpcv1"
	"github.com/plimsoll-protocol/plimsoll-indexer/internal/buildinfo"
	"github.com/plimsoll-protocol/plimsoll-indexer/internal/coverage"
	"github.com/plimsoll-protocol/plimsoll-indexer/internal/store"
)

func grpcTestClient(t *testing.T, f Reader) grpcv1.IndexerClient {
	t.Helper()
	apiServer := &Server{
		Store: f,
		Network: NetworkInfo{
			NetworkPassphrase:  "Test SDF Network ; September 2015",
			RPCURL:             "http://rpc",
			HorizonURL:         "http://horizon",
			CoverageLedgerID:   "CCCC",
			ReporterRegistryID: "RRRR",
		},
		Log:   slog.New(slog.NewTextHandler(io.Discard, nil)),
		Now:   func() time.Time { return now },
		Build: buildinfo.Info{Version: "1.2.3", Commit: "abc123", Go: "go1.27"},
	}
	lis := bufconn.Listen(1 << 20)
	grpcServer := grpc.NewServer()
	grpcv1.RegisterIndexerServer(grpcServer, NewGRPCServer(apiServer))
	go func() { _ = grpcServer.Serve(lis) }()
	t.Cleanup(func() {
		grpcServer.Stop()
		_ = lis.Close()
	})
	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return lis.Dial() }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("dial bufconn: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return grpcv1.NewIndexerClient(conn)
}

func assertGRPCCode(t *testing.T, err error, want codes.Code) {
	t.Helper()
	if status.Code(err) != want {
		t.Fatalf("error = %v (code %s), want code %s", err, status.Code(err), want)
	}
}

func TestGRPCSystemEndpoints(t *testing.T) {
	f := &fake{
		progress: map[string]store.Progress{
			store.LegacyIngestCursorName: {
				ScannedLedger: 90,
				EventLedger:   80,
				EventAt:       now.Add(-time.Hour),
			},
			store.ContractIngestCursorName("CCCC"): {
				ScannedLedger: 120,
				EventLedger:   100,
				EventAt:       now.Add(-2 * time.Minute),
			},
			store.ContractIngestCursorName("RRRR"): {
				ScannedLedger: 110,
				EventLedger:   105,
				EventAt:       now.Add(-time.Minute),
			},
		},
	}
	c := grpcTestClient(t, f)
	ctx := context.Background()

	net, err := c.GetNetworkInfo(ctx, &grpcv1.GetNetworkInfoRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if net.GetRpcUrl() != "http://rpc" || net.GetCoverageLedgerId() != "CCCC" || net.GetReporterRegistryId() != "RRRR" {
		t.Fatalf("network = %+v", net)
	}
	version, err := c.GetVersion(ctx, &grpcv1.GetVersionRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if version.GetVersion() != "1.2.3" || version.GetCommit() != "abc123" || version.GetGo() != "go1.27" {
		t.Fatalf("version = %+v", version)
	}
	health, err := c.GetHealth(ctx, &grpcv1.GetHealthRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if health.GetStatus() != "ok" || health.GetIngestedToLedger() != 110 || health.GetLastEventLedger() != 105 ||
		health.GetLastEventAt().AsTime() != now.Add(-time.Minute) || health.GetLastEventAgeSeconds() != 60 {
		t.Fatalf("health = %+v", health)
	}
}

func TestGRPCAssetReadsAndHistories(t *testing.T) {
	second := contractAddress(t, 0x02)
	supply := &coverage.Supply{
		Amount: big.NewInt(1000), Ledger: 10, PostedAt: now,
		BreakdownHash: breakdownHash, Poster: "GPOSTER", TxHash: "tx-supply", Source: "event",
	}
	report := coverage.Report{
		Tier: coverage.TierTranscribed, Amount: big.NewInt(1100), AsOf: now, PostedAt: now,
		Reporter: "GREPORTER", DocHash: "doc-hash", DocURI: "https://example.org/report",
		TxHash: "tx-report", Source: "event",
	}
	secondReport := coverage.Report{
		Tier: coverage.TierIssuerSigned, Amount: big.NewInt(1200), AsOf: now.Add(time.Hour),
		PostedAt: now.Add(time.Hour), Reporter: "GREPORTER2", DocHash: "doc-hash-2",
		DocURI: "https://example.org/report2", TxHash: "tx-report-2", Source: "event",
	}
	f := &fake{
		assets: []coverage.Asset{
			{SAC: sac, Code: "PUSD", Issuer: "GISSUER", ListedLedger: 10, ListedAt: now},
			{SAC: second, Code: "PABC", Issuer: "GISSUER", ListedLedger: 11, ListedAt: now},
		},
		supply:          map[string]*coverage.Supply{sac: supply, second: supply},
		reports:         map[string]map[uint32]coverage.Report{sac: {coverage.TierTranscribed: report}, second: {coverage.TierIssuerSigned: secondReport}},
		tierHistory:     map[string][]coverage.Report{sac: {report, secondReport}},
		supplySeries:    map[string][]coverage.Supply{sac: {*supply}},
		reportSeries:    map[string][]coverage.Report{sac: {report}},
		progress:        map[string]store.Progress{},
		reporterReports: map[string][]store.ReporterReportRow{},
	}
	c := grpcTestClient(t, f)
	ctx := context.Background()

	page, err := c.ListAssets(ctx, &grpcv1.ListAssetsRequest{Limit: 1})
	if err != nil {
		t.Fatal(err)
	}
	if len(page.GetAssets()) != 1 || page.GetAssets()[0].GetCode() != "PABC" || page.GetNextCursor() == "" {
		t.Fatalf("first asset page = %+v", page)
	}
	nextPage, err := c.ListAssets(ctx, &grpcv1.ListAssetsRequest{Limit: 1, Cursor: page.GetNextCursor()})
	if err != nil {
		t.Fatal(err)
	}
	if len(nextPage.GetAssets()) != 1 || nextPage.GetAssets()[0].GetCode() != "PUSD" || nextPage.GetNextCursor() != "" {
		t.Fatalf("second asset page = %+v", nextPage)
	}

	a, err := c.GetAsset(ctx, &grpcv1.GetAssetRequest{Sac: sac})
	if err != nil {
		t.Fatal(err)
	}
	if a.GetSac() != sac || a.GetSupply().GetAmount() != "1000" || a.GetReports()["transcribed"].GetAmount() != "1100" ||
		a.GetCoverage().GetBps() != 11000 || a.GetCoverage().GetRatio() != "110.00%" || a.GetToml() != "null" {
		t.Fatalf("asset = %+v", a)
	}

	search, err := c.SearchAssets(ctx, &grpcv1.SearchAssetsRequest{Q: "PUSD"})
	if err != nil || len(search.GetAssets()) != 1 || search.GetAssets()[0].GetSac() != sac {
		t.Fatalf("search = %+v, err=%v", search, err)
	}
	batch, err := c.GetAssetsBatch(ctx, &grpcv1.GetAssetsBatchRequest{Sacs: []string{sac, sac}})
	if err != nil || len(batch.GetAssets()) != 1 {
		t.Fatalf("batch = %+v, err=%v", batch, err)
	}

	historySupply, err := c.GetAssetSupply(ctx, &grpcv1.GetAssetSupplyRequest{Sac: sac})
	if err != nil || historySupply.GetTotal() != 12 || len(historySupply.GetSupply()) != 1 ||
		historySupply.GetSupply()[0].GetAmount() != "1000" {
		t.Fatalf("supply history = %+v, err=%v", historySupply, err)
	}
	reports, err := c.GetAssetReports(ctx, &grpcv1.GetAssetReportsRequest{Sac: sac})
	if err != nil || reports.GetTotal() != 34 || len(reports.GetReports()) != 1 ||
		reports.GetReports()[0].GetTier() != "transcribed" {
		t.Fatalf("report history = %+v, err=%v", reports, err)
	}
	nowCoverage, err := c.GetAssetCoverageNow(ctx, &grpcv1.GetAssetCoverageNowRequest{Sac: sac})
	if err != nil || nowCoverage.GetBps() != 11000 || nowCoverage.GetTier() != "transcribed" ||
		nowCoverage.GetReporter() != "GREPORTER" {
		t.Fatalf("coverage now = %+v, err=%v", nowCoverage, err)
	}
	covered, err := c.GetAssetCovered(ctx, &grpcv1.GetAssetCoveredRequest{Sac: sac})
	if err != nil || !covered.GetCovered() || covered.GetReason() != "covered" {
		t.Fatalf("covered = %+v, err=%v", covered, err)
	}
	covered, err = c.GetAssetCovered(ctx, &grpcv1.GetAssetCoveredRequest{
		Sac: sac, MinBps: ptrUint32(12000), MaxAge: durationpb.New(24 * time.Hour),
	})
	if err != nil || covered.GetCovered() || covered.GetReason() != "under_backed" {
		t.Fatalf("under-backed covered = %+v, err=%v", covered, err)
	}

	series, err := c.GetAssetCoverageSeries(ctx, &grpcv1.GetAssetCoverageSeriesRequest{
		Sac:      sac,
		From:     timestamppb.New(now.Add(-2 * time.Hour)),
		To:       timestamppb.New(now.Add(time.Hour)),
		Interval: "1h",
	})
	if err != nil || series.GetInterval() != "1h" || len(series.GetPoints()) != 4 ||
		series.GetPoints()[3].GetCoverage().GetBps() != 11000 {
		t.Fatalf("coverage series = %+v, err=%v", series, err)
	}

	tier, err := c.GetAssetTierHistory(ctx, &grpcv1.GetAssetTierHistoryRequest{Sac: sac})
	if err != nil || len(tier.GetChanges()) != 2 || tier.GetChanges()[0].GetTier() != "transcribed" ||
		tier.GetChanges()[1].GetPreviousTier() != "transcribed" || tier.GetChanges()[1].GetTier() != "issuer_signed" {
		t.Fatalf("tier history = %+v, err=%v", tier, err)
	}

	batchCov, err := c.BatchCoverage(ctx, &grpcv1.BatchCoverageRequest{Sacs: []string{sac, second}})
	if err != nil || len(batchCov.GetAssets()) != 2 || batchCov.GetAssets()[0].GetCoverage().GetBps() != 11000 {
		t.Fatalf("batch coverage = %+v, err=%v", batchCov, err)
	}
}

func TestGRPCListingsAndStats(t *testing.T) {
	website := "https://acme.example"
	score := int32(42)
	f := &fake{
		assets: []coverage.Asset{{SAC: sac, Code: "PUSD", Issuer: "GISSUER", ListedLedger: 10, ListedAt: now}},
		supply: map[string]*coverage.Supply{sac: {Amount: big.NewInt(1000), Ledger: 10, PostedAt: now}},
		reports: map[string]map[uint32]coverage.Report{
			sac: {coverage.TierTranscribed: {Tier: coverage.TierTranscribed, Amount: big.NewInt(1100), AsOf: now, PostedAt: now, Reporter: "G1"}},
		},
		allDisputes: []coverage.Dispute{{
			SAC: sac, Reporter: "G1", Disputer: "G2", Status: "open", ReportAsOf: now,
			OpenedLedger: 7, OpenedAt: now, TxHash: "tx-dispute",
		}},
		reporterList: []coverage.Reporter{{
			Address: "G1", Role: coverage.RoleAuditor, Name: "Acme", DisplayName: "Acme",
			WebsiteURI: &website, Active: true, UpdatedAt: now, Tier: coverage.TierAuditorSigned,
			AssetCount: 1, ReportCount: 2, ReputationScore: &score,
		}},
		stats: store.Stats{
			TotalAssets: 1, CoveredAssets: 1, TotalReporters: 2, ActiveReporters: 1,
			ReportsToday: 3, LastEventAt: &now,
		},
	}
	c := grpcTestClient(t, f)
	ctx := context.Background()

	reporters, err := c.ListReporters(ctx, &grpcv1.ListReportersRequest{})
	if err != nil || len(reporters.GetReporters()) != 1 {
		t.Fatalf("reporters = %+v, err=%v", reporters, err)
	}
	r := reporters.GetReporters()[0]
	if r.GetAddress() != "G1" || r.GetRole() != "auditor" || r.GetTier() != "auditor_signed" ||
		r.GetWebsiteUri() != website || r.GetReputationScore() != score {
		t.Fatalf("reporter = %+v", r)
	}

	disputes, err := c.ListDisputes(ctx, &grpcv1.ListDisputesRequest{Sac: sac, Status: "open"})
	if err != nil || len(disputes.GetDisputes()) != 1 || disputes.GetDisputes()[0].GetSac() != sac ||
		disputes.GetDisputes()[0].GetTxHash() != "tx-dispute" {
		t.Fatalf("disputes = %+v, err=%v", disputes, err)
	}
	if f.disputeQuery.SAC != sac || f.disputeQuery.Status != "open" {
		t.Fatalf("dispute filter = %+v", f.disputeQuery)
	}

	issuers, err := c.ListIssuers(ctx, &grpcv1.ListIssuersRequest{})
	if err != nil || len(issuers.GetIssuers()) != 1 {
		t.Fatalf("issuers = %+v, err=%v", issuers, err)
	}
	issue := issuers.GetIssuers()[0]
	if issue.GetIssuer() != "GISSUER" || issue.GetAssetCount() != 1 || !issue.GetCovered() ||
		len(issue.GetAssets()) != 1 || issue.GetAssets()[0].GetCoverage().GetBps() != 11000 {
		t.Fatalf("issuer = %+v", issue)
	}

	stats, err := c.GetStats(ctx, &grpcv1.GetStatsRequest{})
	if err != nil || stats.GetTotalAssets() != 1 || stats.GetCoveredAssets() != 1 ||
		stats.GetTotalReporters() != 2 || stats.GetActiveReporters() != 1 ||
		stats.GetReportsToday() != 3 || stats.GetIngestLagSeconds() != 0 {
		t.Fatalf("stats = %+v, err=%v", stats, err)
	}
	if f.statsCalls != 1 {
		t.Fatalf("stats calls = %d, want 1 cached read", f.statsCalls)
	}
}

func TestGRPCInvalidAndMissingRequests(t *testing.T) {
	f := &fake{
		progress:    map[string]store.Progress{},
		tierHistory: map[string][]coverage.Report{},
	}
	c := grpcTestClient(t, f)
	ctx := context.Background()

	_, err := c.GetAsset(ctx, &grpcv1.GetAssetRequest{Sac: "not-a-sac"})
	assertGRPCCode(t, err, codes.InvalidArgument)
	_, err = c.GetAsset(ctx, &grpcv1.GetAssetRequest{Sac: sac})
	assertGRPCCode(t, err, codes.NotFound)
	_, err = c.GetAssetCoverageNow(ctx, &grpcv1.GetAssetCoverageNowRequest{Sac: sac})
	assertGRPCCode(t, err, codes.NotFound)
	_, err = c.SearchAssets(ctx, &grpcv1.SearchAssetsRequest{Q: "  "})
	assertGRPCCode(t, err, codes.InvalidArgument)
	_, err = c.ListAssets(ctx, &grpcv1.ListAssetsRequest{Cursor: "bad"})
	assertGRPCCode(t, err, codes.InvalidArgument)
	_, err = c.ListAssets(ctx, &grpcv1.ListAssetsRequest{MinTier: 9})
	assertGRPCCode(t, err, codes.InvalidArgument)
	_, err = c.ListAssets(ctx, &grpcv1.ListAssetsRequest{Limit: 500})
	assertGRPCCode(t, err, codes.InvalidArgument)
	_, err = c.GetAssetsBatch(ctx, &grpcv1.GetAssetsBatchRequest{})
	assertGRPCCode(t, err, codes.InvalidArgument)
	_, err = c.GetAssetsBatch(ctx, &grpcv1.GetAssetsBatchRequest{Sacs: []string{"bad"}})
	assertGRPCCode(t, err, codes.InvalidArgument)
	_, err = c.BatchCoverage(ctx, &grpcv1.BatchCoverageRequest{})
	assertGRPCCode(t, err, codes.InvalidArgument)
	_, err = c.GetAssetCovered(ctx, &grpcv1.GetAssetCoveredRequest{Sac: sac, MaxAge: durationpb.New(0)})
	assertGRPCCode(t, err, codes.InvalidArgument)
	_, err = c.ListDisputes(ctx, &grpcv1.ListDisputesRequest{Status: "maybe"})
	assertGRPCCode(t, err, codes.InvalidArgument)
	_, err = c.ListDisputes(ctx, &grpcv1.ListDisputesRequest{Sac: "bad"})
	assertGRPCCode(t, err, codes.InvalidArgument)
	_, err = c.ListDisputes(ctx, &grpcv1.ListDisputesRequest{Reporter: "bad"})
	assertGRPCCode(t, err, codes.InvalidArgument)
	_, err = c.ListReporters(ctx, &grpcv1.ListReportersRequest{Sort: "bad"})
	assertGRPCCode(t, err, codes.InvalidArgument)
	_, err = c.ListReporters(ctx, &grpcv1.ListReportersRequest{Order: "bad"})
	assertGRPCCode(t, err, codes.InvalidArgument)
	_, err = c.ListIssuers(ctx, &grpcv1.ListIssuersRequest{Cursor: "bad"})
	assertGRPCCode(t, err, codes.InvalidArgument)
	_, err = c.GetAssetCoverageSeries(ctx, &grpcv1.GetAssetCoverageSeriesRequest{Sac: sac, Interval: "1s"})
	assertGRPCCode(t, err, codes.InvalidArgument)
}

func ptrUint32(v uint32) *uint32 { return &v }
