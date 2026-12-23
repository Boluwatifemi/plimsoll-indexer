package api

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/stellar/go-stellar-sdk/strkey"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/api/grpcv1"
	"github.com/plimsoll-protocol/plimsoll-indexer/internal/coverage"
	"github.com/plimsoll-protocol/plimsoll-indexer/internal/store"
)

// GRPCServer serves the protobuf read API described in proto/plimsoll/v1.
// It answers from the same store and conversion rules as the HTTP handlers.
type GRPCServer struct {
	grpcv1.UnimplementedIndexerServer
	api *Server
}

// NewGRPCServer wraps an HTTP API server's dependencies in the gRPC service.
func NewGRPCServer(s *Server) *GRPCServer {
	return &GRPCServer{api: s}
}

func (g *GRPCServer) now() time.Time {
	if g.api.Now != nil {
		return g.api.Now()
	}
	return time.Now()
}

func (g *GRPCServer) fail(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, store.ErrNotFound) {
		return status.Error(codes.NotFound, "not found")
	}
	if g.api.Log != nil {
		g.api.Log.Error("grpc request failed", "err", err)
	}
	return status.Error(codes.Internal, "internal error")
}

func grpcInvalid(format string, args ...any) error {
	return status.Errorf(codes.InvalidArgument, format, args...)
}

func validSAC(sac string) error {
	if !strkey.IsValidContractAddress(sac) {
		return grpcInvalid("sac must be a contract strkey")
	}
	return nil
}

func grpcTier(tier uint32) (uint32, error) {
	if tier == 0 {
		return coverage.TierTranscribed, nil
	}
	if tier > coverage.TierAuditorSigned {
		return 0, grpcInvalid("min_tier must be 1, 2 or 3")
	}
	return tier, nil
}

func grpcLimit(v uint32, def, max int) (int, error) {
	if v == 0 {
		return def, nil
	}
	if v > uint32(max) {
		return 0, grpcInvalid("limit must be between 1 and %d", max)
	}
	return int(v), nil
}

func (g *GRPCServer) requireAsset(ctx context.Context, sac string) error {
	if _, err := g.api.Store.GetAsset(ctx, sac); err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return status.Error(codes.NotFound, "asset not listed")
		}
		return g.fail(err)
	}
	return nil
}

// ---- conversions ----------------------------------------------------------

func ts(t time.Time) *timestamppb.Timestamp {
	if t.IsZero() {
		return nil
	}
	return timestamppb.New(t.UTC())
}

func tsRequired(t time.Time) *timestamppb.Timestamp {
	return timestamppb.New(t.UTC())
}

func stringValue(p *string) *string {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

func supplyProto(sp *coverage.Supply) *grpcv1.Supply {
	if sp == nil {
		return nil
	}
	return &grpcv1.Supply{
		Amount:          sp.Amount.String(),
		Ledger:          sp.Ledger,
		PostedAt:        ts(sp.PostedAt),
		BreakdownHash:   sp.BreakdownHash,
		Poster:          sp.Poster,
		TxHash:          sp.TxHash,
		Source:          sp.Source,
		ProtocolVersion: stringValue(sp.ProtocolVersion),
	}
}

func reportProto(r coverage.Report) *grpcv1.Report {
	out := &grpcv1.Report{
		Tier:            coverage.TierName(r.Tier),
		Amount:          r.Amount.String(),
		AsOf:            ts(r.AsOf),
		PostedAt:        ts(r.PostedAt),
		Reporter:        r.Reporter,
		DocHash:         r.DocHash,
		DocUri:          r.DocURI,
		TxHash:          r.TxHash,
		Source:          r.Source,
		ProtocolVersion: stringValue(r.ProtocolVersion),
	}
	if r.DocCheck != "" {
		check := r.DocCheck
		out.DocCheck = &check
	}
	return out
}

func coverageProto(c *coverageJSON) *grpcv1.Coverage {
	if c == nil {
		return nil
	}
	out := &grpcv1.Coverage{
		Tier:             c.Tier,
		Supply:           c.Supply,
		Reserves:         c.Reserves,
		SupplyLedger:     c.SupplyLedger,
		SupplyPostedAt:   tsRequired(c.SupplyPostedAt),
		ReportAsOf:       tsRequired(c.ReportAsOf),
		ReportAgeSeconds: c.ReportAgeSecs,
		SupplyAgeSeconds: c.SupplyAgeSecs,
		Reporter:         c.Reporter,
		DocUri:           c.DocURI,
	}
	if c.Bps != nil {
		bps := *c.Bps
		out.Bps = &bps
	}
	out.Ratio = stringValue(c.Ratio)
	return out
}

func assetProto(a assetJSON) *grpcv1.Asset {
	out := &grpcv1.Asset{
		Sac:          a.SAC,
		Code:         a.Code,
		Issuer:       a.Issuer,
		ListedLedger: a.ListedLedger,
		ListedAt:     ts(a.ListedAt),
		Toml:         string(a.Toml),
		TomlError:    stringValue(a.TomlError),
		Reports:      make(map[string]*grpcv1.Report, len(a.Reports)),
		Coverage:     coverageProto(a.Coverage),
	}
	if a.TomlCheckedAt != nil {
		out.TomlCheckedAt = ts(*a.TomlCheckedAt)
	}
	if a.Supply != nil {
		out.Supply = supplyProto(&a.Supply.Supply)
	}
	for tier, rep := range a.Reports {
		out.Reports[tier] = reportProto(rep.Report)
	}
	return out
}

func anchorProto(a *coverage.ReporterAnchor) *grpcv1.ReporterAnchor {
	if a == nil {
		return nil
	}
	return &grpcv1.ReporterAnchor{
		Status:     a.Status,
		HomeDomain: a.HomeDomain,
		CheckedAt:  ts(a.CheckedAt),
		VerifiedAt: tsPtr(a.VerifiedAt),
	}
}

func tsPtr(t *time.Time) *timestamppb.Timestamp {
	if t == nil {
		return nil
	}
	return ts(*t)
}

func reporterProto(r reporterJSON) *grpcv1.Reporter {
	out := &grpcv1.Reporter{
		Address:         r.Address,
		Role:            r.Role,
		Name:            r.Name,
		DisplayName:     r.DisplayName,
		WebsiteUri:      stringValue(r.WebsiteURI),
		ContactHash:     stringValue(r.ContactHash),
		Active:          r.Active,
		UpdatedAt:       ts(r.UpdatedAt),
		DeletedAt:       tsPtr(r.DeletedAt),
		SuspendedUntil:  tsPtr(r.SuspendedUntil),
		Tier:            stringValue(r.Tier),
		AssetCount:      int32(r.AssetCount),
		ReportCount:     int32(r.ReportCount),
		ReputationScore: r.ReputationScore,
		ExpiresAt:       tsPtr(r.ExpiresAt),
		Anchor:          anchorProto(r.Anchor),
	}
	if r.UpdatedAt.IsZero() {
		out.UpdatedAt = nil
	}
	return out
}

func disputeProto(d coverage.Dispute, withSAC bool) *grpcv1.Dispute {
	out := &grpcv1.Dispute{
		Reporter:        d.Reporter,
		Disputer:        d.Disputer,
		Status:          d.Status,
		Resolution:      d.Resolution,
		ReportAsOf:      ts(d.ReportAsOf),
		HoldUntilLedger: d.HoldUntilLedger,
		OpenedLedger:    d.OpenedLedger,
		OpenedAt:        ts(d.OpenedAt),
		ResolvedAt:      tsPtr(d.ResolvedAt),
		TxHash:          d.TxHash,
	}
	if withSAC {
		out.Sac = d.SAC
	}
	if d.ResolvedLedger != nil {
		v := *d.ResolvedLedger
		out.ResolvedLedger = &v
	}
	return out
}

func issuerProto(entry issuerJSON) *grpcv1.Issuer {
	out := &grpcv1.Issuer{
		Issuer:     entry.Issuer,
		AssetCount: int32(entry.AssetCount),
		Covered:    entry.Covered,
		Assets:     make([]*grpcv1.IssuerAsset, 0, len(entry.Assets)),
	}
	for _, a := range entry.Assets {
		item := &grpcv1.IssuerAsset{
			Sac:      a.SAC,
			Code:     a.Code,
			ListedAt: ts(a.ListedAt),
		}
		if a.Coverage != nil {
			c := &grpcv1.IssuerCoverage{
				Tier:     a.Coverage.Tier,
				AsOf:     ts(a.Coverage.AsOf),
				Reporter: a.Coverage.Reporter,
				Covered:  a.Coverage.Covered,
			}
			if a.Coverage.Bps != nil {
				bps := *a.Coverage.Bps
				c.Bps = &bps
			}
			item.Coverage = c
		}
		out.Assets = append(out.Assets, item)
	}
	return out
}

// ---- cursor helpers -------------------------------------------------------

func decodeAssetCursor(token string) (*assetCursor, error) {
	if token == "" {
		return nil, nil
	}
	raw, err := base64.RawURLEncoding.DecodeString(token)
	if err != nil || base64.RawURLEncoding.EncodeToString(raw) != token {
		return nil, grpcInvalid("invalid cursor")
	}
	var cursor assetCursor
	dec := json.NewDecoder(strings.NewReader(string(raw)))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&cursor); err != nil || cursor.Version != 1 || cursor.Code == "" || cursor.Issuer == "" {
		return nil, grpcInvalid("invalid cursor")
	}
	var trailing any
	if err := dec.Decode(&trailing); err != io.EOF {
		return nil, grpcInvalid("invalid cursor")
	}
	return &cursor, nil
}

func decodeIssuerCursor(token string) (*issuerCursor, error) {
	if token == "" {
		return nil, nil
	}
	raw, err := base64.RawURLEncoding.DecodeString(token)
	if err != nil || base64.RawURLEncoding.EncodeToString(raw) != token {
		return nil, grpcInvalid("invalid cursor")
	}
	var cursor issuerCursor
	dec := json.NewDecoder(strings.NewReader(string(raw)))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&cursor); err != nil || cursor.Version != 1 || cursor.AssetCount < 1 || cursor.Issuer == "" {
		return nil, grpcInvalid("invalid cursor")
	}
	var trailing any
	if err := dec.Decode(&trailing); err != io.EOF {
		return nil, grpcInvalid("invalid cursor")
	}
	return &cursor, nil
}

// ---- system ---------------------------------------------------------------

func (g *GRPCServer) GetNetworkInfo(context.Context, *grpcv1.GetNetworkInfoRequest) (*grpcv1.NetworkInfo, error) {
	n := g.api.Network
	return &grpcv1.NetworkInfo{
		NetworkPassphrase:  n.NetworkPassphrase,
		RpcUrl:             n.RPCURL,
		HorizonUrl:         n.HorizonURL,
		CoverageLedgerId:   n.CoverageLedgerID,
		ReporterRegistryId: n.ReporterRegistryID,
	}, nil
}

func (g *GRPCServer) GetVersion(context.Context, *grpcv1.GetVersionRequest) (*grpcv1.VersionInfo, error) {
	b := g.api.Build
	return &grpcv1.VersionInfo{Version: b.Version, Commit: b.Commit, Go: b.Go}, nil
}

func (g *GRPCServer) GetHealth(ctx context.Context, _ *grpcv1.GetHealthRequest) (*grpcv1.HealthResponse, error) {
	if err := g.api.Store.Ping(ctx); err != nil {
		return nil, status.Error(codes.Unavailable, "database is unavailable")
	}
	p, err := g.api.Store.Progress(ctx, store.LegacyIngestCursorName)
	if err != nil {
		return nil, status.Error(codes.Unavailable, "ingest progress is unavailable")
	}
	n := g.api.Network
	if n.CoverageLedgerID != "" && n.ReporterRegistryID != "" {
		ids := []string{n.CoverageLedgerID, n.ReporterRegistryID}
		scanned := make([]uint32, 0, len(ids))
		var eventLedger uint32
		eventAt := p.EventAt
		for _, id := range ids {
			stream, err := g.api.Store.Progress(ctx, store.ContractIngestCursorName(id))
			if err != nil {
				return nil, status.Error(codes.Unavailable, "ingest progress is unavailable")
			}
			scanned = append(scanned, stream.ScannedLedger)
			if stream.EventLedger > eventLedger {
				eventLedger = stream.EventLedger
			}
			if stream.EventAt.After(eventAt) {
				eventAt = stream.EventAt
			}
		}
		p.ScannedLedger = scanned[0]
		for _, ledger := range scanned[1:] {
			if ledger < p.ScannedLedger {
				p.ScannedLedger = ledger
			}
		}
		if eventLedger > p.EventLedger {
			p.EventLedger = eventLedger
		}
		p.EventAt = eventAt
	}
	out := &grpcv1.HealthResponse{
		Status:           "ok",
		IngestedToLedger: p.ScannedLedger,
		LastEventLedger:  p.EventLedger,
	}
	if !p.EventAt.IsZero() {
		out.LastEventAt = tsRequired(p.EventAt)
		age := int64(g.now().Sub(p.EventAt).Seconds())
		out.LastEventAgeSeconds = &age
	}
	return out, nil
}

// ---- assets ---------------------------------------------------------------

func (g *GRPCServer) ListAssets(ctx context.Context, req *grpcv1.ListAssetsRequest) (*grpcv1.ListAssetsResponse, error) {
	minTier, err := grpcTier(req.MinTier)
	if err != nil {
		return nil, err
	}
	limit, err := grpcLimit(req.Limit, 50, 200)
	if err != nil {
		return nil, err
	}
	cursor, err := decodeAssetCursor(req.Cursor)
	if err != nil {
		return nil, err
	}
	var assets []coverage.Asset
	if pageStore, ok := g.api.Store.(assetPageReader); ok {
		afterCode, afterIssuer := "", ""
		if cursor != nil {
			afterCode, afterIssuer = cursor.Code, cursor.Issuer
		}
		assets, err = pageStore.ListAssetsPage(ctx, limit+1, afterCode, afterIssuer)
	} else {
		var all []coverage.Asset
		all, err = g.api.Store.ListAssets(ctx)
		if err == nil {
			sortAssets(all)
			start := 0
			if cursor != nil {
				for i := range all {
					if all[i].Code > cursor.Code ||
						(all[i].Code == cursor.Code && all[i].Issuer > cursor.Issuer) {
						start = i
						break
					}
					if i == len(all)-1 {
						start = len(all)
					}
				}
			}
			end := start + limit + 1
			if end > len(all) {
				end = len(all)
			}
			assets = all[start:end]
		}
	}
	if err != nil {
		return nil, g.fail(err)
	}
	hasNext := len(assets) > limit
	if hasNext {
		assets = assets[:limit]
	}
	sacs := make([]string, 0, len(assets))
	for _, a := range assets {
		sacs = append(sacs, a.SAC)
	}
	supplies, err := g.api.Store.LatestSupplies(ctx, sacs)
	if err != nil {
		return nil, g.fail(err)
	}
	reports, err := g.api.Store.LatestReportsBySAC(ctx, sacs)
	if err != nil {
		return nil, g.fail(err)
	}
	out := &grpcv1.ListAssetsResponse{Assets: make([]*grpcv1.Asset, 0, len(assets))}
	for _, a := range assets {
		doc, err := g.api.assembleWithData(ctx, a, supplies[a.SAC], reports[a.SAC], minTier)
		if err != nil {
			return nil, g.fail(err)
		}
		out.Assets = append(out.Assets, assetProto(doc))
	}
	if hasNext {
		last := assets[len(assets)-1]
		next := encodeAssetCursor(assetCursor{Version: 1, Code: last.Code, Issuer: last.Issuer})
		out.NextCursor = &next
	}
	return out, nil
}

func (g *GRPCServer) GetAsset(ctx context.Context, req *grpcv1.GetAssetRequest) (*grpcv1.Asset, error) {
	if err := validSAC(req.Sac); err != nil {
		return nil, err
	}
	minTier, err := grpcTier(req.MinTier)
	if err != nil {
		return nil, err
	}
	a, err := g.api.Store.GetAsset(ctx, req.Sac)
	if errors.Is(err, store.ErrNotFound) {
		return nil, status.Error(codes.NotFound, "asset not listed")
	}
	if err != nil {
		return nil, g.fail(err)
	}
	doc, err := g.api.assemble(ctx, a, minTier)
	if err != nil {
		return nil, g.fail(err)
	}
	return assetProto(doc), nil
}

func (g *GRPCServer) SearchAssets(ctx context.Context, req *grpcv1.SearchAssetsRequest) (*grpcv1.ListAssetsResponse, error) {
	q := strings.TrimSpace(req.Q)
	if q == "" {
		return nil, grpcInvalid("q is required and cannot be empty")
	}
	minTier, err := grpcTier(req.MinTier)
	if err != nil {
		return nil, err
	}
	assets, err := g.api.Store.SearchAssets(ctx, q)
	if err != nil {
		return nil, g.fail(err)
	}
	if len(assets) > 20 {
		assets = assets[:20]
	}
	out := &grpcv1.ListAssetsResponse{Assets: make([]*grpcv1.Asset, 0, len(assets))}
	for _, a := range assets {
		doc, err := g.api.assemble(ctx, a, minTier)
		if err != nil {
			return nil, g.fail(err)
		}
		out.Assets = append(out.Assets, assetProto(doc))
	}
	return out, nil
}

func (g *GRPCServer) GetAssetsBatch(ctx context.Context, req *grpcv1.GetAssetsBatchRequest) (*grpcv1.ListAssetsResponse, error) {
	if len(req.Sacs) == 0 || len(req.Sacs) > maxBatchAssets {
		return nil, grpcInvalid("sacs must contain 1 to %d addresses", maxBatchAssets)
	}
	minTier, err := grpcTier(req.MinTier)
	if err != nil {
		return nil, err
	}
	seen := make(map[string]bool, len(req.Sacs))
	sacs := make([]string, 0, len(req.Sacs))
	for _, sac := range req.Sacs {
		if err := validSAC(sac); err != nil {
			return nil, err
		}
		if !seen[sac] {
			seen[sac] = true
			sacs = append(sacs, sac)
		}
	}
	found, err := g.api.Store.GetAssets(ctx, sacs)
	if err != nil {
		return nil, g.fail(err)
	}
	assets := make(map[string]coverage.Asset, len(found))
	for _, a := range found {
		assets[a.SAC] = a
	}
	supplies, err := g.api.Store.LatestSupplies(ctx, sacs)
	if err != nil {
		return nil, g.fail(err)
	}
	reports, err := g.api.Store.LatestReportsBySAC(ctx, sacs)
	if err != nil {
		return nil, g.fail(err)
	}
	out := &grpcv1.ListAssetsResponse{Assets: make([]*grpcv1.Asset, 0, len(assets))}
	for _, sac := range sacs {
		a, ok := assets[sac]
		if !ok {
			continue
		}
		doc, err := g.api.assembleWithData(ctx, a, supplies[sac], reports[sac], minTier)
		if err != nil {
			return nil, g.fail(err)
		}
		out.Assets = append(out.Assets, assetProto(doc))
	}
	return out, nil
}

// ---- asset history and coverage ------------------------------------------

func (g *GRPCServer) GetAssetSupply(ctx context.Context, req *grpcv1.GetAssetSupplyRequest) (*grpcv1.GetAssetSupplyResponse, error) {
	if err := validSAC(req.Sac); err != nil {
		return nil, err
	}
	limit, err := grpcLimit(req.Limit, 100, 1000)
	if err != nil {
		return nil, err
	}
	if err := g.requireAsset(ctx, req.Sac); err != nil {
		return nil, err
	}
	total, err := g.api.Store.SupplyHistoryCount(ctx, req.Sac)
	if err != nil {
		return nil, g.fail(err)
	}
	list, err := g.api.Store.SupplyHistory(ctx, req.Sac, limit)
	if err != nil {
		return nil, g.fail(err)
	}
	out := &grpcv1.GetAssetSupplyResponse{Total: total, Supply: make([]*grpcv1.Supply, 0, len(list))}
	for i := range list {
		out.Supply = append(out.Supply, supplyProto(&list[i]))
	}
	return out, nil
}

func (g *GRPCServer) GetAssetReports(ctx context.Context, req *grpcv1.GetAssetReportsRequest) (*grpcv1.GetAssetReportsResponse, error) {
	if err := validSAC(req.Sac); err != nil {
		return nil, err
	}
	limit, err := grpcLimit(req.Limit, 100, 1000)
	if err != nil {
		return nil, err
	}
	if err := g.requireAsset(ctx, req.Sac); err != nil {
		return nil, err
	}
	total, err := g.api.Store.ReportHistoryCount(ctx, req.Sac)
	if err != nil {
		return nil, g.fail(err)
	}
	list, err := g.api.Store.ReportHistory(ctx, req.Sac, limit)
	if err != nil {
		return nil, g.fail(err)
	}
	out := &grpcv1.GetAssetReportsResponse{Total: total, Reports: make([]*grpcv1.Report, 0, len(list))}
	for _, rep := range list {
		out.Reports = append(out.Reports, reportProto(rep))
	}
	return out, nil
}

func (g *GRPCServer) GetAssetCoverageNow(ctx context.Context, req *grpcv1.GetAssetCoverageNowRequest) (*grpcv1.CoverageNow, error) {
	if err := validSAC(req.Sac); err != nil {
		return nil, err
	}
	if err := g.requireAsset(ctx, req.Sac); err != nil {
		return nil, err
	}
	supplies, err := g.api.Store.LatestSupplies(ctx, []string{req.Sac})
	if err != nil {
		return nil, g.fail(err)
	}
	reports, err := g.api.Store.LatestReportsBySAC(ctx, []string{req.Sac})
	if err != nil {
		return nil, g.fail(err)
	}
	res := coverage.Compute(supplies[req.Sac], reports[req.Sac], coverage.TierTranscribed)
	if res == nil {
		return nil, status.Error(codes.NotFound, "no live coverage report")
	}
	out := &grpcv1.CoverageNow{
		Tier:     coverage.TierName(res.Tier),
		AsOf:     tsRequired(res.ReportAsOf),
		Reporter: res.ReportReporter,
	}
	if !res.NothingIsOwed {
		bps := res.Bps
		out.Bps = &bps
	}
	return out, nil
}

func (g *GRPCServer) GetAssetCoverageSeries(ctx context.Context, req *grpcv1.GetAssetCoverageSeriesRequest) (*grpcv1.GetAssetCoverageSeriesResponse, error) {
	if err := validSAC(req.Sac); err != nil {
		return nil, err
	}
	minTier, err := grpcTier(req.MinTier)
	if err != nil {
		return nil, err
	}
	to := g.now().UTC()
	if req.To != nil {
		to = req.To.AsTime().UTC()
	}
	from := to.Add(-24 * time.Hour)
	if req.From != nil {
		from = req.From.AsTime().UTC()
	}
	interval, rawInterval, err := grpcInterval(req.Interval)
	if err != nil {
		return nil, err
	}
	if !from.Before(to) {
		return nil, grpcInvalid("from must be before to")
	}
	if to.Sub(from)/interval+1 > maxSeriesPoints {
		return nil, grpcInvalid("range has more than 1000 points; use a larger interval")
	}
	if err := g.requireAsset(ctx, req.Sac); err != nil {
		return nil, err
	}
	supply, err := g.api.Store.SeriesSupply(ctx, req.Sac, from, to)
	if err != nil {
		return nil, g.fail(err)
	}
	reports, err := g.api.Store.SeriesReports(ctx, req.Sac, from, to)
	if err != nil {
		return nil, g.fail(err)
	}
	points := coverage.Series(supply, reports, minTier, from, to, interval)
	out := &grpcv1.GetAssetCoverageSeriesResponse{
		Sac:      req.Sac,
		MinTier:  coverage.TierName(minTier),
		Interval: rawInterval,
		From:     tsRequired(from),
		To:       tsRequired(to),
		Points:   make([]*grpcv1.SeriesPoint, 0, len(points)),
	}
	for _, p := range points {
		out.Points = append(out.Points, &grpcv1.SeriesPoint{
			At:       tsRequired(p.At),
			Coverage: coverageProto(toCoverageAt(p.Coverage, p.At)),
		})
	}
	return out, nil
}

func grpcInterval(raw string) (time.Duration, string, error) {
	if raw == "" {
		return time.Hour, "1h", nil
	}
	var (
		d   time.Duration
		err error
	)
	if days, ok := strings.CutSuffix(raw, "d"); ok {
		n, convErr := strconv.Atoi(days)
		if convErr != nil {
			err = convErr
		} else {
			d = time.Duration(n) * 24 * time.Hour
		}
	} else {
		d, err = time.ParseDuration(raw)
	}
	if err != nil || d < minSeriesInterval || d > maxSeriesInterval {
		return 0, "", grpcInvalid("interval must be between 5m and 7d")
	}
	return d, raw, nil
}

func (g *GRPCServer) GetAssetTierHistory(ctx context.Context, req *grpcv1.GetAssetTierHistoryRequest) (*grpcv1.GetAssetTierHistoryResponse, error) {
	if err := validSAC(req.Sac); err != nil {
		return nil, err
	}
	minTier, err := grpcTier(req.MinTier)
	if err != nil {
		return nil, err
	}
	if err := g.requireAsset(ctx, req.Sac); err != nil {
		return nil, err
	}
	var reports []coverage.Report
	if reader, ok := g.api.Store.(tierHistoryReader); ok {
		reports, err = reader.TierHistoryReports(ctx, req.Sac)
	} else {
		reports, err = g.api.Store.ReportHistory(ctx, req.Sac, 1000)
	}
	if err != nil {
		return nil, g.fail(err)
	}
	transitions := coverage.TierHistory(reports, minTier)
	out := &grpcv1.GetAssetTierHistoryResponse{
		Sac:     req.Sac,
		MinTier: coverage.TierName(minTier),
		Changes: make([]*grpcv1.TierChange, 0, len(transitions)),
	}
	for _, tr := range transitions {
		item := &grpcv1.TierChange{
			At:       tsRequired(tr.At),
			Tier:     coverage.TierName(tr.Tier),
			Reporter: tr.Report.Reporter,
			AsOf:     tsRequired(tr.Report.AsOf),
			PostedAt: tsRequired(tr.Report.PostedAt),
			DocUri:   tr.Report.DocURI,
			Source:   tr.Report.Source,
		}
		if tr.PreviousTier != 0 {
			prev := coverage.TierName(tr.PreviousTier)
			item.PreviousTier = &prev
		}
		out.Changes = append(out.Changes, item)
	}
	return out, nil
}

func (g *GRPCServer) GetAssetCovered(ctx context.Context, req *grpcv1.GetAssetCoveredRequest) (*grpcv1.GetAssetCoveredResponse, error) {
	if err := validSAC(req.Sac); err != nil {
		return nil, err
	}
	minTier, err := grpcTier(req.MinTier)
	if err != nil {
		return nil, err
	}
	minBps := defaultCoveredMinBps
	if req.MinBps != nil {
		minBps = *req.MinBps
	}
	maxAge := defaultCoveredMaxAge
	if req.MaxAge != nil {
		maxAge = req.MaxAge.AsDuration()
		if maxAge <= 0 {
			return nil, grpcInvalid("max_age must be a positive duration")
		}
	}
	if err := g.requireAsset(ctx, req.Sac); err != nil {
		return nil, err
	}
	sp, err := g.api.Store.LatestSupply(ctx, req.Sac)
	if err != nil {
		return nil, g.fail(err)
	}
	reports, err := g.api.Store.LatestReports(ctx, req.Sac)
	if err != nil {
		return nil, g.fail(err)
	}
	covered, reason := coverage.CoverageStatus(sp, reports, minTier, g.now(), minBps, maxAge)
	return &grpcv1.GetAssetCoveredResponse{Covered: covered, Reason: reason}, nil
}

func (g *GRPCServer) BatchCoverage(ctx context.Context, req *grpcv1.BatchCoverageRequest) (*grpcv1.BatchCoverageResponse, error) {
	if len(req.Sacs) == 0 || len(req.Sacs) > maxBatchAssets {
		return nil, grpcInvalid("sacs must contain 1 to %d addresses", maxBatchAssets)
	}
	for _, sac := range req.Sacs {
		if err := validSAC(sac); err != nil {
			return nil, err
		}
	}
	data, err := g.api.Store.BatchCoverage(ctx, req.Sacs)
	if err != nil {
		return nil, g.fail(err)
	}
	out := &grpcv1.BatchCoverageResponse{Assets: make([]*grpcv1.BatchCoverageItem, 0, len(req.Sacs))}
	for _, sac := range req.Sacs {
		item := data[sac]
		out.Assets = append(out.Assets, &grpcv1.BatchCoverageItem{
			Sac:      sac,
			Coverage: coverageProto(g.api.toCoverage(coverage.Compute(item.Supply, item.Reports, coverage.TierTranscribed))),
		})
	}
	return out, nil
}

// ---- reporters, disputes, issuers, stats ---------------------------------

func grpcReporterTier(req *grpcv1.ListReportersRequest) (*uint32, error) {
	if req.Tier == nil {
		return nil, nil
	}
	v := strings.ToLower(strings.TrimSpace(*req.Tier))
	if v == "" {
		return nil, nil
	}
	var tier uint32
	switch v {
	case "1", "transcribed":
		tier = coverage.TierTranscribed
	case "2", "issuer_signed":
		tier = coverage.TierIssuerSigned
	case "3", "auditor_signed":
		tier = coverage.TierAuditorSigned
	default:
		return nil, grpcInvalid("tier must be 1, 2, 3, transcribed, issuer_signed or auditor_signed")
	}
	return &tier, nil
}

func (g *GRPCServer) ListReporters(ctx context.Context, req *grpcv1.ListReportersRequest) (*grpcv1.ListReportersResponse, error) {
	tier, err := grpcReporterTier(req)
	if err != nil {
		return nil, err
	}
	sortBy := strings.ToLower(strings.TrimSpace(req.Sort))
	if sortBy == "" {
		sortBy = "name"
	}
	switch sortBy {
	case "name", "address", "tier", "score", "expiry", "updated_at":
	default:
		return nil, grpcInvalid("sort must be name, address, tier, score, expiry or updated_at")
	}
	order := strings.ToLower(strings.TrimSpace(req.Order))
	if order == "" {
		order = "asc"
	}
	if order != "asc" && order != "desc" {
		return nil, grpcInvalid("order must be asc or desc")
	}
	limit, err := grpcLimit(req.Limit, 100, 1000)
	if err != nil {
		return nil, err
	}
	offset := int(req.Offset)
	withDeleted := req.IncludeDeleted != nil && *req.IncludeDeleted ||
		req.Active != nil && !*req.Active
	list, err := g.api.Store.Reporters(ctx, withDeleted)
	if err != nil {
		return nil, g.fail(err)
	}
	filtered := make([]coverage.Reporter, 0, len(list))
	for _, rep := range list {
		if req.Active != nil && rep.Active != *req.Active {
			continue
		}
		if tier != nil && rep.Tier != *tier {
			continue
		}
		filtered = append(filtered, rep)
	}
	desc := order == "desc"
	sort.SliceStable(filtered, func(i, j int) bool {
		return reporterLess(filtered[i], filtered[j], sortBy, desc)
	})
	page, next := pageOf(filtered, limit, offset)
	jsonOut := make([]reporterJSON, 0, len(page))
	for _, rep := range page {
		jsonOut = append(jsonOut, toReporter(rep))
	}
	if err := g.api.attachAnchors(ctx, jsonOut); err != nil {
		return nil, g.fail(err)
	}
	out := &grpcv1.ListReportersResponse{Reporters: make([]*grpcv1.Reporter, 0, len(jsonOut))}
	for _, rep := range jsonOut {
		out.Reporters = append(out.Reporters, reporterProto(rep))
	}
	if next != nil {
		v := int32(*next)
		out.NextOffset = &v
	}
	return out, nil
}

func grpcDisputeStatus(v string) (string, error) {
	v = strings.ToLower(strings.TrimSpace(v))
	switch v {
	case "", "open", "resolved":
		return v, nil
	default:
		return "", grpcInvalid("status must be open or resolved")
	}
}

func (g *GRPCServer) ListDisputes(ctx context.Context, req *grpcv1.ListDisputesRequest) (*grpcv1.ListDisputesResponse, error) {
	f := store.DisputeFilter{SAC: req.Sac, Reporter: req.Reporter, Disputer: req.Disputer}
	if f.SAC != "" && !strkey.IsValidContractAddress(f.SAC) {
		return nil, grpcInvalid("sac must be a contract strkey")
	}
	for _, v := range []string{f.Reporter, f.Disputer} {
		if v != "" && !strkey.IsValidEd25519PublicKey(v) && !strkey.IsValidContractAddress(v) {
			return nil, grpcInvalid("reporter and disputer must be account or contract strkeys")
		}
	}
	status, err := grpcDisputeStatus(req.Status)
	if err != nil {
		return nil, err
	}
	f.Status = status
	limit, err := grpcLimit(req.Limit, 100, 1000)
	if err != nil {
		return nil, err
	}
	offset := int(req.Offset)
	list, err := g.api.Store.ListDisputes(ctx, f, limit+1, offset)
	if err != nil {
		return nil, g.fail(err)
	}
	out := &grpcv1.ListDisputesResponse{Disputes: make([]*grpcv1.Dispute, 0, min(len(list), limit))}
	if len(list) > limit {
		list = list[:limit]
		next := int32(offset + limit)
		out.NextOffset = &next
	}
	for _, d := range list {
		out.Disputes = append(out.Disputes, disputeProto(d, true))
	}
	return out, nil
}

func (g *GRPCServer) ListIssuers(ctx context.Context, req *grpcv1.ListIssuersRequest) (*grpcv1.ListIssuersResponse, error) {
	limit, err := grpcLimit(req.Limit, 50, 200)
	if err != nil {
		return nil, err
	}
	cursor, err := decodeIssuerCursor(req.Cursor)
	if err != nil {
		return nil, err
	}
	afterCount, afterAddress := -1, ""
	if cursor != nil {
		afterCount, afterAddress = cursor.AssetCount, cursor.Issuer
	}
	out := make([]issuerJSON, 0, limit)
	var lastIncluded *issuerCursor
	lastScanned := issuerCursor{Version: 1, AssetCount: afterCount, Issuer: afterAddress}
	more := false
	pageFull := false
	scanned := 0
	for scanned < issuerScanLimit {
		page, err := g.api.issuerPage(ctx, limit+1, afterCount, afterAddress)
		if err != nil {
			return nil, g.fail(err)
		}
		pageFull = len(page) == limit+1
		if len(page) == 0 {
			break
		}
		entries, err := g.api.issuerEntries(ctx, page)
		if err != nil {
			return nil, g.fail(err)
		}
		stopped := false
		for i, entry := range entries {
			pos := issuerCursor{Version: 1, AssetCount: len(page[i].Assets), Issuer: page[i].Address}
			lastScanned = pos
			scanned++
			if req.Covered != nil && entry.Covered != *req.Covered {
				continue
			}
			if len(out) == limit {
				more = true
				stopped = true
				break
			}
			out = append(out, entry)
			included := pos
			lastIncluded = &included
		}
		if stopped || !pageFull {
			break
		}
		afterCount, afterAddress = lastScanned.AssetCount, lastScanned.Issuer
	}
	if !more && pageFull && scanned >= issuerScanLimit {
		more = true
	}
	res := &grpcv1.ListIssuersResponse{Issuers: make([]*grpcv1.Issuer, 0, len(out))}
	for _, entry := range out {
		res.Issuers = append(res.Issuers, issuerProto(entry))
	}
	switch {
	case more && lastIncluded != nil:
		next := encodeIssuerCursor(*lastIncluded)
		res.NextCursor = &next
	case more:
		next := encodeIssuerCursor(lastScanned)
		res.NextCursor = &next
	}
	return res, nil
}

func (g *GRPCServer) GetStats(ctx context.Context, _ *grpcv1.GetStatsRequest) (*grpcv1.Stats, error) {
	st, err := g.api.cachedStats(ctx)
	if err != nil {
		return nil, g.fail(err)
	}
	var lag int64
	if st.LastEventAt != nil {
		if secs := int64(g.now().Sub(*st.LastEventAt).Seconds()); secs > 0 {
			lag = secs
		}
	}
	return &grpcv1.Stats{
		TotalAssets:      st.TotalAssets,
		CoveredAssets:    st.CoveredAssets,
		TotalReporters:   st.TotalReporters,
		ActiveReporters:  st.ActiveReporters,
		ReportsToday:     st.ReportsToday,
		IngestLagSeconds: lag,
	}, nil
}
