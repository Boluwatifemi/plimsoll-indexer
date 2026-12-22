package graphql

import (
	"context"
	"fmt"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/coverage"
	"github.com/plimsoll-protocol/plimsoll-indexer/internal/soroban"
)

func (r *Resolver) coverageUpdate(ctx context.Context, sac string, minTier int) (*CoverageUpdate, error) {
	supply, err := r.Store.LatestSupply(ctx, sac)
	if err != nil {
		return nil, fmt.Errorf("read latest supply for coverage subscription: %w", err)
	}
	reports, err := r.Store.LatestReports(ctx, sac)
	if err != nil {
		return nil, fmt.Errorf("read latest reports for coverage subscription: %w", err)
	}
	result := coverage.Compute(supply, reports, uint32(minTier))
	return &CoverageUpdate{Sac: sac, Coverage: toCoverage(result, r.now())}, nil
}

func eventSAC(event any) string {
	switch e := event.(type) {
	case soroban.SupplyPosted:
		return e.SAC
	case soroban.ReservePosted:
		return e.SAC
	default:
		return ""
	}
}
