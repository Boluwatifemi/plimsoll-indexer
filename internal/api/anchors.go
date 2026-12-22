package api

import (
	"context"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/coverage"
)

// anchorReader is optional on Reader: without it every anchor stays null.
type anchorReader interface {
	ReporterAnchors(ctx context.Context, addresses []string) (map[string]coverage.ReporterAnchor, error)
}

// attachAnchors fills in the stellar.toml verification of each listed reporter.
func (s *Server) attachAnchors(ctx context.Context, list []reporterJSON) error {
	reader, ok := s.Store.(anchorReader)
	if !ok || len(list) == 0 {
		return nil
	}
	addresses := make([]string, len(list))
	for i := range list {
		addresses[i] = list[i].Address
	}
	anchors, err := reader.ReporterAnchors(ctx, addresses)
	if err != nil {
		return err
	}
	for i := range list {
		if a, ok := anchors[list[i].Address]; ok {
			list[i].Anchor = &a
		}
	}
	return nil
}
