package store

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/coverage"
)

func TestLatestReserveProof(t *testing.T) {
	s, _ := openStore(t)
	ctx := context.Background()
	at := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	older, newer := strings.Repeat("aa", 32), strings.Repeat("bb", 32)

	audited := reportAt(t, "r1", testSAC, coverage.TierAuditorSigned, 1000, at, 10)
	latest := reportAt(t, "r2", testSAC, coverage.TierTranscribed, 1000, at.Add(time.Hour), 11)
	bare := reportAt(t, "r3", testSAC, coverage.TierTranscribed, 1000, at.Add(2*time.Hour), 12)
	applyForTest(t, s, listed(t, testSAC, "PUSD", 1, at), audited, latest, bare)
	if _, err := s.LatestReserveProof(ctx, testSAC, coverage.TierTranscribed); !errors.Is(err, ErrNotFound) {
		t.Fatalf("no proofs: err = %v, want ErrNotFound", err)
	}

	// The rows above were stored without a proof, as an older indexer would
	// have; applying the same events again must fill it in.
	audited.ProofHash, latest.ProofHash = &older, &newer
	applyForTest(t, s, audited, latest, bare)
	p, err := s.LatestReserveProof(ctx, testSAC, coverage.TierTranscribed)
	if err != nil {
		t.Fatal(err)
	}
	if p.ProofHash != newer || p.Tier != coverage.TierTranscribed || !p.AsOf.Equal(latest.AsOf) || p.PostedLedger != 11 ||
		p.Reporter != latest.Reporter || p.DocURI != latest.DocURI {
		t.Errorf("latest = %+v, want the newer proof despite the bare report after it", p)
	}
	if p, err = s.LatestReserveProof(ctx, testSAC, coverage.TierAuditorSigned); err != nil || p.ProofHash != older {
		t.Errorf("auditor tier = %+v, %v; want the older proof", p, err)
	}
	if _, err := s.LatestReserveProof(ctx, "COTHER", coverage.TierTranscribed); !errors.Is(err, ErrNotFound) {
		t.Errorf("another asset: err = %v, want ErrNotFound", err)
	}
}
