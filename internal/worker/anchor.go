package worker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/stellar/go-stellar-sdk/strkey"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/coverage"
	"github.com/plimsoll-protocol/plimsoll-indexer/internal/horizon"
	"github.com/plimsoll-protocol/plimsoll-indexer/internal/stellartoml"
)

const (
	// anchorCheckLimit bounds one pass, so a large registry is spread over
	// several instead of holding up shutdown.
	anchorCheckLimit = 50
	// anchorRetryAfter is how soon an unreadable stellar.toml is tried again.
	anchorRetryAfter = 15 * time.Minute
)

type anchorStore interface {
	ReportersDueAnchorCheck(ctx context.Context, staleBefore, retryBefore time.Time, limit int) ([]string, error)
	SaveReporterAnchor(ctx context.Context, address string, a coverage.ReporterAnchor) error
}

// AnchorVerifier ties registered reporters to a domain, so that registering
// many reporters costs control of as many domains. A reporter is verified when
// both sides name each other: the account's home_domain, which only the
// account's signers can set on chain, points at the domain, and the domain's
// stellar.toml lists the account under ACCOUNTS (SEP-1).
//
// The result is informational. It does not change coverage, which follows the
// contract.
type AnchorVerifier struct {
	Horizon tomlHorizon
	Fetcher tomlFetcher
	Store   anchorStore
	// MaxAge is how long a result is kept before it is checked again.
	MaxAge time.Duration
	Log    *slog.Logger
	// Now returns the current time; nil means time.Now.
	Now func() time.Time
}

// NewAnchorFetcher returns a stellar.toml fetcher for domains named by
// reporters. Anyone who can register picks the host, so it has the reserve
// document checker's limits: HTTPS only, no private addresses, a short timeout
// and few redirects.
func NewAnchorFetcher() *stellartoml.Fetcher {
	f := stellartoml.NewFetcher()
	f.HTTP = buildDocClient()
	return f
}

// Run checks every reporter that is due, up to anchorCheckLimit.
func (v *AnchorVerifier) Run(ctx context.Context) error {
	clock := v.Now
	if clock == nil {
		clock = time.Now
	}
	now := clock().UTC()
	due, err := v.Store.ReportersDueAnchorCheck(ctx, now.Add(-v.MaxAge), now.Add(-anchorRetryAfter), anchorCheckLimit)
	if err != nil {
		return fmt.Errorf("list reporters due an anchor check: %w", err)
	}
	var errs []error
	for _, address := range due {
		a, err := v.check(ctx, address)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err != nil {
			// Horizon being unavailable says nothing about the reporter, so the
			// last result stands and the next pass tries again.
			errs = append(errs, fmt.Errorf("anchor of %s: %w", address, err))
			continue
		}
		a.CheckedAt = now
		if a.Status == coverage.AnchorVerified {
			a.VerifiedAt = &now
		}
		if err := v.Store.SaveReporterAnchor(ctx, address, a); err != nil {
			errs = append(errs, fmt.Errorf("anchor of %s: %w", address, err))
			continue
		}
		v.Log.Info("checked reporter anchor", "reporter", address, "status", a.Status, "home_domain", a.HomeDomain, "reason", a.Error)
	}
	return errors.Join(errs...)
}

func (v *AnchorVerifier) check(ctx context.Context, address string) (coverage.ReporterAnchor, error) {
	none := coverage.ReporterAnchor{Status: coverage.AnchorNoHomeDomain}
	// Only accounts have a home_domain.
	if !strkey.IsValidEd25519PublicKey(address) {
		return none, nil
	}
	domain, err := v.Horizon.HomeDomain(ctx, address)
	if errors.Is(err, horizon.ErrAccountNotFound) {
		return none, nil
	}
	if err != nil {
		return coverage.ReporterAnchor{}, err
	}
	if domain == "" {
		return none, nil
	}
	if !validHomeDomain(domain) {
		return coverage.ReporterAnchor{
			Status: coverage.AnchorError,
			Error:  fmt.Sprintf("home_domain %q is not a host name", domain),
		}, nil
	}
	a := coverage.ReporterAnchor{HomeDomain: strings.ToLower(domain)}
	snap, err := v.Fetcher.FetchRawSnapshot(ctx, a.HomeDomain, "", "")
	var accounts []string
	if err == nil {
		accounts, err = stellartoml.Accounts(snap.Content)
	}
	switch {
	case err != nil:
		a.Status, a.Error = coverage.AnchorError, err.Error()
	case slices.Contains(accounts, address):
		a.Status = coverage.AnchorVerified
	default:
		a.Status = coverage.AnchorNotListed
	}
	return a, nil
}

var hostName = regexp.MustCompile(`^([a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?\.)+[a-z]([a-z0-9-]{0,61}[a-z0-9])$`)

// validHomeDomain accepts a plain DNS name. home_domain is free text, and it is
// put in a URL: "host.example/path?" would otherwise let an account pass off a
// file someone else's site serves as that site's stellar.toml.
func validHomeDomain(domain string) bool {
	return hostName.MatchString(strings.ToLower(domain))
}
