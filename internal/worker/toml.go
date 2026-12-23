package worker

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"time"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/coverage"
	"github.com/plimsoll-protocol/plimsoll-indexer/internal/stellartoml"
)

type tomlHorizon interface {
	HomeDomain(context.Context, string) (string, error)
}

type tomlFetcher interface {
	FetchRawSnapshot(context.Context, string, string, string) (stellartoml.Snapshot, error)
}

type tomlStore interface {
	ListAssets(context.Context) ([]coverage.Asset, error)
	SaveToml(context.Context, string, []byte, string, time.Time) error
	RecordAttestation(context.Context, string, string, string, time.Time) error
	SaveIssuerTomlSnapshotWithContent(context.Context, string, string, string, string, time.Time) (string, bool, error)
}

type tomlChangeNotifier interface {
	TOMLChanged(context.Context, string, string, string, string) error
}

// attestationFetcher downloads and hashes the document an issuer lists under
// attestation_of_reserve.
type attestationFetcher interface {
	Fetch(context.Context, string) (string, error)
}

// TomlSync records what each issuer's stellar.toml says about its asset,
// including the SEP-1 attestation_of_reserve link.
type TomlSync struct {
	Horizon  tomlHorizon
	Fetcher  tomlFetcher
	Store    tomlStore
	Webhooks tomlChangeNotifier
	// Attestation fetches and hashes the issuer's attestation_of_reserve
	// document. Nil disables the check.
	Attestation attestationFetcher
	// MaxAge is how long a lookup result is kept before it is refreshed.
	MaxAge time.Duration
	Log    *slog.Logger
	// Now returns the current time; nil means time.Now. Tests inject a fixed
	// clock.
	Now func() time.Time
}

func (t *TomlSync) Run(ctx context.Context) error {
	assets, err := t.Store.ListAssets(ctx)
	if err != nil {
		return fmt.Errorf("list assets: %w", err)
	}
	clock := t.Now
	if clock == nil {
		clock = time.Now
	}
	now := clock().UTC()
	for _, a := range assets {
		if a.TomlCheckedAt != nil && now.Sub(*a.TomlCheckedAt) < t.MaxAge {
			continue
		}
		snap, lookupErr := t.lookup(ctx, a.Code, a.Issuer)
		info := snap.Info
		if lookupErr == nil {
			if err := validateReserveLinks(&info); err != nil {
				lookupErr = err
			}
		}
		if snap.Hash != "" {
			oldHash, changed, err := t.Store.SaveIssuerTomlSnapshotWithContent(ctx, a.Issuer, info.HomeDomain, snap.Hash, snap.Content, now)
			if err != nil {
				return fmt.Errorf("save TOML hash for issuer %s: %w", a.Issuer, err)
			}
			if changed {
				t.Log.Info("issuer stellar.toml changed",
					"issuer", a.Issuer,
					"home_domain", info.HomeDomain,
					"old_hash", oldHash,
					"new_hash", snap.Hash)
				if t.Webhooks != nil {
					if err := t.Webhooks.TOMLChanged(ctx, a.Issuer, info.HomeDomain, oldHash, snap.Hash); err != nil {
						t.Log.Error("issuer stellar.toml change webhook delivery failed",
							"issuer", a.Issuer,
							"home_domain", info.HomeDomain,
							"old_hash", oldHash,
							"new_hash", snap.Hash,
							"err", err)
					}
				}
			}
		}
		var body []byte
		msg := ""
		if lookupErr != nil {
			msg = lookupErr.Error()
		}
		// Keep whatever we learned (e.g. home_domain) even on partial failure.
		if info.HomeDomain != "" || lookupErr == nil {
			body, _ = json.Marshal(info)
		}
		if err := t.Store.SaveToml(ctx, a.SAC, body, msg, now); err != nil {
			return fmt.Errorf("save toml for %s: %w", a.Code, err)
		}
		if lookupErr != nil {
			t.Log.Debug("stellar.toml lookup failed", "code", a.Code, "issuer", a.Issuer, "err", lookupErr)
			continue
		}
		t.checkAttestation(ctx, a, info, now)
	}
	return nil
}

// validateReserveLinks rejects an attestation_of_reserve link that does not
// match the expected HTTP(S) URL schema. The invalid currency entry is dropped
// rather than stored, and the sync records the validation error as toml_error
// so the next pass can retry it.
func validateReserveLinks(info *stellartoml.Info) error {
	if info.Currency == nil || info.Currency.AttestationOfReserve == "" {
		return nil
	}
	if err := stellartoml.ValidateReserveLink(info.Currency.AttestationOfReserve); err != nil {
		info.Currency = nil
		return fmt.Errorf("stellar.toml currency: invalid attestation_of_reserve: %w", err)
	}
	return nil
}

// checkAttestation records the hash of the document the issuer lists at
// attestation_of_reserve. A fetch failure is logged and retried on the next
// pass; it does not fail the sync or discard the stellar.toml that was read.
func (t *TomlSync) checkAttestation(ctx context.Context, a coverage.Asset, info stellartoml.Info, now time.Time) {
	if t.Attestation == nil || info.Currency == nil || info.Currency.AttestationOfReserve == "" {
		return
	}
	uri := info.Currency.AttestationOfReserve
	hash, err := t.Attestation.Fetch(ctx, uri)
	if err != nil {
		t.Log.Debug("attestation document fetch failed", "code", a.Code, "issuer", a.Issuer, "uri", uri, "err", err)
		return
	}
	if err := t.Store.RecordAttestation(ctx, a.SAC, uri, hash, now); err != nil {
		t.Log.Error("record attestation document", "code", a.Code, "sac", a.SAC, "err", err)
	}
}

func (t *TomlSync) lookup(ctx context.Context, code, issuer string) (stellartoml.Snapshot, error) {
	domain, err := t.Horizon.HomeDomain(ctx, issuer)
	if err != nil {
		return stellartoml.Snapshot{}, err
	}
	return t.Fetcher.FetchRawSnapshot(ctx, domain, code, issuer)
}
