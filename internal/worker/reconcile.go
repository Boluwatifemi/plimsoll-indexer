package worker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/big"

	"github.com/stellar/go-stellar-sdk/xdr"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/coverage"
	"github.com/plimsoll-protocol/plimsoll-indexer/internal/soroban"
)

// contractReader reads contract state. Reconciliation never writes, so this is
// deliberately narrower than contracts: it can be satisfied without a key.
type contractReader interface {
	Read(ctx context.Context, contractID, fn string, args []xdr.ScVal) (xdr.ScVal, error)
}

// reconcileStore is the storage surface reconciliation needs.
type reconcileStore interface {
	ListAssets(ctx context.Context) ([]coverage.Asset, error)
	SaveChainSupply(ctx context.Context, sac string, sp coverage.Supply) (bool, error)
	SaveChainReport(ctx context.Context, sac string, r coverage.Report) (bool, error)
	AllReporterAddresses(ctx context.Context) ([]string, error)
	ReportReporterAddresses(ctx context.Context) ([]string, error)
	SaveChainReporter(ctx context.Context, r coverage.Reporter) (bool, error)
	MarkReporterInactive(ctx context.Context, address string) (bool, error)
	SaveChainStake(ctx context.Context, address string, stake *big.Int) (bool, error)
}

// Reconciler reads each listed asset's current supply snapshot and reserve
// reports back from the coverage ledger and stores anything newer than what
// ingestion has.
//
// Events are the normal source of those rows, and they carry the transaction
// that produced them. But RPC serves roughly seven days of events, so an
// ingestion gap longer than that is unrecoverable from events alone: when
// ingestion stalled for nine days the API went on serving a nine-day-old
// snapshot while the contracts held a current one. The contracts always hold
// the latest figure, so reading it back repairs the answer the API gives.
// These rows are marked 'chain' and carry no transaction hash, which is the
// honest record that they were recovered rather than observed.
//
// Reading is simulation, which needs no key and costs nothing, so this runs on
// any instance whether or not it can sign.
type Reconciler struct {
	Invoker            contractReader
	Store              reconcileStore
	LedgerID           string
	ReporterRegistryID string
	// Events is the ingest filter. State whose events are filtered out is not
	// recovered: those rows are missing on purpose.
	Events soroban.EventFilter
	Log    *slog.Logger
}

// Tiers are checked in full because a report can be posted at any of them.
var reconciledTiers = []uint32{
	coverage.TierTranscribed,
	coverage.TierIssuerSigned,
	coverage.TierAuditorSigned,
}

// Run reconciles every listed asset and all known reporters once. Call it on a ticker.
func (rc *Reconciler) Run(ctx context.Context) error {
	assets, err := rc.Store.ListAssets(ctx)
	if err != nil {
		return fmt.Errorf("list assets: %w", err)
	}
	var errs []error
	for _, a := range assets {
		if err := rc.reconcileOne(ctx, a.SAC, a.Code); err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", a.Code, err))
		}
	}
	if rc.Events.Allows(soroban.EventReporterSet) || rc.Events.Allows(soroban.EventStakeChanged) {
		if err := rc.reconcileReporters(ctx); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func (rc *Reconciler) reconcileOne(ctx context.Context, sac, code string) error {
	sacVal, err := soroban.AddressVal(sac)
	if err != nil {
		return err
	}

	if rc.Events.Allows(soroban.EventSupplyPosted) {
		if err := rc.reconcileSupply(ctx, sac, code, sacVal); err != nil {
			return err
		}
	}
	if rc.Events.Allows(soroban.EventReservePosted) {
		return rc.reconcileReports(ctx, sac, code, sacVal)
	}
	return nil
}

func (rc *Reconciler) reconcileSupply(ctx context.Context, sac, code string, sacVal xdr.ScVal) error {
	res, err := rc.Invoker.Read(ctx, rc.LedgerID, "get_supply", []xdr.ScVal{sacVal})
	if err != nil {
		return fmt.Errorf("get_supply: %w", err)
	}
	state, err := soroban.DecodeSupplyState(res)
	if err != nil {
		return fmt.Errorf("decode get_supply: %w", err)
	}
	if state != nil {
		added, err := rc.Store.SaveChainSupply(ctx, sac, coverage.Supply{
			Amount:        state.Amount,
			Ledger:        state.Ledger,
			PostedAt:      state.Timestamp,
			BreakdownHash: state.BreakdownHash,
			Poster:        state.Poster,
		})
		if err != nil {
			return err
		}
		if added {
			rc.Log.Warn("recovered a supply snapshot from contract state that ingestion had missed",
				"code", code, "at_ledger", state.Ledger, "posted_at", state.Timestamp)
		}
	}
	return nil
}

func (rc *Reconciler) reconcileReports(ctx context.Context, sac, code string, sacVal xdr.ScVal) error {
	var errs []error
	for _, tier := range reconciledTiers {
		res, err := rc.Invoker.Read(ctx, rc.LedgerID, "get_report", []xdr.ScVal{sacVal, soroban.U32Val(tier)})
		if err != nil {
			errs = append(errs, fmt.Errorf("get_report tier %d: %w", tier, err))
			continue
		}
		report, err := soroban.DecodeReportState(res)
		if err != nil {
			errs = append(errs, fmt.Errorf("decode get_report tier %d: %w", tier, err))
			continue
		}
		if report == nil {
			continue
		}
		added, err := rc.Store.SaveChainReport(ctx, sac, coverage.Report{
			Tier:     report.Tier,
			Amount:   report.Amount,
			AsOf:     report.AsOf,
			PostedAt: report.PostedAt,
			Reporter: report.Reporter,
			DocHash:  report.DocHash,
			DocURI:   report.DocURI,
		})
		if err != nil {
			errs = append(errs, err)
			continue
		}
		if added {
			rc.Log.Warn("recovered a reserve report from contract state that ingestion had missed",
				"code", code, "tier", coverage.TierName(report.Tier), "as_of", report.AsOf)
		}
	}
	return errors.Join(errs...)
}

// reconcileReporters reads get_reporter for every address the store knows
// about (from the reporters table and from unique reporter addresses in
// reserve_reports), and brings the reporters table in line with the chain.
// Reporters active on-chain are upserted; reporters the chain no longer
// recognises are marked inactive.
func (rc *Reconciler) reconcileReporters(ctx context.Context) error {
	known, err := rc.Store.AllReporterAddresses(ctx)
	if err != nil {
		return fmt.Errorf("list reporter addresses: %w", err)
	}
	discovered, err := rc.Store.ReportReporterAddresses(ctx)
	if err != nil {
		return fmt.Errorf("discover reporters from reports: %w", err)
	}

	seen := make(map[string]struct{}, len(known)+len(discovered))
	for _, a := range known {
		seen[a] = struct{}{}
	}
	for _, a := range discovered {
		seen[a] = struct{}{}
	}

	var errs []error
	stakes := rc.Events.Allows(soroban.EventStakeChanged)
	reporters := rc.Events.Allows(soroban.EventReporterSet)
	for addr := range seen {
		addrVal, err := soroban.AddressVal(addr)
		if err != nil {
			errs = append(errs, fmt.Errorf("reporter %s: %w", addr, err))
			continue
		}
		res, err := rc.Invoker.Read(ctx, rc.ReporterRegistryID, "get_reporter", []xdr.ScVal{addrVal})
		if err != nil {
			errs = append(errs, fmt.Errorf("get_reporter %s: %w", addr, err))
			continue
		}
		state, err := soroban.DecodeReporterState(res)
		if err != nil {
			errs = append(errs, fmt.Errorf("decode get_reporter %s: %w", addr, err))
			continue
		}
		if stakes {
			err := rc.reconcileStake(ctx, addr, addrVal)
			if soroban.IsMissingFunction(err) {
				// A registry from before stakes existed. Its reporters' stakes
				// stay unknown, and there is no point asking for the others.
				rc.Log.Debug("registry does not track stakes; skipping them")
				stakes = false
			} else if err != nil {
				errs = append(errs, err)
			}
		}
		if !reporters {
			continue
		}
		if state != nil {
			metadataVal, err := rc.Invoker.Read(ctx, rc.ReporterRegistryID, "get_reporter_metadata", []xdr.ScVal{addrVal})
			if err != nil {
				errs = append(errs, fmt.Errorf("get_reporter_metadata %s: %w", addr, err))
				continue
			}
			metadata, err := soroban.DecodeReporterMetadata(metadataVal)
			if err != nil {
				errs = append(errs, fmt.Errorf("decode get_reporter_metadata %s: %w", addr, err))
				continue
			}
			reporter := coverage.Reporter{
				Address: addr,
				Role:    state.Role,
				Name:    state.Name,
			}
			if metadata != nil {
				if metadata.DisplayName != nil {
					reporter.DisplayName = *metadata.DisplayName
				}
				reporter.WebsiteURI = metadata.WebsiteURI
				reporter.ContactHash = metadata.ContactHash
			}
			added, err := rc.Store.SaveChainReporter(ctx, reporter)
			if err != nil {
				errs = append(errs, err)
				continue
			}
			if added {
				rc.Log.Warn("recovered a reporter from registry contract state that ingestion had missed",
					"address", addr, "role", coverage.RoleName(state.Role))
			}
		} else {
			changed, err := rc.Store.MarkReporterInactive(ctx, addr)
			if err != nil {
				errs = append(errs, err)
				continue
			}
			if changed {
				rc.Log.Warn("marked a reporter inactive: revoked on-chain but still active in the index",
					"address", addr)
			}
		}
	}
	return errors.Join(errs...)
}

// reconcileStake reads the stake the registry tracks for one reporter. Stakes
// change rarely, so after an ingestion gap the next stake_changed event could
// be months away.
func (rc *Reconciler) reconcileStake(ctx context.Context, addr string, addrVal xdr.ScVal) error {
	res, err := rc.Invoker.Read(ctx, rc.ReporterRegistryID, "stake_of", []xdr.ScVal{addrVal})
	if err != nil {
		return fmt.Errorf("stake_of %s: %w", addr, err)
	}
	stake, err := soroban.AsI128(res)
	if err != nil {
		return fmt.Errorf("decode stake_of %s: %w", addr, err)
	}
	changed, err := rc.Store.SaveChainStake(ctx, addr, stake)
	if err != nil {
		return err
	}
	if changed {
		rc.Log.Info("updated a reporter's stake from registry contract state", "address", addr, "stake", stake.String())
	}
	return nil
}
