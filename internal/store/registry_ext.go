package store

import (
	"context"
	"errors"
	"fmt"
	"math/big"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/soroban"
)

// ---- writes: delegation and bond events -----------------------------------

// applyRegistryEvent writes the delegation and coverage bond events (see
// soroban/registry_events.go). handled is false for every other type, so
// applyEvent only reaches here for events it does not know itself.
//
// Event ids from RPC sort in chain order as strings (COLLATE "C"), which is
// what makes a re-applied or replayed event unable to undo a newer one.
func applyRegistryEvent(ctx context.Context, tx pgx.Tx, ev any) (tag pgconn.CommandTag, handled bool, err error) {
	switch e := ev.(type) {
	case soroban.DelegateSet:
		tag, err = applyDelegateSet(ctx, tx, e)
	case soroban.DelegateRevoked:
		tag, err = applyDelegateRevoked(ctx, tx, e)
	case soroban.BondChanged:
		tag, err = applyBondChanged(ctx, tx, e)
	default:
		return tag, false, nil
	}
	if err != nil {
		return tag, true, fmt.Errorf("event %s: %w", ev.(soroban.WithMeta).EventMeta().ID, err)
	}
	return tag, true, nil
}

// applyDelegateSet ends the reporter's older active delegation as replaced and
// records the new one. If a newer delegate_set is already stored (a replay
// over existing rows), the row goes in already ended by that newer event, so
// the newer delegation stays the active one.
func applyDelegateSet(ctx context.Context, tx pgx.Tx, e soroban.DelegateSet) (pgconn.CommandTag, error) {
	var exists bool
	if err := tx.QueryRow(ctx,
		`SELECT EXISTS (SELECT 1 FROM reporter_delegations WHERE set_event_id = $1)`, e.ID,
	).Scan(&exists); err != nil {
		return pgconn.CommandTag{}, fmt.Errorf("look up delegation: %w", err)
	}
	if exists {
		return pgconn.CommandTag{}, nil
	}
	if _, err := tx.Exec(ctx, `
		UPDATE reporter_delegations
		SET ended_event_id = $2, ended_ledger = $3, ended_at = $4, ended_tx_hash = $5,
		    end_reason = 'replaced'
		WHERE reporter = $1 AND ended_event_id IS NULL
		  AND set_event_id COLLATE "C" < $2`,
		e.Reporter, e.ID, int64(e.Ledger), e.ClosedAt, e.TxHash); err != nil {
		return pgconn.CommandTag{}, fmt.Errorf("end previous delegation: %w", err)
	}
	tag, err := tx.Exec(ctx, `
		INSERT INTO reporter_delegations
		  (reporter, delegate, set_event_id, set_ledger, set_at, set_tx_hash,
		   ended_event_id, ended_ledger, ended_at, ended_tx_hash, end_reason)
		SELECT $1, $2, $3, $4, $5, $6,
		       n.event_id, n.ledger, n.at, n.tx_hash,
		       CASE WHEN n.event_id IS NULL THEN NULL ELSE n.reason END
		FROM (SELECT 1) AS one
		LEFT JOIN LATERAL (
		    SELECT event_id, ledger, at, tx_hash, reason FROM (
		        SELECT set_event_id AS event_id, set_ledger AS ledger, set_at AS at,
		               set_tx_hash AS tx_hash, 'replaced' AS reason
		        FROM reporter_delegations
		        WHERE reporter = $1 AND set_event_id COLLATE "C" > $3
		        UNION ALL
		        SELECT ended_event_id, ended_ledger, ended_at, ended_tx_hash, 'revoked'
		        FROM reporter_delegations
		        WHERE reporter = $1 AND end_reason = 'revoked'
		          AND ended_event_id COLLATE "C" > $3
		    ) later
		    ORDER BY event_id COLLATE "C"
		    LIMIT 1
		) AS n ON true
		ON CONFLICT (set_event_id) DO NOTHING`,
		e.Reporter, e.Delegate, e.ID, int64(e.Ledger), e.ClosedAt, e.TxHash)
	if err != nil {
		return tag, fmt.Errorf("insert delegation: %w", err)
	}
	return tag, nil
}

// applyDelegateRevoked ends the reporter's active delegation. Only a
// delegation set before the revoke can be ended by it, so replaying an old
// revoke cannot end a delegation appointed afterwards.
func applyDelegateRevoked(ctx context.Context, tx pgx.Tx, e soroban.DelegateRevoked) (pgconn.CommandTag, error) {
	tag, err := tx.Exec(ctx, `
		UPDATE reporter_delegations
		SET ended_event_id = $2, ended_ledger = $3, ended_at = $4, ended_tx_hash = $5,
		    end_reason = 'revoked'
		WHERE reporter = $1 AND ended_event_id IS NULL
		  AND set_event_id COLLATE "C" < $2
		  AND ($6 = '' OR delegate = $6)`,
		e.Reporter, e.ID, int64(e.Ledger), e.ClosedAt, e.TxHash, e.Delegate)
	if err != nil {
		return tag, fmt.Errorf("end delegation: %w", err)
	}
	return tag, nil
}

// applyBondChanged stores the event and folds it into the reporter's summary.
// Totals only move when the event row is new, so a re-ingested page cannot
// count a deposit twice; the balance only moves forward in event order.
func applyBondChanged(ctx context.Context, tx pgx.Tx, e soroban.BondChanged) (pgconn.CommandTag, error) {
	tag, err := tx.Exec(ctx, `
		INSERT INTO coverage_bond_events
		  (event_id, reporter, kind, amount, balance_after, ledger, closed_at, tx_hash, contract)
		VALUES ($1, $2, $3, $4::numeric, $5::numeric, $6, $7, $8, $9)
		ON CONFLICT (event_id) DO NOTHING`,
		e.ID, e.Reporter, e.Kind, e.Amount.String(), e.BalanceAfter.String(),
		int64(e.Ledger), e.ClosedAt, e.TxHash, e.Contract)
	if err != nil {
		return tag, fmt.Errorf("insert bond event: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return tag, nil
	}
	deposited, forfeited, forfeits := "0", "0", 0
	if e.Kind == soroban.BondKindForfeit {
		forfeited, forfeits = e.Amount.String(), 1
	} else {
		deposited = e.Amount.String()
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO coverage_bonds
		  (reporter, balance, total_deposited, total_forfeited, forfeit_count,
		   last_event_id, updated_ledger, updated_at)
		VALUES ($1, $2::numeric, $3::numeric, $4::numeric, $5, $6, $7, $8)
		ON CONFLICT (reporter) DO UPDATE
		SET total_deposited = coverage_bonds.total_deposited + EXCLUDED.total_deposited,
		    total_forfeited = coverage_bonds.total_forfeited + EXCLUDED.total_forfeited,
		    forfeit_count   = coverage_bonds.forfeit_count + EXCLUDED.forfeit_count,
		    balance = CASE WHEN EXCLUDED.last_event_id COLLATE "C" > coverage_bonds.last_event_id
		                   THEN EXCLUDED.balance ELSE coverage_bonds.balance END,
		    updated_ledger = CASE WHEN EXCLUDED.last_event_id COLLATE "C" > coverage_bonds.last_event_id
		                   THEN EXCLUDED.updated_ledger ELSE coverage_bonds.updated_ledger END,
		    updated_at = CASE WHEN EXCLUDED.last_event_id COLLATE "C" > coverage_bonds.last_event_id
		                   THEN EXCLUDED.updated_at ELSE coverage_bonds.updated_at END,
		    last_event_id = CASE WHEN EXCLUDED.last_event_id COLLATE "C" > coverage_bonds.last_event_id
		                   THEN EXCLUDED.last_event_id ELSE coverage_bonds.last_event_id END`,
		e.Reporter, e.BalanceAfter.String(), deposited, forfeited, forfeits,
		e.ID, int64(e.Ledger), e.ClosedAt); err != nil {
		return tag, fmt.Errorf("update bond summary: %w", err)
	}
	return tag, nil
}

// ---- reads: banned reporters ----------------------------------------------

// BannedReporter is one permanently banned reporter address.
type BannedReporter struct {
	Address      string    `json:"address"`
	Reason       string    `json:"reason"`
	BannedLedger uint32    `json:"banned_ledger"`
	BannedAt     time.Time `json:"banned_at"`
	TxHash       string    `json:"tx_hash"`
}

// BannedReporters returns one page of banned addresses, newest ban first, and
// how many addresses are banned in all.
func (s *Store) BannedReporters(ctx context.Context, limit, offset int) ([]BannedReporter, int64, error) {
	var total int64
	if err := s.pool.QueryRow(ctx, `SELECT count(*) FROM reporter_bans`).Scan(&total); err != nil {
		return nil, 0, fmt.Errorf("count banned reporters: %w", err)
	}
	rows, err := s.pool.Query(ctx, `
		SELECT address, reason, banned_ledger, banned_at, tx_hash
		FROM reporter_bans
		ORDER BY banned_at DESC, address
		LIMIT $1 OFFSET $2`, limit, offset)
	if err != nil {
		return nil, 0, fmt.Errorf("list banned reporters: %w", err)
	}
	defer rows.Close()
	out := []BannedReporter{}
	for rows.Next() {
		var b BannedReporter
		var ledger int64
		if err := rows.Scan(&b.Address, &b.Reason, &ledger, &b.BannedAt, &b.TxHash); err != nil {
			return nil, 0, fmt.Errorf("scan banned reporter: %w", err)
		}
		b.BannedLedger = uint32(ledger)
		b.BannedAt = b.BannedAt.UTC()
		out = append(out, b)
	}
	if err := rows.Err(); err != nil {
		return nil, 0, fmt.Errorf("list banned reporters: %w", err)
	}
	return out, total, nil
}

// ---- reads: delegation ----------------------------------------------------

// Delegation is one reporter → delegate appointment. EndedAt and EndReason are
// nil while it is active.
type Delegation struct {
	Reporter     string     `json:"reporter"`
	Delegate     string     `json:"delegate"`
	SetLedger    uint32     `json:"set_ledger"`
	SetAt        time.Time  `json:"set_at"`
	SetTxHash    string     `json:"set_tx_hash"`
	Active       bool       `json:"active"`
	EndedLedger  *uint32    `json:"ended_ledger"`
	EndedAt      *time.Time `json:"ended_at"`
	EndedTxHash  *string    `json:"ended_tx_hash"`
	EndReason    *string    `json:"end_reason"`
	setEventID   string
	endedEventID *string
}

// ReporterDelegation is everything the indexer knows about one address's
// delegation relationships.
type ReporterDelegation struct {
	// Delegate is the address this reporter currently lets post for it, or
	// nil when it has none.
	Delegate *Delegation
	// Delegators are the reporters that currently delegate to this address.
	Delegators []Delegation
	// History is this reporter's own appointments, newest first, up to the
	// limit asked for; HistoryTotal counts all of them.
	History      []Delegation
	HistoryTotal int64
}

const delegationColumns = `reporter, delegate, set_event_id, set_ledger, set_at, set_tx_hash,
	ended_event_id, ended_ledger, ended_at, ended_tx_hash, end_reason`

// ReporterDelegation reads address's current delegate, the reporters that
// delegate to it, and its newest historyLimit appointments.
func (s *Store) ReporterDelegation(ctx context.Context, address string, historyLimit int) (ReporterDelegation, error) {
	var out ReporterDelegation
	history, err := s.queryDelegations(ctx, `
		SELECT `+delegationColumns+` FROM reporter_delegations
		WHERE reporter = $1
		ORDER BY set_event_id COLLATE "C" DESC
		LIMIT $2`, address, historyLimit)
	if err != nil {
		return out, fmt.Errorf("reporter delegation history: %w", err)
	}
	out.History = history
	if err := s.pool.QueryRow(ctx,
		`SELECT count(*) FROM reporter_delegations WHERE reporter = $1`, address,
	).Scan(&out.HistoryTotal); err != nil {
		return out, fmt.Errorf("count reporter delegations: %w", err)
	}
	current, err := s.queryDelegations(ctx, `
		SELECT `+delegationColumns+` FROM reporter_delegations
		WHERE reporter = $1 AND ended_event_id IS NULL`, address)
	if err != nil {
		return out, fmt.Errorf("reporter current delegate: %w", err)
	}
	if len(current) > 0 {
		out.Delegate = &current[0]
	}
	out.Delegators, err = s.queryDelegations(ctx, `
		SELECT `+delegationColumns+` FROM reporter_delegations
		WHERE delegate = $1 AND ended_event_id IS NULL
		ORDER BY set_event_id COLLATE "C" DESC`, address)
	if err != nil {
		return out, fmt.Errorf("reporter delegators: %w", err)
	}
	return out, nil
}

func (s *Store) queryDelegations(ctx context.Context, sql string, args ...any) ([]Delegation, error) {
	rows, err := s.pool.Query(ctx, sql, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []Delegation{}
	for rows.Next() {
		var d Delegation
		var setLedger int64
		var endedLedger *int64
		if err := rows.Scan(&d.Reporter, &d.Delegate, &d.setEventID, &setLedger, &d.SetAt, &d.SetTxHash,
			&d.endedEventID, &endedLedger, &d.EndedAt, &d.EndedTxHash, &d.EndReason); err != nil {
			return nil, err
		}
		d.SetLedger = uint32(setLedger)
		d.SetAt = d.SetAt.UTC()
		if endedLedger != nil {
			l := uint32(*endedLedger)
			d.EndedLedger = &l
		}
		if d.EndedAt != nil {
			at := d.EndedAt.UTC()
			d.EndedAt = &at
		}
		d.Active = d.endedEventID == nil
		out = append(out, d)
	}
	return out, rows.Err()
}

// ---- reads: coverage bonds ------------------------------------------------

// CoverageBond is one reporter's coverage bond as indexed.
type CoverageBond struct {
	Reporter       string
	Balance        *big.Int
	TotalDeposited *big.Int
	TotalForfeited *big.Int
	ForfeitCount   int64
	UpdatedLedger  uint32
	UpdatedAt      time.Time
}

// CoverageBond returns reporter's bond summary, or ErrNotFound when no bond
// event has been indexed for it.
func (s *Store) CoverageBond(ctx context.Context, reporter string) (CoverageBond, error) {
	var b CoverageBond
	var balance, deposited, forfeited string
	var ledger int64
	err := s.pool.QueryRow(ctx, `
		SELECT reporter, balance::text, total_deposited::text, total_forfeited::text,
		       forfeit_count, updated_ledger, updated_at
		FROM coverage_bonds WHERE reporter = $1`, reporter,
	).Scan(&b.Reporter, &balance, &deposited, &forfeited, &b.ForfeitCount, &ledger, &b.UpdatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return b, ErrNotFound
	}
	if err != nil {
		return b, fmt.Errorf("coverage bond: %w", err)
	}
	b.UpdatedLedger = uint32(ledger)
	b.UpdatedAt = b.UpdatedAt.UTC()
	for _, p := range []struct {
		dst **big.Int
		src string
	}{{&b.Balance, balance}, {&b.TotalDeposited, deposited}, {&b.TotalForfeited, forfeited}} {
		n, ok := new(big.Int).SetString(p.src, 10)
		if !ok {
			return b, fmt.Errorf("coverage bond %s: bad amount %q", reporter, p.src)
		}
		*p.dst = n
	}
	return b, nil
}
