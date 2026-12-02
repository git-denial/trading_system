package storage

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/shopspring/decimal"

	"trading-system/pkg/events"
	"trading-system/pkg/position"
)

// PositionStore is the position service's persistent state: the fills
// inbox (idempotency markers) and the per-symbol ledger, in one file so
// that "mark fill as applied" and "apply fill" commit atomically — the
// transactional inbox pattern. A restart no longer forgets positions
// or dedup markers.
type PositionStore struct {
	db *sql.DB
}

func NewPositionStore(db *sql.DB) (*PositionStore, error) {
	s := &PositionStore{db: db}
	for _, stmt := range []string{
		`CREATE TABLE IF NOT EXISTS fills_inbox (
			execution_id TEXT PRIMARY KEY,
			applied_at   INTEGER NOT NULL
		)`,
		`CREATE TABLE IF NOT EXISTS positions (
			symbol       TEXT PRIMARY KEY,
			quantity     TEXT NOT NULL,
			average      TEXT NOT NULL,
			realized_pnl TEXT NOT NULL
		)`,
	} {
		if _, err := db.Exec(stmt); err != nil {
			return nil, fmt.Errorf("migrate position store: %w", err)
		}
	}
	return s, nil
}

// ApplyResult reports what a call to ApplyFillTx did.
type ApplyResult struct {
	Applied  bool              // false means the ExecutionID was already in the inbox
	Snapshot position.Position // post-fill state (or current state on a duplicate)
	FillPnL  decimal.Decimal   // PnL realized by this fill (zero on a duplicate)
}

// ApplyFillTx applies a fill exactly once. The inbox insert and the
// ledger update commit in one transaction:
//
//   - crash before COMMIT ⇒ nothing happened; broker redelivery restarts clean
//   - crash after COMMIT  ⇒ redelivery returns Applied=false with the current
//     snapshot; the caller re-publishes that snapshot (never skip!)
//
// Inbox rows are kept forever: RabbitMQ can redeliver arbitrarily late
// (consumer down for hours), so any TTL shorter than the worst-case
// redelivery delay would reintroduce double-application.
func (s *PositionStore) ApplyFillTx(ctx context.Context, fill events.OrderFilled) (ApplyResult, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return ApplyResult{}, fmt.Errorf("begin apply-fill tx: %w", err)
	}
	defer tx.Rollback() // no-op after a successful Commit

	// 1. Inbox check. Check-then-insert inside one transaction is race-free
	//    here: MaxOpenConns(1) serializes this process, and no other process
	//    owns this file.
	var seen bool
	if err := tx.QueryRowContext(ctx,
		`SELECT EXISTS(SELECT 1 FROM fills_inbox WHERE execution_id = ?)`,
		fill.ExecutionID,
	).Scan(&seen); err != nil {
		return ApplyResult{}, fmt.Errorf("fills inbox check: %w", err)
	}

	// 2. Load current state (zero position for unseen symbols).
	snap, err := loadPositionTx(ctx, tx, fill.Symbol)
	if err != nil {
		return ApplyResult{}, fmt.Errorf("load position %s: %w", fill.Symbol, err)
	}

	if seen {
		// Duplicate: the state change is already committed. Hand back the
		// snapshot so the caller can re-publish it — skipping here would
		// lose the PositionUpdated event (crash-after-commit-before-publish).
		return ApplyResult{Applied: false, Snapshot: snap}, nil
	}

	// 3. Apply the fill and persist new state + inbox marker, atomically.
	pnl := snap.ApplyFill(fill.Side, fill.Quantity, fill.Price)
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO positions (symbol, quantity, average, realized_pnl)
		VALUES (?, ?, ?, ?)
		ON CONFLICT(symbol) DO UPDATE SET
			quantity     = excluded.quantity,
			average      = excluded.average,
			realized_pnl = excluded.realized_pnl`,
		fill.Symbol, snap.Quantity.String(), snap.Average.String(), snap.RealizedPnL.String(),
	); err != nil {
		return ApplyResult{}, fmt.Errorf("upsert position %s: %w", fill.Symbol, err)
	}
	if _, err := tx.ExecContext(ctx,
		`INSERT INTO fills_inbox (execution_id, applied_at) VALUES (?, ?)`,
		fill.ExecutionID, time.Now().UnixMilli(),
	); err != nil {
		return ApplyResult{}, fmt.Errorf("insert fills inbox: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return ApplyResult{}, fmt.Errorf("commit apply-fill: %w", err)
	}
	return ApplyResult{Applied: true, Snapshot: snap, FillPnL: pnl}, nil
}

// LoadAll returns the whole ledger — startup log / sanity check only.
// The store itself always reads fresh state inside its transactions, so
// there is no in-memory copy to keep in sync.
func (s *PositionStore) LoadAll(ctx context.Context) (map[string]position.Position, error) {
	rows, err := s.db.QueryContext(ctx,
		`SELECT symbol, quantity, average, realized_pnl FROM positions`)
	if err != nil {
		return nil, fmt.Errorf("load positions: %w", err)
	}
	defer rows.Close()

	out := make(map[string]position.Position)
	for rows.Next() {
		var symbol, qty, avg, pnl string
		if err := rows.Scan(&symbol, &qty, &avg, &pnl); err != nil {
			return nil, fmt.Errorf("scan position: %w", err)
		}
		q, err := textDecimal(qty)
		if err != nil {
			return nil, fmt.Errorf("position %s quantity: %w", symbol, err)
		}
		a, err := textDecimal(avg)
		if err != nil {
			return nil, fmt.Errorf("position %s average: %w", symbol, err)
		}
		p, err := textDecimal(pnl)
		if err != nil {
			return nil, fmt.Errorf("position %s realized_pnl: %w", symbol, err)
		}
		out[symbol] = position.Position{Quantity: q, Average: a, RealizedPnL: p}
	}
	return out, rows.Err()
}

// loadPositionTx reads one symbol's ledger row inside an open transaction.
func loadPositionTx(ctx context.Context, tx *sql.Tx, symbol string) (position.Position, error) {
	var qty, avg, pnl string
	err := tx.QueryRowContext(ctx,
		`SELECT quantity, average, realized_pnl FROM positions WHERE symbol = ?`, symbol,
	).Scan(&qty, &avg, &pnl)
	if errors.Is(err, sql.ErrNoRows) {
		return position.Position{
			Quantity:    decimal.Zero,
			Average:     decimal.Zero,
			RealizedPnL: decimal.Zero,
		}, nil
	}
	if err != nil {
		return position.Position{}, err
	}
	q, err := textDecimal(qty)
	if err != nil {
		return position.Position{}, fmt.Errorf("quantity: %w", err)
	}
	a, err := textDecimal(avg)
	if err != nil {
		return position.Position{}, fmt.Errorf("average: %w", err)
	}
	p, err := textDecimal(pnl)
	if err != nil {
		return position.Position{}, fmt.Errorf("realized_pnl: %w", err)
	}
	return position.Position{Quantity: q, Average: a, RealizedPnL: p}, nil
}

// textDecimal parses a decimal stored as TEXT. Decimals are never stored
// as REAL: SQLite floats would silently corrupt money math.
func textDecimal(s string) (decimal.Decimal, error) {
	v, err := decimal.NewFromString(s)
	if err != nil {
		return decimal.Decimal{}, fmt.Errorf("bad decimal %q: %w", s, err)
	}
	return v, nil
}
