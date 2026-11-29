package storage

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/shopspring/decimal"

	"trading-system/pkg/events"
)

// RiskDecision is the outcome of evaluating an order intent.
type RiskDecision int

const (
	DecisionApproved  RiskDecision = iota // reservation committed; caller publishes the order
	DecisionRejected                      // order would push its own side past the limit; nothing persisted
	DecisionDuplicate                     // intent already evaluated; stored order returned for replay
)

func (d RiskDecision) String() string {
	switch d {
	case DecisionApproved:
		return "APPROVED"
	case DecisionRejected:
		return "REJECTED"
	case DecisionDuplicate:
		return "DUPLICATE"
	default:
		return "UNKNOWN"
	}
}

const (
	statusReserved  = "RESERVED"
	statusSubmitted = "SUBMITTED"
)


type RiskStore struct {
	db *sql.DB
}

func NewRiskStore(db *sql.DB) (*RiskStore, error) {
	s := &RiskStore{db: db}
	for _, stmt := range []string{
		`CREATE TABLE IF NOT EXISTS intents_inbox (
			intent_id  TEXT PRIMARY KEY,
			order_json TEXT NOT NULL,
			created_at INTEGER NOT NULL
		)`,
		`CREATE TABLE IF NOT EXISTS fills_inbox (
			execution_id TEXT PRIMARY KEY,
			applied_at   INTEGER NOT NULL
		)`,
		`CREATE TABLE IF NOT EXISTS positions (
			symbol   TEXT PRIMARY KEY,
			quantity TEXT NOT NULL
		)`,
		`CREATE TABLE IF NOT EXISTS in_flight_orders (
			order_id   TEXT PRIMARY KEY,
			symbol     TEXT NOT NULL,
			side       TEXT NOT NULL,
			quantity   TEXT NOT NULL,
			status     TEXT NOT NULL,
			created_at INTEGER NOT NULL,
			updated_at INTEGER NOT NULL
		)`,
		`CREATE INDEX IF NOT EXISTS idx_in_flight_symbol ON in_flight_orders(symbol)`,
	} {
		if _, err := db.Exec(stmt); err != nil {
			return nil, fmt.Errorf("migrate risk store: %w", err)
		}
	}
	return s, nil
}

// ApproveAndReserve evaluates an intent against persisted state and, if
// it passes, commits the intent to the inbox (storing the order payload
// as an outbox for replay) plus the reservation — atomically.
//
//	DecisionApproved  ⇒ reservation committed; caller must publish order
//	DecisionDuplicate ⇒ intent evaluated before; storedOrder is the original
//	                    payload — caller re-publishes it (crash recovery)
//	DecisionRejected  ⇒ limit breach; nothing persisted (rejections are
//	                    side-effect-free, so a redelivery just re-evaluates)
func (s *RiskStore) ApproveAndReserve(
	ctx context.Context,
	intent events.OrderIntent,
	order events.OrderCreated,
	maxPosition decimal.Decimal,
) (RiskDecision, *events.OrderCreated, error) {
	// Defense-in-depth: ingress already validated the side
	// (events.ValidateOrder accepts exactly BUY/SELL); refusing
	// anything else here keeps the projection's sign handling and
	// the directional bound below from ever disagreeing on an
	// unexpected side (direct callers bypass the ingress check).
	if intent.Side != "BUY" && intent.Side != "SELL" {
		return 0, nil, fmt.Errorf("approve intent %s: unknown side %q", intent.ID, intent.Side)
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, nil, fmt.Errorf("begin approve tx: %w", err)
	}
	defer tx.Rollback()

	// 1. Has this intent been evaluated before? (outbox replay path)
	var orderJSON string
	err = tx.QueryRowContext(ctx,
		`SELECT order_json FROM intents_inbox WHERE intent_id = ?`, intent.ID,
	).Scan(&orderJSON)
	switch {
	case err == nil:
		var stored events.OrderCreated
		if uerr := json.Unmarshal([]byte(orderJSON), &stored); uerr != nil {
			return 0, nil, fmt.Errorf("decode stored order for intent %s: %w", intent.ID, uerr)
		}
		return DecisionDuplicate, &stored, nil
	case !errors.Is(err, sql.ErrNoRows):
		return 0, nil, fmt.Errorf("intents inbox check: %w", err)
	}

	// 2. Position-limit check against persisted state: worst case on the
	//    candidate's side (settled + same-side in-flight + candidate).
	projected, err := projectedPositionTx(ctx, tx, intent.Symbol, intent.Side, intent.Quantity)
	if err != nil {
		return 0, nil, err
	}
	// Directional bound: an order may not push its own side past the
	// limit, but a book that is already beyond it (reap race — a fill
	// that settled after its reservation was deleted) must still be
	// able to trade back toward the limit. An Abs() check here
	// rejects every fixed-size clip in both directions and locks the
	// symbol out of recovery.
	var breached bool
	if intent.Side == "BUY" {
		breached = projected.GreaterThan(maxPosition)
	} else { // "SELL" — the guard above pinned the side
		breached = projected.LessThan(maxPosition.Neg())
	}
	if breached {
		return DecisionRejected, nil, nil
	}

	// 3. Persist outbox + reservation atomically.
	orderBytes, err := json.Marshal(order)
	if err != nil {
		return 0, nil, fmt.Errorf("encode order for intent %s: %w", intent.ID, err)
	}
	now := time.Now().UnixMilli()
	if _, err := tx.ExecContext(ctx,
		`INSERT INTO intents_inbox (intent_id, order_json, created_at) VALUES (?, ?, ?)`,
		intent.ID, string(orderBytes), now,
	); err != nil {
		return 0, nil, fmt.Errorf("insert intents inbox: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO in_flight_orders
			(order_id, symbol, side, quantity, status, created_at, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?)`,
		order.OrderID, order.Symbol, order.Side, order.Quantity.String(), statusReserved, now, now,
	); err != nil {
		return 0, nil, fmt.Errorf("reserve order %s: %w", order.OrderID, err)
	}
	if err := tx.Commit(); err != nil {
		return 0, nil, fmt.Errorf("commit approve: %w", err)
	}
	return DecisionApproved, nil, nil
}

// MarkSubmitted transitions a reservation to SUBMITTED. Returns false if
// the order is no longer in flight (already filled, or reaped).
func (s *RiskStore) MarkSubmitted(ctx context.Context, orderID string) (bool, error) {
	res, err := s.db.ExecContext(ctx, `
		UPDATE in_flight_orders SET status = ?, updated_at = ?
		WHERE order_id = ?`,
		statusSubmitted, time.Now().UnixMilli(), orderID,
	)
	if err != nil {
		return false, fmt.Errorf("mark submitted %s: %w", orderID, err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("mark submitted %s (rows): %w", orderID, err)
	}
	return n > 0, nil
}

// ApplyFill settles a fill exactly once: inbox marker, signed position
// delta and reservation release commit in one transaction. A duplicate
// fill (already in the inbox) is a no-op — unlike the position service
// there is no external side effect to re-publish, so the caller just Acks.
func (s *RiskStore) ApplyFill(ctx context.Context, fill events.OrderFilled) (bool, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, fmt.Errorf("begin fill tx: %w", err)
	}
	defer tx.Rollback()

	var seen bool
	if err := tx.QueryRowContext(ctx,
		`SELECT EXISTS(SELECT 1 FROM fills_inbox WHERE execution_id = ?)`,
		fill.ExecutionID,
	).Scan(&seen); err != nil {
		return false, fmt.Errorf("fills inbox check: %w", err)
	}
	if seen {
		return false, nil
	}

	// Settled position delta (read-modify-write; exact decimals in Go).
	net := decimal.Zero
	var q string
	err = tx.QueryRowContext(ctx,
		`SELECT quantity FROM positions WHERE symbol = ?`, fill.Symbol,
	).Scan(&q)
	switch {
	case err == nil:
		v, cerr := textDecimal(q)
		if cerr != nil {
			return false, fmt.Errorf("position %s: %w", fill.Symbol, cerr)
		}
		net = v
	case errors.Is(err, sql.ErrNoRows):
		// starts at zero
	default:
		return false, fmt.Errorf("load position %s: %w", fill.Symbol, err)
	}
	if fill.Side == "BUY" {
		net = net.Add(fill.Quantity)
	} else { // "SELL" — ValidateOrder ran at ingress
		net = net.Sub(fill.Quantity)
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO positions (symbol, quantity) VALUES (?, ?)
		ON CONFLICT(symbol) DO UPDATE SET quantity = excluded.quantity`,
		fill.Symbol, net.String(),
	); err != nil {
		return false, fmt.Errorf("upsert position %s: %w", fill.Symbol, err)
	}

	// Release the reservation (no-op if it was reaped or never existed —
	// the fill still settles; the reconciler surfaces such disagreements).
	if _, err := tx.ExecContext(ctx,
		`DELETE FROM in_flight_orders WHERE order_id = ?`, fill.OrderID,
	); err != nil {
		return false, fmt.Errorf("release reservation %s: %w", fill.OrderID, err)
	}

	if _, err := tx.ExecContext(ctx,
		`INSERT INTO fills_inbox (execution_id, applied_at) VALUES (?, ?)`,
		fill.ExecutionID, time.Now().UnixMilli(),
	); err != nil {
		return false, fmt.Errorf("insert fills inbox: %w", err)
	}

	if err := tx.Commit(); err != nil {
		return false, fmt.Errorf("commit fill: %w", err)
	}
	return true, nil
}

// ReapStale releases reservations that have been stuck too long: RESERVED
// orders that never reached SUBMITTED (publish lost, execution down) and
// SUBMITTED orders that never filled (execution died mid-flight).
// Releasing re-opens position capacity. Trade-off: if such an order fills
// after being reaped, the fill settles without ever having had a live
// reservation — the reconciler surfaces that disagreement.
func (s *RiskStore) ReapStale(ctx context.Context, reservedMaxAge, submittedMaxAge time.Duration) (int64, error) {
	now := time.Now().UnixMilli()
	res, err := s.db.ExecContext(ctx, `
		DELETE FROM in_flight_orders
		WHERE (status = ? AND updated_at < ?)
		   OR (status = ? AND updated_at < ?)`,
		statusReserved, now-reservedMaxAge.Milliseconds(),
		statusSubmitted, now-submittedMaxAge.Milliseconds(),
	)
	if err != nil {
 		return 0, fmt.Errorf("reap stale reservations: %w", err)
	}
	return res.RowsAffected()
}

// projectedPositionTx computes the worst-case settled position on the
// candidate's side: settled + every in-flight order on the SAME side +
// the candidate. Opposing in-flight orders are deliberately ignored —
// fills are not atomic, so any subset of the in-flight book can land
// (or never land), and an opposing order must never be assumed to
// offset. Summing in Go with exact decimals (never let SQLite coerce
// TEXT decimals to REAL).
func projectedPositionTx(ctx context.Context, tx *sql.Tx, symbol, side string, qty decimal.Decimal) (decimal.Decimal, error) {
	net := decimal.Zero

	var q string
	err := tx.QueryRowContext(ctx, `SELECT quantity FROM positions WHERE symbol = ?`, symbol,).Scan(&q)
	switch {
	case err == nil:
		v, cerr := textDecimal(q)
		if cerr != nil {
			return net, fmt.Errorf("position %s: %w", symbol, cerr)
		}
		net = v
	case !errors.Is(err, sql.ErrNoRows):
		return net, fmt.Errorf("load position %s: %w", symbol, err)
	}

	rows, err := tx.QueryContext(ctx,
		`SELECT side, quantity FROM in_flight_orders WHERE symbol = ?`, symbol,
	)
	if err != nil {
		return net, fmt.Errorf("load in-flight %s: %w", symbol, err)
	}
	defer rows.Close()
	for rows.Next() {
		var rside, rqty string
		if err := rows.Scan(&rside, &rqty); err != nil {
			return net, fmt.Errorf("scan in-flight: %w", err)
		}
		if rside != side {
			continue // opposing side: cannot be assumed to offset
		}
		v, cerr := textDecimal(rqty)
		if cerr != nil {
			return net, cerr
		}
		if side == "BUY" {
			net = net.Add(v)
		} else { // "SELL" — side pinned by the guard in ApproveAndReserve
			net = net.Sub(v)
		}
	}
	if err := rows.Err(); err != nil {
		return net, fmt.Errorf("iterate in-flight: %w", err)
	}

	if side == "BUY" {
		net = net.Add(qty)
	} else if side == "SELL" {
		net = net.Sub(qty)
	}
	return net, nil
}
