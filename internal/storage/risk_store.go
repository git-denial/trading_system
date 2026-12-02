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
	DecisionRetired                       // intent already evaluated; its order is no longer live (filled or dead-letter-released) — nothing to replay
)

func (d RiskDecision) String() string {
	switch d {
	case DecisionApproved:
		return "APPROVED"
	case DecisionRejected:
		return "REJECTED"
	case DecisionDuplicate:
		return "DUPLICATE"
	case DecisionRetired:
		return "RETIRED"
	default:
		return "UNKNOWN"
	}
}

const (
	statusReserved  = "RESERVED"
	statusSubmitted = "SUBMITTED"
)

// ReleaseOutcome is why a dead-letter did or did not free capacity.
type ReleaseOutcome int

const (
	ReleaseNoMatch      ReleaseOutcome = iota // no live reservation: already filled or already released
	ReleaseStaleAttempt                       // superseded publish — a newer attempt's copy may still be live
	ReleaseSubmitted                          // order was SUBMITTED; its fill may still land
	ReleaseReleased                           // reservation released; capacity freed
)

func (o ReleaseOutcome) String() string {
	switch o {
	case ReleaseNoMatch:
		return "NO_MATCH"
	case ReleaseStaleAttempt:
		return "STALE_ATTEMPT"
	case ReleaseSubmitted:
		return "SUBMITTED"
	case ReleaseReleased:
		return "RELEASED"
	default:
		return "UNKNOWN"
	}
}

// Release audit reasons, recorded per released_orders row. "expired" is
// the immediate dead-letter release of a still-RESERVED order; the
// deferred-release path (ReleaseSubmittedReservation) records
// "expired-submitted" for the SUBMITTED orders it retires — the chaos
// suite counts the reasons separately, because only the latter proves
// the audit's stuck-SUBMITTED edge actually recovered.
const (
	ReleaseReasonExpired          = "expired"
	ReleaseReasonExpiredSubmitted = "expired-submitted"
)

// RiskStore is the risk engine's persistent state: intent inbox (which
// doubles as the outbox for approved orders), fill inbox, settled
// positions and in-flight reservations. There is deliberately no
// in-memory copy — every decision is made against this store, inside
// a transaction, so a restart cannot under-count positions and approve
// orders that breach the limit.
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
			attempt    INTEGER NOT NULL DEFAULT 1,
			created_at INTEGER NOT NULL,
			updated_at INTEGER NOT NULL
		)`,
		`CREATE TABLE IF NOT EXISTS released_orders (
			order_id    TEXT PRIMARY KEY,
			released_at INTEGER NOT NULL,
			reason      TEXT NOT NULL DEFAULT 'expired'
		)`,
		`CREATE TABLE IF NOT EXISTS deferred_releases (
			order_id TEXT NOT NULL,
			attempt INTEGER NOT NULL,
			due_at  INTEGER NOT NULL,
			PRIMARY KEY (order_id, attempt)
		)`,
		`CREATE INDEX IF NOT EXISTS idx_in_flight_symbol ON in_flight_orders(symbol)`,
	} {
		if _, err := db.Exec(stmt); err != nil {
			return nil, fmt.Errorf("migrate risk store: %w", err)
		}
	}

	// The attempt and reason columns were added after the first releases;
	// CREATE TABLE IF NOT EXISTS cannot evolve a table that already
	// exists, so existing databases get one-time ALTERs. Every live
	// reservation predates attempts, so they all backfill to attempt 1 —
	// the attempt every earlier publish effectively was; every recorded
	// release predates reasons, so they all backfill to "expired" — the
	// only release path that existed when they were written.
	if err := addColumnIfMissing(db, "in_flight_orders", "attempt", "attempt INTEGER NOT NULL DEFAULT 1"); err != nil {
		return nil, err
	}
	if err := addColumnIfMissing(db, "released_orders", "reason", "reason TEXT NOT NULL DEFAULT 'expired'"); err != nil {
		return nil, err
	}
	return s, nil
}

// addColumnIfMissing evolves a table that CREATE TABLE IF NOT EXISTS
// cannot: a column introduced after the first release is detected via
// PRAGMA table_info and added with a one-time ALTER. Idempotent — a
// second run sees the column and does nothing.
func addColumnIfMissing(db *sql.DB, table, column, ddl string) error {
	rows, err := db.Query(fmt.Sprintf(`PRAGMA table_info(%s)`, table))
	if err != nil {
		return fmt.Errorf("migrate risk store (%s table_info): %w", table, err)
	}
	has := false
	for rows.Next() {
		var cid int
		var name, ctype string
		var notnull int
		var dflt sql.NullString
		var pk int
		if err := rows.Scan(&cid, &name, &ctype, &notnull, &dflt, &pk); err != nil {
			rows.Close()
			return fmt.Errorf("migrate risk store (scan %s table_info): %w", table, err)
		}
		if name == column {
			has = true
		}
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return fmt.Errorf("migrate risk store (iterate %s table_info): %w", table, err)
	}
	rows.Close()
	if !has {
		if _, err := db.Exec(fmt.Sprintf(`ALTER TABLE %s ADD COLUMN %s`, table, ddl)); err != nil {
			return fmt.Errorf("migrate risk store (add %s.%s): %w", table, column, err)
		}
	}
	return nil
}

// ApproveAndReserve evaluates an intent against persisted state and, if
// it passes, commits the intent to the inbox (storing the order payload
// as an outbox for replay) plus the reservation — atomically.
//
//	DecisionApproved  ⇒ reservation committed; committedOrder carries
//	                    attempt 1 — the caller publishes it
//	DecisionDuplicate ⇒ intent evaluated before; storedOrder is the stored
//	                    payload with its attempt BUMPED — the caller
//	                    re-publishes it (crash recovery). Returned only
//	                    while the reservation is still live.
//	DecisionRetired   ⇒ intent evaluated before; its order is no longer
//	                    live (filled, or released via dead-letter) — do NOT
//	                    re-publish; the caller just Acks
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
		// The outbox payload may only be re-published while the
		// reservation it stands for is still live. A reservation
		// leaves the book only via its order's fill (ApplyFill
		// deletes it) or a dead-letter release (ReleaseReservation
		// deletes it) — both delete the row — so a missing row means
		// re-publishing would mint an order nobody reserved.
		var attempt int
		err = tx.QueryRowContext(ctx,
			`SELECT attempt FROM in_flight_orders WHERE order_id = ?`, stored.OrderID,
		).Scan(&attempt)
		switch {
		case errors.Is(err, sql.ErrNoRows):
			// Filled or dead-letter-released — the order is retired.
			return DecisionRetired, nil, nil
		case err != nil:
			return 0, nil, fmt.Errorf("reservation liveness for intent %s: %w", intent.ID, err)
		}
		// Live reservation: this re-publish SUPERSEDES every earlier
		// copy. Bump the attempt counter inside this transaction — it
		// commits before the caller can publish — so a dead-letter
		// minted from any EARLIER copy (it may still sit in
		// execution.orders.dead) can no longer match the reservation
		// it was dead-lettered from. Without the bump, the restart
		// ordering "intentWorker replays first, deadLetterWorker
		// consumes the stale dead-letter one millisecond later" freed
		// the live replacement copy's capacity and reopened the
		// bypass.
		attempt++
		if _, err := tx.ExecContext(ctx,
			`UPDATE in_flight_orders SET attempt = ?, updated_at = ? WHERE order_id = ?`,
			attempt, time.Now().UnixMilli(), stored.OrderID,
		); err != nil {
			return 0, nil, fmt.Errorf("bump attempt for order %s: %w", stored.OrderID, err)
		}
		stored.Attempt = attempt
		if err := tx.Commit(); err != nil {
			return 0, nil, fmt.Errorf("commit replay bump for order %s: %w", stored.OrderID, err)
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
	order.Attempt = 1 // first publish; dead-letters carry it back for matching release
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
			(order_id, symbol, side, quantity, status, attempt, created_at, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
		order.OrderID, order.Symbol, order.Side, order.Quantity.String(), statusReserved, order.Attempt, now, now,
	); err != nil {
		return 0, nil, fmt.Errorf("reserve order %s: %w", order.OrderID, err)
	}
	if err := tx.Commit(); err != nil {
		return 0, nil, fmt.Errorf("commit approve: %w", err)
	}
	return DecisionApproved, &order, nil
}

// MarkSubmitted transitions a reservation to SUBMITTED. Returns false if
// the order is no longer in flight (already filled, or released).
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

	// Release the reservation (no-op if it was already released via
	// dead-letter or never existed — the fill still settles; the
	// reconciler surfaces such disagreements).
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

// ReleaseReservation retires a reservation whose order will never
// fill: the broker dead-lettered its OrderCreated — the TTL lapsed
// (execution down, backlog) or execution dropped it as poison. The
// reservation row and an audit marker go in one transaction, so the
// marker can never claim a release that did not happen (the chaos
// suite counts it to prove dead-letters were processed).
//
// Release is REFUSED — the capacity stays spent — in two cases:
//
//	StaleAttempt: the dead-letter was minted from an EARLIER published
//	copy. A later outbox replay bumped the reservation to a newer
//	attempt whose copy may still be live in execution.orders; only
//	that attempt's own dead-letter (or fill) may release it.
//
//	Submitted: execution confirmed consuming this order BEFORE the
//	dead-letter could exist (an unacked crash re-queues a past-TTL
//	message whose expiry is preserved, so the broker dead-letters it
//	even though its OrderFilled was already published and confirmed —
//	delivery XOR expiry does not hold under unacked-crash semantics).
//	Its fill may still be queued in risk.orders, so the reservation is
//	never released here: the caller parks a deferred release
//	(DeferSubmittedRelease) and ReleaseSubmittedReservation retires it
//	once the lifecycle queue is provably quiet and the grace has
//	elapsed — no SUBMITTED row is left stuck until reset.
//
// This is the ONLY way a reservation leaves the book besides its
// order's fill. There is deliberately no age-based reaper: a queued
// order is buffered, not dead, and deleting reservations by age
// re-opens capacity while their orders are still live — during an
// execution outage every reap cycle minted another limit's worth of
// approvals, and recovery settled past the limit.
//
// Idempotent: a redelivered dead-letter for an order that already
// filled or was already released matches nothing (ReleaseNoMatch) —
// the caller Acks either way.
func (s *RiskStore) ReleaseReservation(ctx context.Context, orderID string, attempt int) (ReleaseOutcome, error) {
	if attempt < 1 {
		// Legacy dead-letter minted before attempts existed; the
		// migration backfilled every live reservation to attempt 1.
		attempt = 1
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, fmt.Errorf("begin release tx: %w", err)
	}
	defer tx.Rollback()

	res, err := tx.ExecContext(ctx,
		`DELETE FROM in_flight_orders
		 WHERE order_id = ? AND attempt = ? AND status = ?`,
		orderID, attempt, statusReserved,
	)
	if err != nil {
		return 0, fmt.Errorf("release reservation %s: %w", orderID, err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return 0, fmt.Errorf("release reservation %s (rows): %w", orderID, err)
	}
	if n == 0 {
		// Nothing matched. Diagnose the refusal for the caller's log.
		var curAttempt int
		var status string
		err := tx.QueryRowContext(ctx,
			`SELECT attempt, status FROM in_flight_orders WHERE order_id = ?`, orderID,
		).Scan(&curAttempt, &status)
		switch {
		case errors.Is(err, sql.ErrNoRows):
			// Already filled or already released — nothing to do.
			return ReleaseNoMatch, nil
		case err != nil:
			return 0, fmt.Errorf("release diagnosis %s: %w", orderID, err)
		case curAttempt != attempt:
			// Live row on a newer attempt than this dead-letter's —
			// the replay superseded it, whatever the row's status: a
			// stale dead-letter parks nothing (a SUBMITTED row on the
			// newer attempt is that attempt's concern — its own fill
			// or its own dead-letter).
			return ReleaseStaleAttempt, nil
		case status == statusSubmitted:
			// The order was consumed; its fill may still land.
			return ReleaseSubmitted, nil
		default:
			// This attempt's live reservation, somehow not RESERVED —
			// unreachable (the DELETE above matched it); refuse.
			return ReleaseStaleAttempt, nil
		}
	}

	if _, err := tx.ExecContext(ctx,
		`INSERT OR IGNORE INTO released_orders (order_id, released_at, reason) VALUES (?, ?, ?)`,
		orderID, time.Now().UnixMilli(), ReleaseReasonExpired,
	); err != nil {
		return 0, fmt.Errorf("record release %s: %w", orderID, err)
	}

	if err := tx.Commit(); err != nil {
		return 0, fmt.Errorf("commit release: %w", err)
	}
	return ReleaseReleased, nil
}

// DeferredRelease is one parked SUBMITTED-release, durable across risk
// restarts.
type DeferredRelease struct {
	OrderID string
	Attempt int
	DueAt   int64 // unix millis
}

// DeferSubmittedRelease parks the release a SUBMITTED refusal
// produced: the broker proved the order's OrderCreated dead (TTL
// dead-letter), but execution had already confirmed consuming it, so its
// OrderFilled may still be in flight. The deferred-release worker
// retires the park with ReleaseSubmittedReservation once the grace has
// elapsed and the lifecycle queue is provably quiet. Idempotent per
// (order, attempt): a redelivered dead-letter re-parks the same park.
func (s *RiskStore) DeferSubmittedRelease(ctx context.Context, orderID string, attempt int, dueAt time.Time) error {
	if attempt < 1 {
		// Legacy dead-letter minted before attempts existed; the
		// migration backfilled every live reservation to attempt 1.
		attempt = 1
	}
	if _, err := s.db.ExecContext(ctx,
		`INSERT OR IGNORE INTO deferred_releases (order_id, attempt, due_at) VALUES (?, ?, ?)`,
		orderID, attempt, dueAt.UnixMilli(),
	); err != nil {
		return fmt.Errorf("defer submitted release %s: %w", orderID, err)
	}
	return nil
}

// DueDeferredReleases lists parked releases whose grace has elapsed.
func (s *RiskStore) DueDeferredReleases(ctx context.Context, now time.Time) ([]DeferredRelease, error) {
	rows, err := s.db.QueryContext(ctx,
		`SELECT order_id, attempt, due_at FROM deferred_releases WHERE due_at <= ? ORDER BY due_at`,
		now.UnixMilli(),
	)
	if err != nil {
		return nil, fmt.Errorf("list due deferred releases: %w", err)
	}
	defer rows.Close()
	var out []DeferredRelease
	for rows.Next() {
		var d DeferredRelease
		if err := rows.Scan(&d.OrderID, &d.Attempt, &d.DueAt); err != nil {
			return nil, fmt.Errorf("scan deferred release: %w", err)
		}
		out = append(out, d)
	}
	return out, rows.Err()
}

// ReleaseSubmittedReservation retires a parked SUBMITTED release. Its
// ONLY legal caller is the deferred-release worker, and only after
// waitForLifecycleQuiescent proved every lifecycle event published
// before it applied AND the park's grace elapsed — together those are
// the proof that the fill will never land: the broker dead-lettered the
// order's only message copy (so no consumer can still be holding it
// and a live execution's fill publish must predate the barrier), and
// every fill published before the barrier has been applied, so a
// still-SUBMITTED row can only mean its fill never existed. Called
// outside that protocol it would re-open Bypass B — which is why this
// is a separate method, not a flag on ReleaseReservation.
//
// Attempt-guarded like ReleaseReservation: a park minted from an older
// copy never releases a replay-bumped row. The release, its audit
// marker (reason "expired-submitted") and the park's retirement commit
// in ONE transaction; a park that no longer matches a live SUBMITTED
// row is retired without releasing anything (its fill landed, or a
// newer attempt owns the reservation).
func (s *RiskStore) ReleaseSubmittedReservation(ctx context.Context, orderID string, attempt int) (ReleaseOutcome, error) {
	if attempt < 1 {
		// Legacy dead-letter minted before attempts existed; the
		// migration backfilled every live reservation to attempt 1.
		attempt = 1
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, fmt.Errorf("begin deferred release tx: %w", err)
	}
	defer tx.Rollback()

	res, err := tx.ExecContext(ctx,
		`DELETE FROM in_flight_orders
		 WHERE order_id = ? AND attempt = ? AND status = ?`,
		orderID, attempt, statusSubmitted,
	)
	if err != nil {
		return 0, fmt.Errorf("deferred release %s: %w", orderID, err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return 0, fmt.Errorf("deferred release %s (rows): %w", orderID, err)
	}
	if n == 0 {
		// Nothing matched. Diagnose for the caller's log, and retire the
		// park either way: a park that no longer matches a live SUBMITTED
		// row must never linger as a stuck row's ghost.
		var curAttempt int
		var status string
		derr := tx.QueryRowContext(ctx,
			`SELECT attempt, status FROM in_flight_orders WHERE order_id = ?`, orderID,
		).Scan(&curAttempt, &status)
		outcome := ReleaseStaleAttempt
		if errors.Is(derr, sql.ErrNoRows) {
			// Its fill landed first — the park outlived the row.
			outcome = ReleaseNoMatch
		} else if derr != nil {
			return 0, fmt.Errorf("deferred release diagnosis %s: %w", orderID, derr)
		}
		// A live row this park does not match (a replay bumped the attempt
		// — the newer copy owns the reservation now), or no row at all:
		// retire the park, never the reservation.
		if _, err := tx.ExecContext(ctx,
			`DELETE FROM deferred_releases WHERE order_id = ? AND attempt = ?`,
			orderID, attempt,
		); err != nil {
			return 0, fmt.Errorf("retire deferred park %s: %w", orderID, err)
		}
		if err := tx.Commit(); err != nil {
			return 0, fmt.Errorf("commit deferred park retirement: %w", err)
		}
		return outcome, nil
	}

	if _, err := tx.ExecContext(ctx,
		`INSERT OR IGNORE INTO released_orders (order_id, released_at, reason) VALUES (?, ?, ?)`,
		orderID, time.Now().UnixMilli(), ReleaseReasonExpiredSubmitted,
	); err != nil {
		return 0, fmt.Errorf("record deferred release %s: %w", orderID, err)
	}
	if _, err := tx.ExecContext(ctx,
		`DELETE FROM deferred_releases WHERE order_id = ? AND attempt = ?`,
		orderID, attempt,
	); err != nil {
		return 0, fmt.Errorf("retire released deferred park %s: %w", orderID, err)
	}
	if err := tx.Commit(); err != nil {
		return 0, fmt.Errorf("commit deferred release: %w", err)
	}
	return ReleaseReleased, nil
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
	err := tx.QueryRowContext(ctx,
		`SELECT quantity FROM positions WHERE symbol = ?`, symbol,
	).Scan(&q)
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
