package storage

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/shopspring/decimal"

	"trading-system/pkg/events"
)

func openTestRiskStore(t *testing.T) *RiskStore {
	t.Helper()
	db, err := OpenDB(filepath.Join(t.TempDir(), "risk.db"))
	if err != nil {
		t.Fatalf("OpenDB: %v", err)
	}
	t.Cleanup(func() { db.Close() })
	store, err := NewRiskStore(db)
	if err != nil {
		t.Fatalf("NewRiskStore: %v", err)
	}
	return store
}

func testIntent(id, side, qty, price string) events.OrderIntent {
	return events.OrderIntent{
		ID:       id,
		SignalID: "sig-" + id,
		Symbol:   "BTCUSDT",
		Side:     side,
		Quantity: decimal.RequireFromString(qty),
		Price:    decimal.RequireFromString(price),
	}
}

func testOrder(id, side, qty, price string) events.OrderCreated {
	return events.OrderCreated{
		OrderID:  id,
		SignalID: "sig",
		Symbol:   "BTCUSDT",
		Side:     side,
		Quantity: decimal.RequireFromString(qty),
		Price:    decimal.RequireFromString(price),
	}
}

func testExecFill(orderID, execID, side, qty, price string) events.OrderFilled {
	return events.OrderFilled{
		OrderID:     orderID,
		ExecutionID: execID,
		Symbol:      "BTCUSDT",
		Side:        side,
		Quantity:    decimal.RequireFromString(qty),
		Price:       decimal.RequireFromString(price),
	}
}

func TestApproveAndReserveAndReplay(t *testing.T) {
	ctx := context.Background()
	store := openTestRiskStore(t)
	max := decimal.RequireFromString("0.2")

	// 1. First evaluation of i1 approves and reserves; the committed
	//    order carries attempt 1.
	decision, committed, err := store.ApproveAndReserve(ctx, testIntent("i1", "BUY", "0.1", "65000"), testOrder("ord-1", "BUY", "0.1", "65000"), max)
	if err != nil || decision != DecisionApproved {
		t.Fatalf("first evaluation = %v, %v; want APPROVED", decision, err)
	}
	if committed == nil || committed.OrderID != "ord-1" || committed.Attempt != 1 {
		t.Fatalf("committed order = %+v; want ord-1 attempt 1", committed)
	}

	// 2. Re-evaluating the same intent replays the stored order — even if
	//    the caller minted a different OrderID this time (crash scenario:
	//    committed, never published, redelivered) — with its attempt
	//    bumped for the re-publish.
	decision, stored, err := store.ApproveAndReserve(ctx, testIntent("i1", "BUY", "0.1", "65000"), testOrder("ord-CHANGED", "BUY", "0.1", "65000"), max)
	if err != nil || decision != DecisionDuplicate {
		t.Fatalf("re-evaluation = %v, %v; want DUPLICATE", decision, err)
	}
	if stored == nil || stored.OrderID != "ord-1" {
		t.Fatalf("stored order = %+v, want ord-1", stored)
	}
	if stored.Attempt != 2 {
		t.Fatalf("replayed attempt = %d; want 2 (bumped for the re-publish)", stored.Attempt)
	}

	// 3. Projected breach: 0.1 reserved + 0.15 candidate = 0.25 > 0.2.
	decision, _, err = store.ApproveAndReserve(ctx, testIntent("i2", "BUY", "0.15", "65000"), testOrder("ord-2", "BUY", "0.15", "65000"), max)
	if err != nil || decision != DecisionRejected {
		t.Fatalf("breach evaluation = %v, %v; want REJECTED", decision, err)
	}

	// 4. Settle ord-1: reservation released, settled position becomes 0.1.
	applied, err := store.ApplyFill(ctx, testExecFill("ord-1", "exec-1", "BUY", "0.1", "65000"))
	if err != nil || !applied {
		t.Fatalf("apply fill = %v, %v; want applied", applied, err)
	}

	// 5. Duplicate fill is a no-op.
	applied, err = store.ApplyFill(ctx, testExecFill("ord-1", "exec-1", "BUY", "0.1", "65000"))
	if err != nil || applied {
		t.Fatalf("duplicate fill = %v, %v; want no-op", applied, err)
	}

	// 6. After settling 0.1, a 0.15 buy still breaches (0.25 > 0.2)...
	decision, _, err = store.ApproveAndReserve(ctx, testIntent("i3", "BUY", "0.15", "65000"), testOrder("ord-3", "BUY", "0.15", "65000"), max)
	if err != nil || decision != DecisionRejected {
		t.Fatalf("post-settle breach = %v, %v; want REJECTED", decision, err)
	}

	// 7. ...but 0.1 passes: 0.1 settled + 0.1 candidate = exactly the limit.
	decision, _, err = store.ApproveAndReserve(ctx, testIntent("i4", "BUY", "0.1", "65000"), testOrder("ord-4", "BUY", "0.1", "65000"), max)
	if err != nil || decision != DecisionApproved {
		t.Fatalf("at-limit evaluation = %v, %v; want APPROVED (exactly at limit)", decision, err)
	}
}

// TestSellSideApproval exercises the SELL path through the store — the
// flow a two-sided strategy drives. A SELL that reduces or flips within
// the limit is approved; one that would push the book past the SHORT
// limit is rejected; SELL fills settle as negative deltas.
func TestSellSideApproval(t *testing.T) {
	ctx := context.Background()
	store := openTestRiskStore(t)
	max := decimal.RequireFromString("0.2")

	// 1. Open a long: BUY 0.1 approved, settled +0.1.
	decision, _, err := store.ApproveAndReserve(ctx, testIntent("s1", "BUY", "0.1", "65000"), testOrder("ord-s1", "BUY", "0.1", "65000"), max)
	if err != nil || decision != DecisionApproved {
		t.Fatalf("open long = %v, %v; want APPROVED", decision, err)
	}
	if applied, err := store.ApplyFill(ctx, testExecFill("ord-s1", "x-s1", "BUY", "0.1", "65000")); err != nil || !applied {
		t.Fatalf("settle open = %v, %v; want applied", applied, err)
	}

	// 2. SELL 0.15 from +0.1: projected -0.05 — within the limit on the
	//    short side, so it is approved (flipping direction is allowed).
	decision, _, err = store.ApproveAndReserve(ctx, testIntent("s2", "SELL", "0.15", "66000"), testOrder("ord-s2", "SELL", "0.15", "66000"), max)
	if err != nil || decision != DecisionApproved {
		t.Fatalf("sell flip = %v, %v; want APPROVED", decision, err)
	}
	if applied, err := store.ApplyFill(ctx, testExecFill("ord-s2", "x-s2", "SELL", "0.15", "66000")); err != nil || !applied {
		t.Fatalf("settle flip = %v, %v; want applied", applied, err)
	}

	// 3. The settled book is now short -0.05.
	var q string
	if err := store.db.QueryRow(`SELECT quantity FROM positions WHERE symbol = 'BTCUSDT'`).Scan(&q); err != nil {
		t.Fatalf("load position: %v", err)
	}
	if got := decimal.RequireFromString(q); !got.Equal(decimal.RequireFromString("-0.05")) {
		t.Fatalf("settled position = %s, want -0.05", q)
	}

	// 4. SELL 0.2 from -0.05: projected -0.25 breaches the short limit.
	decision, _, err = store.ApproveAndReserve(ctx, testIntent("s3", "SELL", "0.2", "66000"), testOrder("ord-s3", "SELL", "0.2", "66000"), max)
	if err != nil || decision != DecisionRejected {
		t.Fatalf("short breach = %v, %v; want REJECTED", decision, err)
	}

	// 5. BUY 0.05 from -0.05: projected 0.0 — covering is approved.
	decision, _, err = store.ApproveAndReserve(ctx, testIntent("s4", "BUY", "0.05", "64000"), testOrder("ord-s4", "BUY", "0.05", "64000"), max)
	if err != nil || decision != DecisionApproved {
		t.Fatalf("cover = %v, %v; want APPROVED", decision, err)
	}
}

// TestReservationsSurviveAge pins the core of the outage-minting fix:
// NOTHING deletes a reservation by age. The pre-TTL build had a reaper
// (30s RESERVED / 5min SUBMITTED) whose deletions re-opened capacity
// while the orders were still queued in execution.orders — every 30s
// cycle of an execution outage minted another limit's worth of approvals,
// and recovery settled past the limit (0.18 + 4x0.01 = 0.22 vs the 0.2
// limit). With TTL dead-lettering, the only release is the broker
// proving the order dead.
func TestReservationsSurviveAge(t *testing.T) {
	ctx := context.Background()
	store := openTestRiskStore(t)
	max := decimal.RequireFromString("0.2")

	// Settled 0.18; two 0.01 reservations bring the projection to 0.20.
	if d, _, err := store.ApproveAndReserve(ctx, testIntent("a0", "BUY", "0.18", "65000"), testOrder("ord-a0", "BUY", "0.18", "65000"), max); err != nil || d != DecisionApproved {
		t.Fatalf("open 0.18 = %v, %v; want APPROVED", d, err)
	}
	if applied, err := store.ApplyFill(ctx, testExecFill("ord-a0", "x-a0", "BUY", "0.18", "65000")); err != nil || !applied {
		t.Fatalf("settle 0.18 = %v, %v; want applied", applied, err)
	}
	for _, id := range []string{"a1", "a2"} {
		if d, _, err := store.ApproveAndReserve(ctx, testIntent(id, "BUY", "0.01", "65000"), testOrder("ord-"+id, "BUY", "0.01", "65000"), max); err != nil || d != DecisionApproved {
			t.Fatalf("approve %s = %v, %v; want APPROVED", id, d, err)
		}
	}

	// Age both reservations far past any deadline, the way an execution
	// outage does. The rows must survive: their orders are still live
	// (buffered in execution.orders), so the capacity is still spent.
	ancient := time.Now().Add(-10 * time.Minute).UnixMilli()
	if _, err := store.db.Exec(`UPDATE in_flight_orders SET updated_at = ?, created_at = ?`, ancient, ancient); err != nil {
		t.Fatalf("age reservations: %v", err)
	}

	// The third clip must still be rejected: 0.18 + 0.01 + 0.01 + 0.01
	// = 0.21 > 0.2. Pre-TTL, the reaper had deleted the two rows by now
	// and this approval sailed through — the mint.
	if d, _, err := store.ApproveAndReserve(ctx, testIntent("a3", "BUY", "0.01", "65000"), testOrder("ord-a3", "BUY", "0.01", "65000"), max); err != nil || d != DecisionRejected {
		t.Fatalf("aged-book approval = %v, %v; want REJECTED (reservations must survive age)", d, err)
	}

	// A fill for an aged reservation still settles normally.
	if applied, err := store.ApplyFill(ctx, testExecFill("ord-a1", "x-a1", "BUY", "0.01", "65000")); err != nil || !applied {
		t.Fatalf("settle aged reservation = %v, %v; want applied", applied, err)
	}
}

// TestReleaseReservation pins the dead-letter release contract: exactly
// the dead order's reservation goes, the audit marker is written once, a
// redelivered dead-letter no-ops, and the freed capacity is real — while
// a SUBMITTED reservation (its fill may still be queued) is refused.
func TestReleaseReservation(t *testing.T) {
	ctx := context.Background()
	store := openTestRiskStore(t)
	max := decimal.RequireFromString("0.2")

	// Book at the limit: settled 0.18 + two reserved clips.
	if d, _, err := store.ApproveAndReserve(ctx, testIntent("r0", "BUY", "0.18", "65000"), testOrder("ord-r0", "BUY", "0.18", "65000"), max); err != nil || d != DecisionApproved {
		t.Fatalf("open 0.18 = %v, %v; want APPROVED", d, err)
	}
	if applied, err := store.ApplyFill(ctx, testExecFill("ord-r0", "x-r0", "BUY", "0.18", "65000")); err != nil || !applied {
		t.Fatalf("settle 0.18 = %v, %v; want applied", applied, err)
	}
	for _, id := range []string{"r1", "r2"} {
		if d, _, err := store.ApproveAndReserve(ctx, testIntent(id, "BUY", "0.01", "65000"), testOrder("ord-"+id, "BUY", "0.01", "65000"), max); err != nil || d != DecisionApproved {
			t.Fatalf("approve %s = %v, %v; want APPROVED", id, d, err)
		}
	}
	if d, _, err := store.ApproveAndReserve(ctx, testIntent("r3", "BUY", "0.01", "65000"), testOrder("ord-r3", "BUY", "0.01", "65000"), max); err != nil || d != DecisionRejected {
		t.Fatalf("at limit = %v, %v; want REJECTED", d, err)
	}

	// The broker dead-letters ord-r1 (TTL expiry). Release: row gone,
	// marker written, capacity for exactly one more clip.
	outcome, err := store.ReleaseReservation(ctx, "ord-r1", 1)
	if err != nil || outcome != ReleaseReleased {
		t.Fatalf("release ord-r1 = %v, %v; want released", outcome, err)
	}
	if d, _, err := store.ApproveAndReserve(ctx, testIntent("r4", "BUY", "0.01", "65000"), testOrder("ord-r4", "BUY", "0.01", "65000"), max); err != nil || d != DecisionApproved {
		t.Fatalf("post-release approval = %v, %v; want APPROVED (the dead order's capacity returned)", d, err)
	}
	if d, _, err := store.ApproveAndReserve(ctx, testIntent("r5", "BUY", "0.01", "65000"), testOrder("ord-r5", "BUY", "0.01", "65000"), max); err != nil || d != DecisionRejected {
		t.Fatalf("beyond released capacity = %v, %v; want REJECTED", d, err)
	}

	// Redelivered dead-letter for the same order: no-op, no second marker.
	outcome, err = store.ReleaseReservation(ctx, "ord-r1", 1)
	if err != nil || outcome != ReleaseNoMatch {
		t.Fatalf("duplicate release = %v, %v; want no-op", outcome, err)
	}
	// Dead-letter for an order that never existed: no-op.
	outcome, err = store.ReleaseReservation(ctx, "ord-never", 1)
	if err != nil || outcome != ReleaseNoMatch {
		t.Fatalf("unknown-order release = %v, %v; want no-op", outcome, err)
	}

	// execution consumed ord-r2's order (OrderSubmitted observed) before
	// an unacked crash re-queued and expired it: its confirmed OrderFilled
	// may still be queued in risk.orders — the dead-letter must NOT free
	// the capacity. Only the fill releases the reservation.
	if found, err := store.MarkSubmitted(ctx, "ord-r2"); err != nil || !found {
		t.Fatalf("mark submitted ord-r2 = %v, %v; want found", found, err)
	}
	outcome, err = store.ReleaseReservation(ctx, "ord-r2", 1)
	if err != nil || outcome != ReleaseSubmitted {
		t.Fatalf("release of SUBMITTED ord-r2 = %v, %v; want SUBMITTED refusal", outcome, err)
	}
	if d, _, err := store.ApproveAndReserve(ctx, testIntent("r6", "BUY", "0.01", "65000"), testOrder("ord-r6", "BUY", "0.01", "65000"), max); err != nil || d != DecisionRejected {
		t.Fatalf("post-refusal approval = %v, %v; want REJECTED (SUBMITTED reservation kept)", d, err)
	}
	// The fill eventually lands: applied once, reservation released by
	// its fill — and the redelivered dead-letter is now a no-op.
	if applied, err := store.ApplyFill(ctx, testExecFill("ord-r2", "x-r2", "BUY", "0.01", "65000")); err != nil || !applied {
		t.Fatalf("settle ord-r2 = %v, %v; want applied", applied, err)
	}
	outcome, err = store.ReleaseReservation(ctx, "ord-r2", 1)
	if err != nil || outcome != ReleaseNoMatch {
		t.Fatalf("post-fill dead-letter = %v, %v; want no-op", outcome, err)
	}

	var markers int
	if err := store.db.QueryRow(`SELECT COUNT(*) FROM released_orders`).Scan(&markers); err != nil {
		t.Fatalf("count released_orders: %v", err)
	}
	if markers != 1 {
		t.Fatalf("released_orders has %d row(s); want exactly 1", markers)
	}

	// A defensive fill for a released order still settles — delivery XOR
	// expiry does not hold under unacked-crash semantics (a re-queued,
	// past-TTL message dead-letters even though its fill was already
	// published and confirmed), so ApplyFill must not depend on a live
	// reservation.
	if applied, err := store.ApplyFill(ctx, testExecFill("ord-r1", "x-r1", "BUY", "0.01", "65000")); err != nil || !applied {
		t.Fatalf("defensive fill = %v, %v; want applied", applied, err)
	}
}
