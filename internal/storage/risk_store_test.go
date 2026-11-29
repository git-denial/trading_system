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

	// 1. First evaluation of i1 approves and reserves.
	decision, _, err := store.ApproveAndReserve(ctx, testIntent("i1", "BUY", "0.1", "65000"), testOrder("ord-1", "BUY", "0.1", "65000"), max)
	if err != nil || decision != DecisionApproved {
		t.Fatalf("first evaluation = %v, %v; want APPROVED", decision, err)
	}

	// 2. Re-evaluating the same intent replays the stored order — even if
	//    the caller minted a different OrderID this time (crash scenario:
	//    committed, never published, redelivered).
	decision, stored, err := store.ApproveAndReserve(ctx, testIntent("i1", "BUY", "0.1", "65000"), testOrder("ord-CHANGED", "BUY", "0.1", "65000"), max)
	if err != nil || decision != DecisionDuplicate {
		t.Fatalf("re-evaluation = %v, %v; want DUPLICATE", decision, err)
	}
	if stored == nil || stored.OrderID != "ord-1" {
		t.Fatalf("stored order = %+v, want ord-1", stored)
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

func TestReapStale(t *testing.T) {
	ctx := context.Background()
	store := openTestRiskStore(t)

	// Seed one stale RESERVED reservation (updated a minute ago) and one
	// fresh one that must survive.
	stale := time.Now().Add(-time.Minute).UnixMilli()
	fresh := time.Now().UnixMilli()
	for _, seed := range []struct {
		id string
		ts int64
	}{
		{"stale-1", stale},
		{"fresh-1", fresh},
	} {
		if _, err := store.db.Exec(`
                        INSERT INTO in_flight_orders
                                (order_id, symbol, side, quantity, status, created_at, updated_at)
                        VALUES (?, 'BTCUSDT', 'BUY', '0.1', 'RESERVED', ?, ?)`,
			seed.id, seed.ts, seed.ts,
		); err != nil {
			t.Fatalf("seed %s: %v", seed.id, err)
		}
	}

	n, err := store.ReapStale(ctx, 30*time.Second, 5*time.Minute)
	if err != nil {
		t.Fatalf("reap: %v", err)
	}
	if n != 1 {
		t.Fatalf("reaped %d, want 1", n)
	}

	var count int
	if err := store.db.QueryRow(`SELECT COUNT(*) FROM in_flight_orders`).Scan(&count); err != nil {
		t.Fatalf("count: %v", err)
	}
	if count != 1 {
		t.Fatalf("remaining reservations = %d, want 1 (the fresh one)", count)
	}
}

// TestOpposingInFlightDoesNotNetCapacity pins the worst-case projection:
// an in-flight order on the OPPOSING side must not open capacity for a
// new order. Fills are not atomic — any subset of the in-flight book can
// land — so netting opposing orders against each other lets a candidate
// through that breaches the limit whenever the opposing order does not
// fill (execution down, reap window, partial backlog).
func TestOpposingInFlightDoesNotNetCapacity(t *testing.T) {
	ctx := context.Background()
	store := openTestRiskStore(t)
	max := decimal.RequireFromString("0.2")

	// 1. Build a settled long at the limit: BUY 0.2 approved and filled.
	if d, _, err := store.ApproveAndReserve(ctx, testIntent("n1", "BUY", "0.2", "65000"), testOrder("ord-n1", "BUY", "0.2", "65000"), max); err != nil || d != DecisionApproved {
		t.Fatalf("open at limit = %v, %v; want APPROVED", d, err)
	}
	if applied, err := store.ApplyFill(ctx, testExecFill("ord-n1", "x-n1", "BUY", "0.2", "65000")); err != nil || !applied {
		t.Fatalf("settle open = %v, %v; want applied", applied, err)
	}

	// 2. SELL 0.15 approved and left in flight (not yet filled).
	if d, _, err := store.ApproveAndReserve(ctx, testIntent("n2", "SELL", "0.15", "66000"), testOrder("ord-n2", "SELL", "0.15", "66000"), max); err != nil || d != DecisionApproved {
		t.Fatalf("reduce sell = %v, %v; want APPROVED", d, err)
	}

	// 3. BUY 0.15 while the SELL is still in flight: signed netting
	//    computed 0.2 - 0.15 + 0.15 = 0.2 and approved, but if only the
	//    BUY fills the book settles at 0.35 > 0.2. Must be REJECTED.
	if d, _, err := store.ApproveAndReserve(ctx, testIntent("n3", "BUY", "0.15", "65000"), testOrder("ord-n3", "BUY", "0.15", "65000"), max); err != nil || d != DecisionRejected {
		t.Fatalf("buy against in-flight sell = %v, %v; want REJECTED (opposing in-flight must not net capacity)", d, err)
	}

	// 4. Mirror: a BUY in flight must not open short capacity either.
	//    Settle the SELL (book 0.05), approve BUY 0.05 (in flight), then
	//    SELL 0.3: signed netting said 0.05 + 0.05 - 0.3 = -0.2 (approve)
	//    but only-the-SELL-fills settles at -0.25 < -0.2. Must be REJECTED.
	if applied, err := store.ApplyFill(ctx, testExecFill("ord-n2", "x-n2", "SELL", "0.15", "66000")); err != nil || !applied {
		t.Fatalf("settle sell = %v, %v; want applied", applied, err)
	}
	if d, _, err := store.ApproveAndReserve(ctx, testIntent("n4", "BUY", "0.05", "65000"), testOrder("ord-n4", "BUY", "0.05", "65000"), max); err != nil || d != DecisionApproved {
		t.Fatalf("buy after sell settled = %v, %v; want APPROVED", d, err)
	}
	if d, _, err := store.ApproveAndReserve(ctx, testIntent("n5", "SELL", "0.3", "66000"), testOrder("ord-n5", "SELL", "0.3", "66000"), max); err != nil || d != DecisionRejected {
		t.Fatalf("sell against in-flight buy = %v, %v; want REJECTED (opposing in-flight must not net capacity)", d, err)
	}

	// 5. No permanent lockout: once the in-flight BUY settles (book 0.1),
	//    the same SELL 0.3 projects exactly -0.2 — at the limit, approved.
	if applied, err := store.ApplyFill(ctx, testExecFill("ord-n4", "x-n4", "BUY", "0.05", "65000")); err != nil || !applied {
		t.Fatalf("settle buy = %v, %v; want applied", applied, err)
	}
	if d, _, err := store.ApproveAndReserve(ctx, testIntent("n6", "SELL", "0.3", "66000"), testOrder("ord-n6", "SELL", "0.3", "66000"), max); err != nil || d != DecisionApproved {
		t.Fatalf("sell after in-flight settled = %v, %v; want APPROVED (settled 0.1, projects -0.2 exactly at limit)", d, err)
	}
}

// TestOverLimitLongTradesBackInside pins the DIRECTIONAL bound. A book can
// end up beyond the limit through no new approval: the reap race settles
// fills whose reservations were deleted (ApplyFill has no live row to
// release). Once |settled| exceeds the limit by more than one clip, an
// Abs() bound rejects EVERY fixed-size 0.01 clip in both directions
// (reduce: |0.21| > 0.2; add: |0.23| > 0.2) and the symbol is locked out
// forever, because the strategy only ever sends 0.01. The directional
// bound still refuses to WORSEN either side, but always accepts clips
// that trade the book back toward the limit.
func TestOverLimitLongTradesBackInside(t *testing.T) {
	ctx := context.Background()
	store := openTestRiskStore(t)
	max := decimal.RequireFromString("0.2")

	// 1. Seed an over-limit long the way it actually happens: fills that
	//    settle after their reservation was reaped — ApplyFill settles
	//    with no live reservation. 0.12 + 0.10 = +0.22 vs limit 0.2.
	for i, seed := range []struct{ orderID, execID, qty string }{
		{"ord-r1", "x-r1", "0.12"},
		{"ord-r2", "x-r2", "0.10"},
	} {
		if applied, err := store.ApplyFill(ctx, testExecFill(seed.orderID, seed.execID, "BUY", seed.qty, "65000")); err != nil || !applied {
			t.Fatalf("seed reap-raced fill %d = %v, %v; want applied", i+1, applied, err)
		}
	}

	// 2. Reducing SELL 0.01 (the strategy's only clip size): projected
	//    +0.21 — an Abs() bound rejects it; directional approves.
	if d, _, err := store.ApproveAndReserve(ctx, testIntent("t1", "SELL", "0.01", "66000"), testOrder("ord-t1", "SELL", "0.01", "66000"), max); err != nil || d != DecisionApproved {
		t.Fatalf("reduce from over-limit long = %v, %v; want APPROVED (book must be able to trade back inside)", d, err)
	}
	if applied, err := store.ApplyFill(ctx, testExecFill("ord-t1", "x-t1", "SELL", "0.01", "66000")); err != nil || !applied {
		t.Fatalf("settle reduce = %v, %v; want applied", applied, err)
	}

	// 3. Worsening BUY 0.01 from +0.21 must STILL be rejected (+0.22).
	if d, _, err := store.ApproveAndReserve(ctx, testIntent("t2", "BUY", "0.01", "65000"), testOrder("ord-t2", "BUY", "0.01", "65000"), max); err != nil || d != DecisionRejected {
		t.Fatalf("worsen over-limit long = %v, %v; want REJECTED", d, err)
	}

	// 4. Second reducing clip lands exactly at the limit: 0.21 -> 0.20.
	if d, _, err := store.ApproveAndReserve(ctx, testIntent("t3", "SELL", "0.01", "66000"), testOrder("ord-t3", "SELL", "0.01", "66000"), max); err != nil || d != DecisionApproved {
		t.Fatalf("second reduce = %v, %v; want APPROVED", d, err)
	}
	if applied, err := store.ApplyFill(ctx, testExecFill("ord-t3", "x-t3", "SELL", "0.01", "66000")); err != nil || !applied {
		t.Fatalf("settle second reduce = %v, %v; want applied", applied, err)
	}

	// 5. At the limit the normal rules apply again: BUY past it rejected...
	if d, _, err := store.ApproveAndReserve(ctx, testIntent("t4", "BUY", "0.01", "65000"), testOrder("ord-t4", "BUY", "0.01", "65000"), max); err != nil || d != DecisionRejected {
		t.Fatalf("buy past the limit = %v, %v; want REJECTED", d, err)
	}
	//    ...SELL inside approved...
	if d, _, err := store.ApproveAndReserve(ctx, testIntent("t5", "SELL", "0.01", "66000"), testOrder("ord-t5", "SELL", "0.01", "66000"), max); err != nil || d != DecisionApproved {
		t.Fatalf("sell inside the limit = %v, %v; want APPROVED", d, err)
	}
	if applied, err := store.ApplyFill(ctx, testExecFill("ord-t5", "x-t5", "SELL", "0.01", "66000")); err != nil || !applied {
		t.Fatalf("settle inside = %v, %v; want applied", applied, err)
	}
	//    ...and a BUY up to exactly the limit approved (0.19 -> 0.20).
	if d, _, err := store.ApproveAndReserve(ctx, testIntent("t6", "BUY", "0.01", "65000"), testOrder("ord-t6", "BUY", "0.01", "65000"), max); err != nil || d != DecisionApproved {
		t.Fatalf("buy up to the limit = %v, %v; want APPROVED (at, not past)", d, err)
	}
}

// TestOverLimitShortAcceptsCoverClips is the mirror: an over-limit SHORT
// book must accept BUY cover clips while refusing SELLs that deepen it.
func TestOverLimitShortAcceptsCoverClips(t *testing.T) {
	ctx := context.Background()
	store := openTestRiskStore(t)
	max := decimal.RequireFromString("0.2")

	// 1. Over-limit short via a reap-raced SELL fill: -0.22 vs -0.2.
	if applied, err := store.ApplyFill(ctx, testExecFill("ord-m1", "x-m1", "SELL", "0.22", "66000")); err != nil || !applied {
		t.Fatalf("seed reap-raced short = %v, %v; want applied", applied, err)
	}

	// 2. Deepening SELL 0.01 (-0.23) rejected in both bounds — unchanged.
	if d, _, err := store.ApproveAndReserve(ctx, testIntent("m2", "SELL", "0.01", "66000"), testOrder("ord-m2", "SELL", "0.01", "66000"), max); err != nil || d != DecisionRejected {
		t.Fatalf("deepen over-limit short = %v, %v; want REJECTED", d, err)
	}

	// 3. Covering BUY 0.01: projected -0.21 — Abs() rejects (lockout),
	//    directional approves.
	if d, _, err := store.ApproveAndReserve(ctx, testIntent("m3", "BUY", "0.01", "65000"), testOrder("ord-m3", "BUY", "0.01", "65000"), max); err != nil || d != DecisionApproved {
		t.Fatalf("cover over-limit short = %v, %v; want APPROVED (book must be able to trade back inside)", d, err)
	}
	if applied, err := store.ApplyFill(ctx, testExecFill("ord-m3", "x-m3", "BUY", "0.01", "65000")); err != nil || !applied {
		t.Fatalf("settle cover = %v, %v; want applied", applied, err)
	}

	// 4. Second cover lands exactly at the short limit: -0.21 -> -0.20.
	if d, _, err := store.ApproveAndReserve(ctx, testIntent("m4", "BUY", "0.01", "65000"), testOrder("ord-m4", "BUY", "0.01", "65000"), max); err != nil || d != DecisionApproved {
		t.Fatalf("second cover = %v, %v; want APPROVED", d, err)
	}
	if applied, err := store.ApplyFill(ctx, testExecFill("ord-m4", "x-m4", "BUY", "0.01", "65000")); err != nil || !applied {
		t.Fatalf("settle second cover = %v, %v; want applied", applied, err)
	}

	// 5. At the short limit: SELL past it rejected, BUY inside approved.
	if d, _, err := store.ApproveAndReserve(ctx, testIntent("m5", "SELL", "0.01", "66000"), testOrder("ord-m5", "SELL", "0.01", "66000"), max); err != nil || d != DecisionRejected {
		t.Fatalf("sell past the short limit = %v, %v; want REJECTED", d, err)
	}
	if d, _, err := store.ApproveAndReserve(ctx, testIntent("m6", "BUY", "0.01", "65000"), testOrder("ord-m6", "BUY", "0.01", "65000"), max); err != nil || d != DecisionApproved {
		t.Fatalf("buy inside from the short limit = %v, %v; want APPROVED", d, err)
	}
}

// TestApproveRejectsUnknownSide pins the defense-in-depth guard: the side
// is validated at ingress (events.ValidateOrder — exactly "BUY"/"SELL"),
// so this is only reachable by calling the store directly, but the guard
// keeps the projection's sign handling and the directional bound from
// ever disagreeing on an unexpected side, and refuses to persist anything.
func TestApproveRejectsUnknownSide(t *testing.T) {
	ctx := context.Background()
	store := openTestRiskStore(t)
	max := decimal.RequireFromString("0.2")

	if _, _, err := store.ApproveAndReserve(ctx, testIntent("h1", "HOLD", "0.01", "65000"), testOrder("ord-h1", "HOLD", "0.01", "65000"), max); err == nil {
		t.Fatalf("unknown side: want error, got nil")
	}

	for _, table := range []string{"in_flight_orders", "intents_inbox"} {
		var n int
		if err := store.db.QueryRow(`SELECT COUNT(*) FROM ` + table).Scan(&n); err != nil {
			t.Fatalf("count %s: %v", table, err)
		}
		if n != 0 {
			t.Fatalf("%s has %d row(s) after refused intent; want 0", table, n)
		}
	}
}
