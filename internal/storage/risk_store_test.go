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
