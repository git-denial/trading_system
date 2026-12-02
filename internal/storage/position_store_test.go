package storage

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/shopspring/decimal"

	"trading-system/pkg/events"
	"trading-system/pkg/position"
)

func openTestPositionStore(t *testing.T) *PositionStore {
	t.Helper()
	db, err := OpenDB(filepath.Join(t.TempDir(), "position.db"))
	if err != nil {
		t.Fatalf("OpenDB: %v", err)
	}
	t.Cleanup(func() { db.Close() })
	store, err := NewPositionStore(db)
	if err != nil {
		t.Fatalf("NewPositionStore: %v", err)
	}
	return store
}

func testFill(execID, side, qty, price string) events.OrderFilled {
	return events.OrderFilled{
		OrderID:     "order-" + execID,
		ExecutionID: execID,
		Symbol:      "BTCUSDT",
		Side:        side,
		Quantity:    decimal.RequireFromString(qty),
		Price:       decimal.RequireFromString(price),
	}
}

func TestApplyFillTxAppliesOnce(t *testing.T) {
	ctx := context.Background()
	store := openTestPositionStore(t)

	res, err := store.ApplyFillTx(ctx, testFill("e1", "BUY", "0.1", "65000"))
	if err != nil {
		t.Fatalf("apply: %v", err)
	}
	if !res.Applied {
		t.Fatal("first apply: Applied = false, want true")
	}
	if res.Snapshot.Quantity.Cmp(decimal.RequireFromString("0.1")) != 0 {
		t.Fatalf("quantity = %s, want 0.1", res.Snapshot.Quantity)
	}

	// Same execution ID with a different payload: must NOT be applied again.
	res, err = store.ApplyFillTx(ctx, testFill("e1", "BUY", "5", "1000"))
	if err != nil {
		t.Fatalf("re-apply: %v", err)
	}
	if res.Applied {
		t.Fatal("duplicate apply: Applied = true, want false")
	}
	if res.Snapshot.Quantity.Cmp(decimal.RequireFromString("0.1")) != 0 {
		t.Fatalf("quantity after duplicate = %s, want 0.1", res.Snapshot.Quantity)
	}
	if res.Snapshot.Average.Cmp(decimal.RequireFromString("65000")) != 0 {
		t.Fatalf("average after duplicate = %s, want 65000", res.Snapshot.Average)
	}

	// A different execution ID does apply.
	res, err = store.ApplyFillTx(ctx, testFill("e2", "SELL", "0.05", "66000"))
	if err != nil {
		t.Fatalf("apply e2: %v", err)
	}
	if !res.Applied {
		t.Fatal("e2: Applied = false, want true")
	}
	if res.Snapshot.Quantity.Cmp(decimal.RequireFromString("0.05")) != 0 {
		t.Fatalf("quantity = %s, want 0.05", res.Snapshot.Quantity)
	}
	// Partial close of a long bought at 65000, sold at 66000:
	// 0.05 * (66000 - 65000) = 50, average unchanged.
	if res.FillPnL.Cmp(decimal.RequireFromString("50")) != 0 {
		t.Fatalf("fill pnl = %s, want 50", res.FillPnL)
	}
	if res.Snapshot.Average.Cmp(decimal.RequireFromString("65000")) != 0 {
		t.Fatalf("average = %s, want 65000 (unchanged on partial close)", res.Snapshot.Average)
	}
}

func TestPositionStoreLoadAllRoundTrips(t *testing.T) {
	ctx := context.Background()
	store := openTestPositionStore(t)

	if _, err := store.ApplyFillTx(ctx, testFill("e1", "BUY", "0.1", "65000")); err != nil {
		t.Fatalf("apply: %v", err)
	}
	all, err := store.LoadAll(ctx)
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	got, ok := all["BTCUSDT"]
	if !ok {
		t.Fatal("BTCUSDT missing after apply")
	}
	want := position.Position{
		Quantity:    decimal.RequireFromString("0.1"),
		Average:     decimal.RequireFromString("65000"),
		RealizedPnL: decimal.Zero,
	}
	if got.Quantity.Cmp(want.Quantity) != 0 ||
		got.Average.Cmp(want.Average) != 0 ||
		got.RealizedPnL.Cmp(want.RealizedPnL) != 0 {
		t.Fatalf("round trip = %+v, want %+v", got, want)
	}
}

func TestOpenReadOnlyIsReadOnly(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "pos.db")

	rw, err := OpenDB(path)
	if err != nil {
		t.Fatalf("OpenDB: %v", err)
	}
	if _, err := rw.Exec(`CREATE TABLE IF NOT EXISTS t(x)`); err != nil {
		t.Fatalf("create table: %v", err)
	}
	rw.Close() // clean close checkpoints the WAL

	ro, err := OpenReadOnly(path)
	if err != nil {
		t.Fatalf("OpenReadOnly: %v", err)
	}
	defer ro.Close()

	var n int
	if err := ro.QueryRow(`SELECT COUNT(*) FROM t`).Scan(&n); err != nil {
		t.Fatalf("read on read-only connection: %v", err)
	}
	if _, err := ro.Exec(`INSERT INTO t(x) VALUES (1)`); err == nil {
		t.Fatal("write on read-only connection unexpectedly succeeded")
	}
}
