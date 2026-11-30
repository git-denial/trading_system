package main

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/shopspring/decimal"

	"trading-system/internal/storage"
	"trading-system/pkg/events"
)

// The checks must catch exactly the failure modes the transactional-inbox
// migration exists to prevent. These tests seed real databases through the
// real stores (no broker needed) and verify each invariant fires.

var maxPos = decimal.RequireFromString("0.2")

func mkFill(execID, side, qty, px string) events.OrderFilled {
	return events.OrderFilled{
		OrderID:     "order-" + execID,
		ExecutionID: execID,
		Symbol:      "BTCUSDT",
		Side:        side,
		Quantity:    decimal.RequireFromString(qty),
		Price:       decimal.RequireFromString(px),
		Time:        time.Now().UnixMilli(),
	}
}

func openStores(t *testing.T, posPath, riskPath string) (*storage.PositionStore, *storage.RiskStore) {
	t.Helper()
	posDB, err := storage.OpenDB(posPath)
	if err != nil {
		t.Fatalf("open position db: %v", err)
	}
	t.Cleanup(func() { posDB.Close() })
	ps, err := storage.NewPositionStore(posDB)
	if err != nil {
		t.Fatalf("migrate position store: %v", err)
	}

	riskDB, err := storage.OpenDB(riskPath)
	if err != nil {
		t.Fatalf("open risk db: %v", err)
	}
	t.Cleanup(func() { riskDB.Close() })
	rs, err := storage.NewRiskStore(riskDB)
	if err != nil {
		t.Fatalf("migrate risk store: %v", err)
	}
	return ps, rs
}

func applyBoth(t *testing.T, ps *storage.PositionStore, rs *storage.RiskStore, fill events.OrderFilled) {
	t.Helper()
	if _, err := ps.ApplyFillTx(context.Background(), fill); err != nil {
		t.Fatalf("position apply %s: %v", fill.ExecutionID, err)
	}
	if _, err := rs.ApplyFill(context.Background(), fill); err != nil {
		t.Fatalf("risk apply %s: %v", fill.ExecutionID, err)
	}
}

func find(t *testing.T, checks []CheckResult, name string) CheckResult {
	t.Helper()
	for _, c := range checks {
		if c.Name == name {
			return c
		}
	}
	t.Fatalf("check %q not found in %+v", name, checks)
	return CheckResult{}
}

func TestChecksPassOnConsistentState(t *testing.T) {
	dir := t.TempDir()
	ps, rs := openStores(t, filepath.Join(dir, "position.db"), filepath.Join(dir, "risk.db"))

	applyBoth(t, ps, rs, mkFill("exec-1", "BUY", "0.05", "65000"))
	applyBoth(t, ps, rs, mkFill("exec-2", "BUY", "0.05", "65100"))
	applyBoth(t, ps, rs, mkFill("exec-3", "SELL", "0.03", "65200"))

	checks := runDBChecks(filepath.Join(dir, "position.db"), filepath.Join(dir, "risk.db"), maxPos)
	for _, c := range checks {
		if c.Status == Fail {
			t.Errorf("%s: unexpected FAIL: %s", c.Name, c.Detail)
		}
	}
	if c := find(t, checks, "fill coverage"); c.Status != Pass {
		t.Errorf("fill coverage = %s, want PASS", c.Status)
	}
	if c := find(t, checks, "settled positions"); c.Status != Pass {
		t.Errorf("settled positions = %s, want PASS", c.Status)
	}
}

func TestChecksDetectFillCoverageDivergence(t *testing.T) {
	dir := t.TempDir()
	ps, rs := openStores(t, filepath.Join(dir, "position.db"), filepath.Join(dir, "risk.db"))

	// Both see exec-1; only position sees exec-2 (the "message reached one
	// consumer" failure mode the reconciler also exists to catch).
	applyBoth(t, ps, rs, mkFill("exec-1", "BUY", "0.05", "65000"))
	if _, err := ps.ApplyFillTx(context.Background(), mkFill("exec-2", "BUY", "0.05", "65000")); err != nil {
		t.Fatalf("position apply: %v", err)
	}

	checks := runDBChecks(filepath.Join(dir, "position.db"), filepath.Join(dir, "risk.db"), maxPos)
	if c := find(t, checks, "fill coverage"); c.Status != Fail {
		t.Errorf("fill coverage = %s (%s), want FAIL — divergence must be detected", c.Status, c.Detail)
	}
	if c := find(t, checks, "settled positions"); c.Status != Fail {
		t.Errorf("settled positions = %s (%s), want FAIL — 0.10 vs 0.05 must be detected", c.Status, c.Detail)
	}
}

func TestChecksDetectDoubleApply(t *testing.T) {
	dir := t.TempDir()
	ps, rs := openStores(t, filepath.Join(dir, "position.db"), filepath.Join(dir, "risk.db"))

	// The exact bug the inbox prevents: position applies the same fill
	// twice (simulated by applying two distinct execution ids with the
	// same economic content), risk applies it once.
	applyBoth(t, ps, rs, mkFill("exec-1", "BUY", "0.05", "65000"))
	if _, err := ps.ApplyFillTx(context.Background(), mkFill("exec-1b", "BUY", "0.05", "65000")); err != nil {
		t.Fatalf("position apply: %v", err)
	}

	checks := runDBChecks(filepath.Join(dir, "position.db"), filepath.Join(dir, "risk.db"), maxPos)
	if c := find(t, checks, "settled positions"); c.Status != Fail {
		t.Errorf("settled positions = %s (%s), want FAIL — double application must diverge the views", c.Status, c.Detail)
	}
}

func TestChecksDetectLimitBreach(t *testing.T) {
	dir := t.TempDir()
	ps, rs := openStores(t, filepath.Join(dir, "position.db"), filepath.Join(dir, "risk.db"))

	// 30 buys of 0.01 = 0.30 > 0.2 limit. ApplyFill settles whatever it is
	// told (the limit is enforced upstream in ApproveAndReserve), so this
	// simulates an engine that approved too much.
	for i := 0; i < 30; i++ {
		applyBoth(t, ps, rs, mkFill(uuid.NewString(), "BUY", "0.01", "65000"))
	}

	checks := runDBChecks(filepath.Join(dir, "position.db"), filepath.Join(dir, "risk.db"), maxPos)
	if c := find(t, checks, "position limit"); c.Status != Fail {
		t.Errorf("position limit = %s (%s), want FAIL — 0.30 must breach 0.2", c.Status, c.Detail)
	}
	// The two views still agree with each other — that check must stay green.
	if c := find(t, checks, "settled positions"); c.Status != Pass {
		t.Errorf("settled positions = %s (%s), want PASS — breach is a limit bug, not divergence", c.Status, c.Detail)
	}
}

func TestChecksDetectStuckReservation(t *testing.T) {
	dir := t.TempDir()
	posPath, riskPath := filepath.Join(dir, "position.db"), filepath.Join(dir, "risk.db")
	_, rs := openStores(t, posPath, riskPath)

	intent := events.OrderIntent{ID: uuid.NewString(), Symbol: "BTCUSDT", Side: "BUY",
		Quantity: decimal.RequireFromString("0.01"), Price: decimal.RequireFromString("65000"), Time: 1}
	order := events.OrderCreated{OrderID: uuid.NewString(), Symbol: "BTCUSDT", Side: "BUY",
		Quantity: decimal.RequireFromString("0.01"), Price: decimal.RequireFromString("65000"), Time: 1}

	// Approved and reserved, never submitted: the reserved-row check must fail.
	if _, _, err := rs.ApproveAndReserve(context.Background(), intent, order, maxPos); err != nil {
		t.Fatalf("approve: %v", err)
	}
	checks := runDBChecks(posPath, riskPath, maxPos)
	if c := find(t, checks, "reservations drained"); c.Status != Fail {
		t.Errorf("reservations drained = %s (%s), want FAIL — RESERVED residue must be flagged", c.Status, c.Detail)
	}

	// Once submitted, the RESERVED check passes — but a SUBMITTED order
	// that never settled is a lost fill: killed orders requeue (never
	// Acked) and refill after restart, so with the queues drained such a
	// row can only mean the fill was lost, dropped or mis-keyed.
	if _, err := rs.MarkSubmitted(context.Background(), order.OrderID); err != nil {
		t.Fatalf("mark submitted: %v", err)
	}
	checks = runDBChecks(posPath, riskPath, maxPos)
	if c := find(t, checks, "reservations drained"); c.Status != Pass {
		t.Errorf("reservations drained = %s (%s), want PASS after submit", c.Status, c.Detail)
	}
	if c := find(t, checks, "submitted residue"); c.Status != Fail {
		t.Errorf("submitted residue = %s (%s), want FAIL — a never-settled SUBMITTED order is a lost fill", c.Status, c.Detail)
	}
}

// TestReleasedCountSeesDeadLetterReleases pins the helper the
// long-outage scenario uses as its vacuous-pass guard: releases land
// in the audit table exactly once, duplicates do not double-count.
func TestReleasedCountSeesDeadLetterReleases(t *testing.T) {
	dir := t.TempDir()
	posPath, riskPath := filepath.Join(dir, "position.db"), filepath.Join(dir, "risk.db")
	_, rs := openStores(t, posPath, riskPath)

	n, err := releasedCount(riskPath)
	if err != nil || n != 0 {
		t.Fatalf("releasedCount on a fresh store = %d, %v; want 0", n, err)
	}

	intent := events.OrderIntent{ID: uuid.NewString(), Symbol: "BTCUSDT", Side: "BUY",
		Quantity: decimal.RequireFromString("0.01"), Price: decimal.RequireFromString("65000"), Time: 1}
	order := events.OrderCreated{OrderID: uuid.NewString(), Symbol: "BTCUSDT", Side: "BUY",
		Quantity: decimal.RequireFromString("0.01"), Price: decimal.RequireFromString("65000"), Time: 1}
	if _, _, err := rs.ApproveAndReserve(context.Background(), intent, order, maxPos); err != nil {
		t.Fatalf("approve: %v", err)
	}

	released, err := rs.ReleaseReservation(context.Background(), order.OrderID)
	if err != nil || !released {
		t.Fatalf("release = %v, %v; want released", released, err)
	}
	// Redelivered dead-letter: no-op, no second marker.
	if released, err := rs.ReleaseReservation(context.Background(), order.OrderID); err != nil || released {
		t.Fatalf("duplicate release = %v, %v; want no-op", released, err)
	}

	n, err = releasedCount(riskPath)
	if err != nil || n != 1 {
		t.Fatalf("releasedCount after one release = %d, %v; want 1", n, err)
	}
}

func TestSnapshotSummaryStable(t *testing.T) {
	dir := t.TempDir()
	ps, rs := openStores(t, filepath.Join(dir, "position.db"), filepath.Join(dir, "risk.db"))
	applyBoth(t, ps, rs, mkFill("exec-1", "BUY", "0.05", "65000"))

	a, err := readSnapshot(filepath.Join(dir, "position.db"), filepath.Join(dir, "risk.db"))
	if err != nil {
		t.Fatalf("snapshot: %v", err)
	}
	b, err := readSnapshot(filepath.Join(dir, "position.db"), filepath.Join(dir, "risk.db"))
	if err != nil {
		t.Fatalf("snapshot: %v", err)
	}
	if a.Summary() != b.Summary() {
		t.Errorf("summary not stable across reads: %q vs %q", a.Summary(), b.Summary())
	}
	if a.FillsPos != 1 || a.FillsRisk != 1 {
		t.Errorf("fills = %d/%d, want 1/1", a.FillsPos, a.FillsRisk)
	}
}
