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

// TestReleasedCountsSeeDeadLetterReleases pins the helpers the
// long-outage scenario uses as its vacuous-pass guard: releases land
// in the audit table exactly once, duplicates do not double-count,
// and the two release paths are told apart by their reasons.
func TestReleasedCountsSeeDeadLetterReleases(t *testing.T) {
	dir := t.TempDir()
	posPath, riskPath := filepath.Join(dir, "position.db"), filepath.Join(dir, "risk.db")
	_, rs := openStores(t, posPath, riskPath)

	expired, deferred, err := releasedReasonCounts(riskPath)
	if err != nil || expired != 0 || deferred != 0 {
		t.Fatalf("releasedReasonCounts on a fresh store = %d/%d, %v; want 0/0", expired, deferred, err)
	}

	intent := events.OrderIntent{ID: uuid.NewString(), Symbol: "BTCUSDT", Side: "BUY",
		Quantity: decimal.RequireFromString("0.01"), Price: decimal.RequireFromString("65000"), Time: 1}
	order := events.OrderCreated{OrderID: uuid.NewString(), Symbol: "BTCUSDT", Side: "BUY",
		Quantity: decimal.RequireFromString("0.01"), Price: decimal.RequireFromString("65000"), Time: 1}
	if _, _, err := rs.ApproveAndReserve(context.Background(), intent, order, maxPos); err != nil {
		t.Fatalf("approve: %v", err)
	}

	outcome, err := rs.ReleaseReservation(context.Background(), order.OrderID, 1)
	if err != nil || outcome != storage.ReleaseReleased {
		t.Fatalf("release = %v, %v; want released", outcome, err)
	}
	// Redelivered dead-letter: no-op, no second marker.
	if outcome, err := rs.ReleaseReservation(context.Background(), order.OrderID, 1); err != nil || outcome != storage.ReleaseNoMatch {
		t.Fatalf("duplicate release = %v, %v; want no-op", outcome, err)
	}

	expired, deferred, err = releasedReasonCounts(riskPath)
	if err != nil || expired != 1 || deferred != 0 {
		t.Fatalf("releasedReasonCounts after one release = %d/%d, %v; want 1/0", expired, deferred, err)
	}
}

// TestReleasedReasonCountsSplitByPath pins the split the
// stuck-submitted scenario relies on: an immediate dead-letter release
// of a still-RESERVED order records "expired", while the deferred
// release of a stuck SUBMITTED order records "expired-submitted" —
// only the latter proves the audit's stuck-SUBMITTED edge actually
// recovered. The per-order helpers must report exactly that.
func TestReleasedReasonCountsSplitByPath(t *testing.T) {
	dir := t.TempDir()
	posPath, riskPath := filepath.Join(dir, "position.db"), filepath.Join(dir, "risk.db")
	_, rs := openStores(t, posPath, riskPath)
	ctx := context.Background()

	mk := func(suffix string) (events.OrderIntent, events.OrderCreated) {
		id := uuid.NewString()
		return events.OrderIntent{ID: id, Symbol: "BTCUSDT", Side: "BUY",
				Quantity: decimal.RequireFromString("0.01"), Price: decimal.RequireFromString("65000"), Time: 1},
			events.OrderCreated{OrderID: "order-" + suffix, Symbol: "BTCUSDT", Side: "BUY",
				Quantity: decimal.RequireFromString("0.01"), Price: decimal.RequireFromString("65000"), Time: 1}
	}

	// Path 1: plain TTL dead-letter of a RESERVED order.
	intentA, orderA := mk("a")
	if _, _, err := rs.ApproveAndReserve(ctx, intentA, orderA, maxPos); err != nil {
		t.Fatalf("approve a: %v", err)
	}
	if outcome, err := rs.ReleaseReservation(ctx, orderA.OrderID, 1); err != nil || outcome != storage.ReleaseReleased {
		t.Fatalf("release a = %v, %v; want released", outcome, err)
	}

	// Path 2: the stuck-SUBMITTED edge — the refusal parks, the deferred
	// release retires it after the grace.
	intentB, orderB := mk("b")
	if _, _, err := rs.ApproveAndReserve(ctx, intentB, orderB, maxPos); err != nil {
		t.Fatalf("approve b: %v", err)
	}
	if found, err := rs.MarkSubmitted(ctx, orderB.OrderID); err != nil || !found {
		t.Fatalf("mark submitted b = %v, %v; want found", found, err)
	}
	if outcome, err := rs.ReleaseReservation(ctx, orderB.OrderID, 1); err != nil || outcome != storage.ReleaseSubmitted {
		t.Fatalf("release of SUBMITTED b = %v, %v; want SUBMITTED refusal", outcome, err)
	}
	if err := rs.DeferSubmittedRelease(ctx, orderB.OrderID, 1, time.Now().Add(-time.Second)); err != nil {
		t.Fatalf("park b: %v", err)
	}
	if outcome, err := rs.ReleaseSubmittedReservation(ctx, orderB.OrderID, 1); err != nil || outcome != storage.ReleaseReleased {
		t.Fatalf("deferred release b = %v, %v; want released", outcome, err)
	}

	expired, deferred, err := releasedReasonCounts(riskPath)
	if err != nil || expired != 1 || deferred != 1 {
		t.Fatalf("releasedReasonCounts = %d/%d, %v; want 1/1 (one per path)", expired, deferred, err)
	}

	// Per-order views: both rows gone, both markers under their own reason.
	for _, tc := range []struct {
		orderID, reason string
	}{
		{orderA.OrderID, storage.ReleaseReasonExpired},
		{orderB.OrderID, storage.ReleaseReasonExpiredSubmitted},
	} {
		if status, found, err := reservationStatus(riskPath, tc.orderID); err != nil || found {
			t.Fatalf("reservationStatus(%s) = %q, %v, %v; want not found", tc.orderID, status, found, err)
		}
		if reason, found, err := releaseReason(riskPath, tc.orderID); err != nil || !found || reason != tc.reason {
			t.Fatalf("releaseReason(%s) = %q, %v, %v; want %q", tc.orderID, reason, found, err, tc.reason)
		}
	}

	// An order that never existed: not found, not an error.
	if status, found, err := reservationStatus(riskPath, "order-never"); err != nil || found || status != "" {
		t.Fatalf("reservationStatus(unknown) = %q, %v, %v; want not found", status, found, err)
	}
	if reason, found, err := releaseReason(riskPath, "order-never"); err != nil || found || reason != "" {
		t.Fatalf("releaseReason(unknown) = %q, %v, %v; want not found", reason, found, err)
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

// TestPickStuckSide pins the injection's side choice against risk's own
// directional bound: the picked side is the one a fresh 0.01 clip still
// fits on, preferring the wider margin — the side concurrent strategy
// traffic cannot wedge shut between the read and risk's evaluation —
// while ties (a fresh book is always one) go to SELL, exactly what the
// old settled-only pick chose there. ok=false is the both-sides-pinned
// corner the injection drains dead-letter releases to escape.
func TestPickStuckSide(t *testing.T) {
	clip := decimal.RequireFromString("0.01")
	cases := []struct {
		name                   string
		settled, buyIn, sellIn string
		want                   string
		wantOK                 bool
	}{
		{"fresh book ties to SELL", "0", "0", "0", "SELL", true},
		{"short book reduces via BUY", "-0.05", "0", "0", "BUY", true},
		{"long book reduces via SELL", "0.05", "0", "0", "SELL", true},
		{"sell side pinned opens BUY", "0", "0", "0.2", "BUY", true},
		{"buy side pinned opens SELL", "0", "0.2", "0", "SELL", true},
		{"one clip under the limit prefers the wide-margin side", "0", "0", "0.19", "BUY", true},
		{"both sides pinned picks nothing", "0", "0.2", "0.2", "", false},
		{"both sides one clip under ties to SELL", "0", "0.19", "0.19", "SELL", true},
	}
	for _, tc := range cases {
		side, ok := pickStuckSide(
			decimal.RequireFromString(tc.settled),
			decimal.RequireFromString(tc.buyIn),
			decimal.RequireFromString(tc.sellIn),
			clip, maxPos)
		if ok != tc.wantOK || (tc.wantOK && side != tc.want) {
			t.Errorf("%s: pickStuckSide(%s, %s, %s) = %q, %v; want %q, %v",
				tc.name, tc.settled, tc.buyIn, tc.sellIn, side, ok, tc.want, tc.wantOK)
		}
	}
}

// TestPickStuckSideMirrorsRiskApproval proves the property the fix
// lives or dies on, against the real store: when pickStuckSide says a
// side fits, risk's ApproveAndReserve really approves a fresh 0.01
// clip on that side against the same book — and when it reports the
// both-sides-pinned corner, risk really rejects either side, which is
// why the injection waits for dead-letter releases instead of picking.
func TestPickStuckSideMirrorsRiskApproval(t *testing.T) {
	dir := t.TempDir()
	riskPath := filepath.Join(dir, "risk.db")
	_, rs := openStores(t, filepath.Join(dir, "position.db"), riskPath)
	ctx := context.Background()

	clip := decimal.RequireFromString("0.01")
	reserve := func(side string, n int) {
		t.Helper()
		for i := 0; i < n; i++ {
			id := uuid.NewString()
			intent := events.OrderIntent{ID: id, Symbol: "BTCUSDT", Side: side,
				Quantity: clip, Price: decimal.RequireFromString("65000"), Time: 1}
			order := events.OrderCreated{OrderID: "order-" + id, Symbol: "BTCUSDT", Side: side,
				Quantity: clip, Price: decimal.RequireFromString("65000"), Time: 1}
			decision, _, err := rs.ApproveAndReserve(ctx, intent, order, maxPos)
			if err != nil || decision != storage.DecisionApproved {
				t.Fatalf("pin %s clip %d: decision %v, err %v; want approved", side, i+1, decision, err)
			}
		}
	}
	attempt := func(side string) storage.RiskDecision {
		t.Helper()
		id := uuid.NewString()
		intent := events.OrderIntent{ID: id, Symbol: "BTCUSDT", Side: side,
			Quantity: clip, Price: decimal.RequireFromString("65000"), Time: 1}
		order := events.OrderCreated{OrderID: "order-" + id, Symbol: "BTCUSDT", Side: side,
			Quantity: clip, Price: decimal.RequireFromString("65000"), Time: 1}
		decision, _, err := rs.ApproveAndReserve(ctx, intent, order, maxPos)
		if err != nil {
			t.Fatalf("attempt %s: %v", side, err)
		}
		return decision
	}

	// The reported flake, exactly: 20 SELL clips = the whole −0.2 side.
	// The pick must flip to BUY, and risk must approve that BUY.
	reserve("SELL", 20)
	settled, buyIn, sellIn, err := readRiskExposure(riskPath, "BTCUSDT")
	if err != nil {
		t.Fatalf("exposure read: %v", err)
	}
	if !settled.IsZero() || !buyIn.IsZero() || !sellIn.Equal(maxPos) {
		t.Fatalf("exposure = settled %s, BUY %s, SELL %s; want 0, 0, 0.2", settled, buyIn, sellIn)
	}
	side, ok := pickStuckSide(settled, buyIn, sellIn, clip, maxPos)
	if !ok || side != "BUY" {
		t.Fatalf("pick on sell-pinned book = %q, %v; want BUY, true", side, ok)
	}
	if d := attempt(side); d != storage.DecisionApproved {
		t.Fatalf("risk decision on picked %s over sell-pinned book = %v; want approved", side, d)
	}

	// The both-pinned corner: 19 more BUYs make it 0.2/0.2 (the
	// approved attempt above holds one BUY slot). The pick must refuse
	// to choose, and risk must reject either side.
	reserve("BUY", 19)
	settled, buyIn, sellIn, err = readRiskExposure(riskPath, "BTCUSDT")
	if err != nil {
		t.Fatalf("exposure read: %v", err)
	}
	if side, ok := pickStuckSide(settled, buyIn, sellIn, clip, maxPos); ok {
		t.Fatalf("pick on both-pinned book = %q, %v; want no side", side, ok)
	}
	for _, s := range []string{"BUY", "SELL"} {
		if d := attempt(s); d != storage.DecisionRejected {
			t.Fatalf("risk %s decision on both-pinned book = %v; want rejected", s, d)
		}
	}

	// A settled position flows through the reader too: five SELL fills
	// settle −0.05, which re-opens the BUY side of the corner.
	for i := 0; i < 5; i++ {
		if _, err := rs.ApplyFill(ctx, mkFill(uuid.NewString(), "SELL", "0.01", "65000")); err != nil {
			t.Fatalf("settle fill %d: %v", i, err)
		}
	}
	settled, buyIn, sellIn, err = readRiskExposure(riskPath, "BTCUSDT")
	if err != nil {
		t.Fatalf("exposure read: %v", err)
	}
	if !settled.Equal(decimal.RequireFromString("-0.05")) {
		t.Fatalf("settled = %s; want -0.05", settled)
	}
	side, ok = pickStuckSide(settled, buyIn, sellIn, clip, maxPos)
	if !ok || side != "BUY" {
		t.Fatalf("pick on settled short book = %q, %v; want BUY, true", side, ok)
	}
	if d := attempt(side); d != storage.DecisionApproved {
		t.Fatalf("risk decision on picked %s over settled short book = %v; want approved", side, d)
	}
}
