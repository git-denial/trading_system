package storage

// Regression tests for the deferred SUBMITTED release: the recovery the
// round-3 audit left fail-closed — an execution killed between its
// confirmed OrderSubmitted and its OrderFilled, past the order's TTL,
// used to leave a SUBMITTED reservation stuck until reset (the
// dead-letter worker refuses to release it: the fill may still be
// queued or shadowed in the lifecycle consumer's prefetch window).
//
// Now the refusal parks a durable deferred release and the
// deferred-release worker retires it once the grace elapsed — never
// on the bare refusal, and never for a park whose attempt no longer
// owns the reservation (Bypass A's shape on the deferred path).
//
// Store-level steps run for real. The barrier gate and the grace
// clock are broker/process-level links; the stuck-submitted chaos
// scenario exercises them end to end.

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/shopspring/decimal"
)

// stuckSubmittedBook builds the audit's edge at store level: a SUBMITTED
// reservation whose dead-letter just fired (the refusal that parks) and
// returns the parked release's clock.
func stuckSubmittedBook(t *testing.T) (*RiskStore, string) {
	t.Helper()
	ctx := context.Background()
	store := openTestRiskStore(t)
	max := decimal.RequireFromString("0.2")

	if d, _, err := store.ApproveAndReserve(ctx, testIntent("d0", "BUY", "0.01", "65000"), testOrder("ord-d0", "BUY", "0.01", "65000"), max); err != nil || d != DecisionApproved {
		t.Fatalf("approve ord-d0 = %v, %v; want APPROVED", d, err)
	}
	if found, err := store.MarkSubmitted(ctx, "ord-d0"); err != nil || !found {
		t.Fatalf("mark submitted ord-d0 = %v, %v; want found", found, err)
	}
	// The dead-letter arrives; the gate proved the queue quiet; the fill
	// never landed. The refusal is the parking spot.
	if outcome, err := store.ReleaseReservation(ctx, "ord-d0", 1); err != nil || outcome != ReleaseSubmitted {
		t.Fatalf("release of SUBMITTED ord-d0 = %v, %v; want SUBMITTED refusal", outcome, err)
	}
	return store, "ord-d0"
}

// TestDeferredReleaseRetiresStuckSubmitted pins the recovery itself: a
// parked release retires exactly its own stuck row, marks it with its
// own audit reason, and frees the capacity the stuck row was holding.
func TestDeferredReleaseRetiresStuckSubmitted(t *testing.T) {
	ctx := context.Background()
	store, orderID := stuckSubmittedBook(t)
	max := decimal.RequireFromString("0.2")

	// Book is full while the stuck row holds its capacity.
	if d, _, err := store.ApproveAndReserve(ctx, testIntent("d1", "BUY", "0.2", "65000"), testOrder("ord-d1", "BUY", "0.2", "65000"), max); err != nil || d != DecisionRejected {
		t.Fatalf("approval while stuck = %v, %v; want REJECTED", d, err)
	}

	// Park with an already-elapsed grace (the worker scans due parks).
	dueAt := time.Now().Add(-time.Second)
	if err := store.DeferSubmittedRelease(ctx, orderID, 1, dueAt); err != nil {
		t.Fatalf("park deferred release: %v", err)
	}
	due, err := store.DueDeferredReleases(ctx, time.Now())
	if err != nil || len(due) != 1 {
		t.Fatalf("due deferred releases = %d, %v; want 1", len(due), err)
	}
	if due[0].OrderID != orderID || due[0].Attempt != 1 {
		t.Fatalf("due park = %+v; want order %s attempt 1", due[0], orderID)
	}

	if outcome, err := store.ReleaseSubmittedReservation(ctx, orderID, 1); err != nil || outcome != ReleaseReleased {
		t.Fatalf("deferred release = %v, %v; want RELEASED", outcome, err)
	}

	// The stuck row is gone and its park retired with it.
	var n int
	if err := store.db.QueryRow(`SELECT COUNT(*) FROM in_flight_orders WHERE order_id = ?`, orderID).Scan(&n); err != nil || n != 0 {
		t.Fatalf("stuck row remains = %d, %v; want 0", n, err)
	}
	if err := store.db.QueryRow(`SELECT COUNT(*) FROM deferred_releases`).Scan(&n); err != nil || n != 0 {
		t.Fatalf("parks remain = %d, %v; want 0 (retired with the release)", n, err)
	}
	// The audit marker carries the deferred reason — the only one that
	// proves the stuck-SUBMITTED edge actually recovered.
	var reason string
	if err := store.db.QueryRow(`SELECT reason FROM released_orders WHERE order_id = ?`, orderID).Scan(&reason); err != nil || reason != ReleaseReasonExpiredSubmitted {
		t.Fatalf("release reason = %q, %v; want %q", reason, err, ReleaseReasonExpiredSubmitted)
	}

	// Capacity freed: the 0.2 clip the stuck row was holding is back.
	if d, _, err := store.ApproveAndReserve(ctx, testIntent("d1", "BUY", "0.2", "65000"), testOrder("ord-d1", "BUY", "0.2", "65000"), max); err != nil || d != DecisionApproved {
		t.Fatalf("approval after deferred release = %v, %v; want APPROVED", d, err)
	}
}

// TestDeferredReleaseWaitsForGrace pins the worker's clock: a park whose
// grace has not elapsed is not due, and re-parking (a redelivered
// dead-letter) never duplicates a park or extends its wait.
func TestDeferredReleaseWaitsForGrace(t *testing.T) {
	ctx := context.Background()
	store, orderID := stuckSubmittedBook(t)

	dueAt := time.Now().Add(time.Hour)
	if err := store.DeferSubmittedRelease(ctx, orderID, 1, dueAt); err != nil {
		t.Fatalf("park deferred release: %v", err)
	}
	due, err := store.DueDeferredReleases(ctx, time.Now())
	if err != nil || len(due) != 0 {
		t.Fatalf("parks due before grace = %d, %v; want 0", len(due), err)
	}

	// A redelivered dead-letter re-parks the same park: idempotent, and
	// the ORIGINAL due date stands (INSERT OR IGNORE).
	if err := store.DeferSubmittedRelease(ctx, orderID, 1, time.Now().Add(-time.Second)); err != nil {
		t.Fatalf("re-park deferred release: %v", err)
	}
	due, err = store.DueDeferredReleases(ctx, time.Now())
	if err != nil || len(due) != 0 {
		t.Fatalf("parks due after re-park = %d, %v; want 0 (original due date stands)", len(due), err)
	}

	due, err = store.DueDeferredReleases(ctx, dueAt)
	if err != nil || len(due) != 1 {
		t.Fatalf("parks due at grace = %d, %v; want 1", len(due), err)
	}
	// Compare the stored millis, not reconstructed instants: the park
	// stores unix milliseconds, so Equal's nanosecond precision can never
	// round-trip through the database (sub-millisecond detail is lost —
	// by design, not by accident).
	if due[0].DueAt != dueAt.UnixMilli() {
		t.Fatalf("park due_at = %d; want the original %d", due[0].DueAt, dueAt.UnixMilli())
	}
}

// TestDeferredReleaseFillLandsFirst pins the Bypass-B guard on the
// deferred path: a fill that lands between the park and the retirement
// means nothing is released and nothing is marked — the park is retired
// as outlived, never as released.
func TestDeferredReleaseFillLandsFirst(t *testing.T) {
	ctx := context.Background()
	store, orderID := stuckSubmittedBook(t)

	if err := store.DeferSubmittedRelease(ctx, orderID, 1, time.Now().Add(-time.Second)); err != nil {
		t.Fatalf("park deferred release: %v", err)
	}
	// The fill the barrier could still see arrives late but before the
	// worker's retirement: applied once, row settled by its fill.
	if applied, err := store.ApplyFill(ctx, testExecFill(orderID, "x-d0", "BUY", "0.01", "65000")); err != nil || !applied {
		t.Fatalf("late fill = %v, %v; want applied", applied, err)
	}

	if outcome, err := store.ReleaseSubmittedReservation(ctx, orderID, 1); err != nil || outcome != ReleaseNoMatch {
		t.Fatalf("retirement after fill = %v, %v; want NO_MATCH", outcome, err)
	}
	var n int
	if err := store.db.QueryRow(`SELECT COUNT(*) FROM deferred_releases`).Scan(&n); err != nil || n != 0 {
		t.Fatalf("parks remain = %d, %v; want 0 (outlived parks retire)", n, err)
	}
	if err := store.db.QueryRow(`SELECT COUNT(*) FROM released_orders`).Scan(&n); err != nil || n != 0 {
		t.Fatalf("released_orders = %d, %v; want 0 (a settled fill is not a release)", n, err)
	}
}

// TestDeferredReleaseStaleAttemptRetiredWithoutReleasing pins the
// Bypass-A guard on the deferred path: a park minted from an older copy
// never releases the newer attempt's reservation — the park retires,
// the reservation stays until its own fill or its own dead-letter.
func TestDeferredReleaseStaleAttemptRetiredWithoutReleasing(t *testing.T) {
	ctx := context.Background()
	store, orderID := stuckSubmittedBook(t)
	max := decimal.RequireFromString("0.2")

	// The intent replays (crash after COMMIT, before publish): the
	// stored order re-publishes with attempt 2 — the live copy now.
	decision, stored, err := store.ApproveAndReserve(ctx, testIntent("d0", "BUY", "0.01", "65000"), testOrder("ord-d0", "BUY", "0.01", "65000"), max)
	if err != nil || decision != DecisionDuplicate {
		t.Fatalf("replay = %v, %v; want DUPLICATE", decision, err)
	}
	if stored == nil || stored.OrderID != orderID || stored.Attempt != 2 {
		t.Fatalf("replayed order = %+v; want %s attempt 2", stored, orderID)
	}

	// The stale attempt-1 dead-letter's park retires without releasing.
	if err := store.DeferSubmittedRelease(ctx, orderID, 1, time.Now().Add(-time.Second)); err != nil {
		t.Fatalf("park stale attempt: %v", err)
	}
	if outcome, err := store.ReleaseSubmittedReservation(ctx, orderID, 1); err != nil || outcome != ReleaseStaleAttempt {
		t.Fatalf("stale deferred release = %v, %v; want STALE_ATTEMPT", outcome, err)
	}
	var n int
	if err := store.db.QueryRow(`SELECT COUNT(*) FROM in_flight_orders WHERE order_id = ?`, orderID).Scan(&n); err != nil || n != 1 {
		t.Fatalf("replayed reservation = %d, %v; want 1 (stale park must not release it)", n, err)
	}
	if err := store.db.QueryRow(`SELECT COUNT(*) FROM released_orders`).Scan(&n); err != nil || n != 0 {
		t.Fatalf("released_orders = %d, %v; want 0", n, err)
	}

	// The CURRENT attempt's own park still retires it.
	if err := store.DeferSubmittedRelease(ctx, orderID, 2, time.Now().Add(-time.Second)); err != nil {
		t.Fatalf("park current attempt: %v", err)
	}
	if outcome, err := store.ReleaseSubmittedReservation(ctx, orderID, 2); err != nil || outcome != ReleaseReleased {
		t.Fatalf("current attempt deferred release = %v, %v; want RELEASED", outcome, err)
	}

	// A late fill for the dead attempt-1 copy still settles (the fill
	// settles unconditionally; the reconciler surfaces such
	// disagreements) — it settles 0.01, so exactly 0.19 of capacity
	// remains. No phantom reservation resurrects to block it.
	if applied, err := store.ApplyFill(ctx, testExecFill(orderID, "x-d0", "BUY", "0.01", "65000")); err != nil || !applied {
		t.Fatalf("late fill = %v, %v; want applied", applied, err)
	}
	if d, _, err := store.ApproveAndReserve(ctx, testIntent("d9", "BUY", "0.19", "65000"), testOrder("ord-d9", "BUY", "0.19", "65000"), max); err != nil || d != DecisionApproved {
		t.Fatalf("approval after settle = %v, %v; want APPROVED (0.01 settled + 0.19 = exactly the limit)", d, err)
	}
}

// TestDeferredReleaseLegacyAttemptClamp pins the legacy clamp: dead
// letters minted before attempts existed (and parks derived from them)
// address the migration's backfilled attempt 1.
func TestDeferredReleaseLegacyAttemptClamp(t *testing.T) {
	ctx := context.Background()
	store, orderID := stuckSubmittedBook(t)

	if err := store.DeferSubmittedRelease(ctx, orderID, 0, time.Now().Add(-time.Second)); err != nil {
		t.Fatalf("park legacy attempt: %v", err)
	}
	var parked int
	if err := store.db.QueryRow(`SELECT COUNT(*) FROM deferred_releases WHERE order_id = ? AND attempt = 1`, orderID).Scan(&parked); err != nil || parked != 1 {
		t.Fatalf("legacy park address = %d, %v; want attempt 1", parked, err)
	}
	if outcome, err := store.ReleaseSubmittedReservation(ctx, orderID, 0); err != nil || outcome != ReleaseReleased {
		t.Fatalf("legacy deferred release = %v, %v; want RELEASED", outcome, err)
	}
}

// TestReleaseReasonMigrationBackfillsLegacyRows pins the one-time
// ALTERs: a database from before attempts and reasons (the first-release
// schema) migrates in place — every live reservation backfills to
// attempt 1, every recorded release backfills to reason "expired" —
// and the new columns behave for rows written after the migration.
func TestReleaseReasonMigrationBackfillsLegacyRows(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	path := filepath.Join(dir, "risk.db")

	// A database as the first release left it: no attempt column, no
	// reason column, one recorded release and one live reservation.
	db, err := OpenDB(path)
	if err != nil {
		t.Fatalf("open legacy db: %v", err)
	}
	for _, stmt := range []string{
		`CREATE TABLE in_flight_orders (
                        order_id   TEXT PRIMARY KEY,
                        symbol     TEXT NOT NULL,
                        side       TEXT NOT NULL,
                        quantity   TEXT NOT NULL,
                        status     TEXT NOT NULL,
                        created_at INTEGER NOT NULL,
                        updated_at INTEGER NOT NULL
                )`,
		`INSERT INTO in_flight_orders
                        (order_id, symbol, side, quantity, status, created_at, updated_at)
                        VALUES ('ord-old', 'BTCUSDT', 'BUY', '0.01', 'SUBMITTED', 1, 1)`,
		`CREATE TABLE released_orders (
                        order_id    TEXT PRIMARY KEY,
                        released_at INTEGER NOT NULL
                )`,
		`INSERT INTO released_orders (order_id, released_at) VALUES ('ord-gone', 1)`,
	} {
		if _, err := db.Exec(stmt); err != nil {
			t.Fatalf("seed legacy db: %v", err)
		}
	}
	db.Close()

	// Reopen through the store: both ALTERs run, backfills land.
	store, err := func() (*RiskStore, error) {
		db, err := OpenDB(path)
		if err != nil {
			return nil, err
		}
		t.Cleanup(func() { db.Close() })
		return NewRiskStore(db)
	}()
	if err != nil {
		t.Fatalf("migrate legacy db: %v", err)
	}

	var attempt int
	var status string
	if err := store.db.QueryRow(`SELECT attempt, status FROM in_flight_orders WHERE order_id = 'ord-old'`).Scan(&attempt, &status); err != nil || attempt != 1 || status != "SUBMITTED" {
		t.Fatalf("legacy reservation = attempt %d status %s, %v; want 1 SUBMITTED", attempt, status, err)
	}
	var reason string
	if err := store.db.QueryRow(`SELECT reason FROM released_orders WHERE order_id = 'ord-gone'`).Scan(&reason); err != nil || reason != ReleaseReasonExpired {
		t.Fatalf("legacy release reason = %q, %v; want %q", reason, err, ReleaseReasonExpired)
	}

	// The migrated rows work with the new APIs: the legacy SUBMITTED
	// reservation retires through the deferred path, and its marker
	// carries the deferred reason.
	if outcome, err := store.ReleaseSubmittedReservation(ctx, "ord-old", 1); err != nil || outcome != ReleaseReleased {
		t.Fatalf("migrated deferred release = %v, %v; want RELEASED", outcome, err)
	}
	var newReason string
	if err := store.db.QueryRow(`SELECT reason FROM released_orders WHERE order_id = 'ord-old'`).Scan(&newReason); err != nil || newReason != ReleaseReasonExpiredSubmitted {
		t.Fatalf("migrated release reason = %q, %v; want %q", newReason, err, ReleaseReasonExpiredSubmitted)
	}
}
