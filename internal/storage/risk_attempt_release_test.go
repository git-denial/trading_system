package storage

// Regression tests for the two risk-limit bypasses closed by the
// attempt protocol and the SUBMITTED release guard:
//
//   - Bypass A: the outbox replay re-publishing an order whose
//     reservation a dead-letter already released (deadLetterWorker
//     first), or releasing the reservation via a stale dead-letter
//     minted from an EARLIER copy (intentWorker first — the restart
//     ordering race).
//   - Bypass B: releasing a SUBMITTED reservation whose confirmed
//     OrderFilled is still queued (an unacked crash re-queues a
//     past-TTL message whose expiry is preserved — delivery XOR expiry
//     does not hold).
//
// Store-level steps run for real. Broker-dependent links (TTL expiry,
// dead-letter routing, intent redelivery, execution's in-memory dedup
// dying with the process) are code-walk + RabbitMQ documented
// semantics; the pre-fix store-level reproducers are archived under
// scripts/ (naive_race_pre_fix_test.go.pin).

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/shopspring/decimal"
)

// TestStaleDeadLetterCannotReleaseReplayedOrder pins the restart
// ordering race: intentWorker replays the redelivered intent (bumping
// the reservation to attempt 2) BEFORE deadLetterWorker consumes the
// dead-letter minted from attempt 1's expired copy. The stale
// dead-letter must not release the reservation the live attempt-2 copy
// stands for.
func TestStaleDeadLetterCannotReleaseReplayedOrder(t *testing.T) {
	ctx := context.Background()
	store := openTestRiskStore(t)
	max := decimal.RequireFromString("0.2")

	// 1. ord-x approved (attempt 1 published; risk died pre-Ack).
	if d, _, err := store.ApproveAndReserve(ctx, testIntent("s1", "BUY", "0.01", "65000"), testOrder("ord-x", "BUY", "0.01", "65000"), max); err != nil || d != DecisionApproved {
		t.Fatalf("approve ord-x = %v, %v; want APPROVED", d, err)
	}

	// 2. intentWorker first on restart: the redelivered intent finds a
	//    live reservation, bumps it to attempt 2 and re-publishes.
	d, stored, err := store.ApproveAndReserve(ctx, testIntent("s1", "BUY", "0.01", "65000"), testOrder("ord-x", "BUY", "0.01", "65000"), max)
	if err != nil || d != DecisionDuplicate || stored == nil {
		t.Fatalf("redelivered intent = %v, %v, %+v; want DUPLICATE with payload", d, err, stored)
	}
	if stored.Attempt != 2 {
		t.Fatalf("replayed attempt = %d; want 2 (bumped)", stored.Attempt)
	}

	// 3. deadLetterWorker one millisecond later: the stale attempt-1
	//    dead-letter must be refused.
	if outcome, err := store.ReleaseReservation(ctx, "ord-x", 1); err != nil || outcome != ReleaseStaleAttempt {
		t.Fatalf("stale dead-letter release = %v, %v; want STALE_ATTEMPT refusal", outcome, err)
	}

	// 4. No freed-capacity mint: with ord-x (attempt 2) still reserved,
	//    19 more clips fit (0.01 + 19x0.01 = 0.20) and the 20th is
	//    rejected. Pre-fix, the stale release deleted the row and the
	//    20th sailed through.
	for i := 2; i <= 20; i++ {
		id := fmt.Sprintf("s%d", i)
		orderID := fmt.Sprintf("ord-s%d", i)
		if d, _, err := store.ApproveAndReserve(ctx, testIntent(id, "BUY", "0.01", "65000"), testOrder(orderID, "BUY", "0.01", "65000"), max); err != nil || d != DecisionApproved {
			t.Fatalf("approve %s = %v, %v; want APPROVED", orderID, d, err)
		}
	}
	if d, _, err := store.ApproveAndReserve(ctx, testIntent("s21", "BUY", "0.01", "65000"), testOrder("ord-s21", "BUY", "0.01", "65000"), max); err != nil || d != DecisionRejected {
		t.Fatalf("clip past the live reservation = %v, %v; want REJECTED (stale release freed nothing)", d, err)
	}

	// 5. The live attempt-2 copy fills; the replacement clips fill; the
	//    settled book lands exactly at the limit.
	if applied, err := store.ApplyFill(ctx, testExecFill("ord-x", "x-x", "BUY", "0.01", "65000")); err != nil || !applied {
		t.Fatalf("replayed ord-x fill = %v, %v; want applied", applied, err)
	}
	for i := 2; i <= 20; i++ {
		orderID := fmt.Sprintf("ord-s%d", i)
		if applied, err := store.ApplyFill(ctx, testExecFill(orderID, "x-"+orderID, "BUY", "0.01", "65000")); err != nil || !applied {
			t.Fatalf("fill %s = %v, %v; want applied", orderID, applied, err)
		}
	}
	if qty := settledForSymbol(t, store); qty.GreaterThan(max) {
		t.Fatalf("settled %s exceeds limit %s", qty, max)
	}
}

// TestReplayAfterReleaseAndAfterFillIsRetired pins DecisionRetired: a
// redelivered intent whose order is no longer live (dead-letter-released
// or filled) must NOT be re-published — its capacity is gone.
func TestReplayAfterReleaseAndAfterFillIsRetired(t *testing.T) {
	ctx := context.Background()
	store := openTestRiskStore(t)
	max := decimal.RequireFromString("0.2")

	// deadLetterWorker-first ordering: the reservation is released
	// before the redelivered intent is processed.
	if d, _, err := store.ApproveAndReserve(ctx, testIntent("t1", "BUY", "0.01", "65000"), testOrder("ord-t1", "BUY", "0.01", "65000"), max); err != nil || d != DecisionApproved {
		t.Fatalf("approve ord-t1 = %v, %v; want APPROVED", d, err)
	}
	if outcome, err := store.ReleaseReservation(ctx, "ord-t1", 1); err != nil || outcome != ReleaseReleased {
		t.Fatalf("release ord-t1 = %v, %v; want released", outcome, err)
	}
	if d, stored, err := store.ApproveAndReserve(ctx, testIntent("t1", "BUY", "0.01", "65000"), testOrder("ord-t1", "BUY", "0.01", "65000"), max); err != nil || d != DecisionRetired || stored != nil {
		t.Fatalf("replay after release = %v, %+v, %v; want RETIRED with no payload", d, stored, err)
	}

	// Filled orders are retired too: re-publishing an already-settled
	// order would make execution submit a duplicate market order.
	if d, _, err := store.ApproveAndReserve(ctx, testIntent("t2", "BUY", "0.01", "65000"), testOrder("ord-t2", "BUY", "0.01", "65000"), max); err != nil || d != DecisionApproved {
		t.Fatalf("approve ord-t2 = %v, %v; want APPROVED", d, err)
	}
	if applied, err := store.ApplyFill(ctx, testExecFill("ord-t2", "x-t2", "BUY", "0.01", "65000")); err != nil || !applied {
		t.Fatalf("settle ord-t2 = %v, %v; want applied", applied, err)
	}
	if d, stored, err := store.ApproveAndReserve(ctx, testIntent("t2", "BUY", "0.01", "65000"), testOrder("ord-t2", "BUY", "0.01", "65000"), max); err != nil || d != DecisionRetired || stored != nil {
		t.Fatalf("replay after fill = %v, %+v, %v; want RETIRED with no payload", d, stored, err)
	}
}

// TestSubmittedReleaseKeepsCapacity pins the SUBMITTED guard: execution
// published+confirmed OrderFilled, crashed before Ack, the requeued
// past-TTL message dead-letters — the release must be refused while the
// fill may still be queued; only the fill releases the reservation.
func TestSubmittedReleaseKeepsCapacity(t *testing.T) {
	ctx := context.Background()
	store := openTestRiskStore(t)
	max := decimal.RequireFromString("0.2")

	// Book: settled 0.18 + ord-b1 reserved (0.19) + ord-b2 reserved (0.20).
	if d, _, err := store.ApproveAndReserve(ctx, testIntent("b0", "BUY", "0.18", "65000"), testOrder("ord-b0", "BUY", "0.18", "65000"), max); err != nil || d != DecisionApproved {
		t.Fatalf("open 0.18 = %v, %v; want APPROVED", d, err)
	}
	if applied, err := store.ApplyFill(ctx, testExecFill("ord-b0", "x-b0", "BUY", "0.18", "65000")); err != nil || !applied {
		t.Fatalf("settle 0.18 = %v, %v; want applied", applied, err)
	}
	if d, _, err := store.ApproveAndReserve(ctx, testIntent("b1", "BUY", "0.01", "65000"), testOrder("ord-b1", "BUY", "0.01", "65000"), max); err != nil || d != DecisionApproved {
		t.Fatalf("approve ord-b1 = %v, %v; want APPROVED", d, err)
	}
	if d, _, err := store.ApproveAndReserve(ctx, testIntent("b2", "BUY", "0.01", "65000"), testOrder("ord-b2", "BUY", "0.01", "65000"), max); err != nil || d != DecisionApproved {
		t.Fatalf("approve ord-b2 = %v, %v; want APPROVED", d, err)
	}
	// The book is full.
	if d, _, err := store.ApproveAndReserve(ctx, testIntent("b3", "BUY", "0.01", "65000"), testOrder("ord-b3", "BUY", "0.01", "65000"), max); err != nil || d != DecisionRejected {
		t.Fatalf("at limit = %v, %v; want REJECTED", d, err)
	}

	// execution consumed ord-b1 (OrderSubmitted observed), published and
	// confirmed OrderFilled, crashed pre-Ack; the requeued past-TTL
	// message dead-letters. Refused.
	if found, err := store.MarkSubmitted(ctx, "ord-b1"); err != nil || !found {
		t.Fatalf("mark submitted ord-b1 = %v, %v; want found", found, err)
	}
	if outcome, err := store.ReleaseReservation(ctx, "ord-b1", 1); err != nil || outcome != ReleaseSubmitted {
		t.Fatalf("release of SUBMITTED ord-b1 = %v, %v; want SUBMITTED refusal", outcome, err)
	}
	// Capacity NOT freed: the next clip is still rejected.
	if d, _, err := store.ApproveAndReserve(ctx, testIntent("b4", "BUY", "0.01", "65000"), testOrder("ord-b4", "BUY", "0.01", "65000"), max); err != nil || d != DecisionRejected {
		t.Fatalf("post-refusal approval = %v, %v; want REJECTED (SUBMITTED reservation kept)", d, err)
	}
	// The confirmed fill finally lands: applied once, row released by
	// its fill — settled 0.19 with ord-b2 still reserved.
	if applied, err := store.ApplyFill(ctx, testExecFill("ord-b1", "x-b1", "BUY", "0.01", "65000")); err != nil || !applied {
		t.Fatalf("delayed ord-b1 fill = %v, %v; want applied", applied, err)
	}
	// The dead-letter redelivers after the fill: no match, no marker.
	if outcome, err := store.ReleaseReservation(ctx, "ord-b1", 1); err != nil || outcome != ReleaseNoMatch {
		t.Fatalf("post-fill dead-letter = %v, %v; want NO_MATCH", outcome, err)
	}
	var markers int
	if err := store.db.QueryRow(`SELECT COUNT(*) FROM released_orders`).Scan(&markers); err != nil {
		t.Fatalf("count released_orders: %v", err)
	}
	if markers != 0 {
		t.Fatalf("released_orders has %d row(s); want 0 (refused releases never mark)", markers)
	}
}

// TestAttemptBumpMonotonicAcrossRedeliveries pins the attempt protocol:
// every redelivery while the reservation is live bumps the attempt;
// only the CURRENT attempt's own dead-letter releases it.
func TestAttemptBumpMonotonicAcrossRedeliveries(t *testing.T) {
	ctx := context.Background()
	store := openTestRiskStore(t)
	max := decimal.RequireFromString("0.2")

	if d, _, err := store.ApproveAndReserve(ctx, testIntent("u1", "BUY", "0.01", "65000"), testOrder("ord-u", "BUY", "0.01", "65000"), max); err != nil || d != DecisionApproved {
		t.Fatalf("approve ord-u = %v, %v; want APPROVED", d, err)
	}
	for want := 2; want <= 4; want++ {
		d, stored, err := store.ApproveAndReserve(ctx, testIntent("u1", "BUY", "0.01", "65000"), testOrder("ord-u", "BUY", "0.01", "65000"), max)
		if err != nil || d != DecisionDuplicate || stored == nil {
			t.Fatalf("redelivery %d = %v, %v, %+v; want DUPLICATE with payload", want-1, d, err, stored)
		}
		if stored.Attempt != want {
			t.Fatalf("redelivery %d attempt = %d; want %d", want-1, stored.Attempt, want)
		}
	}
	// Dead-letters minted from every superseded copy: all refused.
	for stale := 1; stale <= 3; stale++ {
		if outcome, err := store.ReleaseReservation(ctx, "ord-u", stale); err != nil || outcome != ReleaseStaleAttempt {
			t.Fatalf("stale attempt %d release = %v, %v; want STALE_ATTEMPT", stale, outcome, err)
		}
	}
	// The CURRENT attempt's own dead-letter releases it, and the
	// released order's intent replays as retired.
	if outcome, err := store.ReleaseReservation(ctx, "ord-u", 4); err != nil || outcome != ReleaseReleased {
		t.Fatalf("current attempt release = %v, %v; want RELEASED", outcome, err)
	}
	if d, stored, err := store.ApproveAndReserve(ctx, testIntent("u1", "BUY", "0.01", "65000"), testOrder("ord-u", "BUY", "0.01", "65000"), max); err != nil || d != DecisionRetired || stored != nil {
		t.Fatalf("replay after release = %v, %+v, %v; want RETIRED with no payload", d, stored, err)
	}
}

// TestStaleDeadLetterOnSubmittedRowIsNotParked pins the diagnostic
// order inside ReleaseReservation: a dead-letter minted from a
// superseded copy must be refused as STALE_ATTEMPT even when the live
// row is SUBMITTED. Pre-fix, the submitted check fired first, a stale
// attempt-1 dead-letter meeting a replay-bumped (attempt 2) SUBMITTED
// row was misclassified as SUBMITTED, and handleDeadLetter parked
// (order, 1) — spending the 5s grace and a barrier round-trip only for
// ReleaseSubmittedReservation to diagnose the same STALE_ATTEMPT
// refusal the dead-letter could have had immediately.
func TestStaleDeadLetterOnSubmittedRowIsNotParked(t *testing.T) {
	ctx := context.Background()
	store := openTestRiskStore(t)
	max := decimal.RequireFromString("0.2")

	// 1. ord-p approved (attempt 1); execution consumes it (SUBMITTED).
	if d, _, err := store.ApproveAndReserve(ctx, testIntent("p1", "BUY", "0.01", "65000"), testOrder("ord-p", "BUY", "0.01", "65000"), max); err != nil || d != DecisionApproved {
		t.Fatalf("approve ord-p = %v, %v; want APPROVED", d, err)
	}
	if found, err := store.MarkSubmitted(ctx, "ord-p"); err != nil || !found {
		t.Fatalf("mark submitted ord-p = %v, %v; want found", found, err)
	}

	// 2. The intent replays before risk Acks it: the reservation bumps
	//    to attempt 2 while SUBMITTED (bump committed before the
	//    re-publish; the attempt-2 copy is the live one).
	d, stored, err := store.ApproveAndReserve(ctx, testIntent("p1", "BUY", "0.01", "65000"), testOrder("ord-p", "BUY", "0.01", "65000"), max)
	if err != nil || d != DecisionDuplicate || stored == nil {
		t.Fatalf("replayed intent = %v, %v, %+v; want DUPLICATE with payload", d, err, stored)
	}
	if stored.Attempt != 2 {
		t.Fatalf("replayed attempt = %d; want 2 (bumped while SUBMITTED)", stored.Attempt)
	}

	// 3. The stale attempt-1 copy dead-letters: refused immediately as
	//    stale — no misclassification, no park minted for a superseded
	//    copy.
	if outcome, err := store.ReleaseReservation(ctx, "ord-p", 1); err != nil || outcome != ReleaseStaleAttempt {
		t.Fatalf("stale dead-letter on SUBMITTED row = %v, %v; want STALE_ATTEMPT refusal (no park)", outcome, err)
	}
	var parks int
	if err := store.db.QueryRow(`SELECT COUNT(*) FROM deferred_releases`).Scan(&parks); err != nil || parks != 0 {
		t.Fatalf("deferred_releases = %d, %v; want 0 (a stale dead-letter parks nothing)", parks, err)
	}

	// 4. The CURRENT attempt's own dead-letter still classifies as
	//    SUBMITTED (the fail-closed edge recovery is unchanged) and its
	//    park retires the live row exactly as designed.
	if outcome, err := store.ReleaseReservation(ctx, "ord-p", 2); err != nil || outcome != ReleaseSubmitted {
		t.Fatalf("current attempt dead-letter = %v, %v; want SUBMITTED refusal (parked)", outcome, err)
	}
	if err := store.DeferSubmittedRelease(ctx, "ord-p", 2, time.Now().Add(-time.Second)); err != nil {
		t.Fatalf("park current attempt: %v", err)
	}
	if outcome, err := store.ReleaseSubmittedReservation(ctx, "ord-p", 2); err != nil || outcome != ReleaseReleased {
		t.Fatalf("deferred release of ord-p = %v, %v; want RELEASED", outcome, err)
	}
}

func settledForSymbol(t *testing.T, store *RiskStore) decimal.Decimal {
	t.Helper()
	var q string
	if err := store.db.QueryRow(`SELECT quantity FROM positions WHERE symbol = ?`, "BTCUSDT").Scan(&q); err != nil {
		t.Fatalf("load settled position: %v", err)
	}
	v, err := decimal.NewFromString(q)
	if err != nil {
		t.Fatalf("parse settled position %q: %v", q, err)
	}
	return v
}
