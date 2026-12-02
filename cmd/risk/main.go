package main

import (
        "context"
        "fmt"
        "log"
        "os"
        "os/signal"
        "sync"
        "syscall"
        "time"

        "github.com/google/uuid"
        amqp "github.com/rabbitmq/amqp091-go"
        "github.com/shopspring/decimal"

        "trading-system/constants"
        "trading-system/internal/messaging"
        "trading-system/internal/storage"
        "trading-system/pkg/events"
)

var (
        MaxOrderQuantity = decimal.RequireFromString("1.0")
        MaxNotionalValue = decimal.RequireFromString("50000.0")
        // Position limit comes from constants so the chaos harness checks the
        // same number this engine enforces.
        MaxPositionQuantity = decimal.RequireFromString(constants.MaxPositionQuantity)
)

// Reservation lifecycle policy: every published OrderCreated carries a
// per-message TTL (constants.OrderCreatedTTLMillis). The broker
// dead-letters it when the TTL lapses (execution down, backlog) or when
// execution drops it as poison, and the dead-letter worker releases the
// reservation. There is deliberately no age-based reaper: age is not a
// signal of death — a queued order is buffered, not lost — and deleting
// reservations by age re-opens capacity while their orders are still
// live in execution.orders, minting limit breaches during outages.
//
// Two guards keep a dead-letter from freeing capacity its order still
// stands for. (1) Attempts: every outbox replay bumps the reservation's
// attempt (committed before the re-publish), so a dead-letter minted
// from an EARLIER copy — it may still sit in execution.orders.dead —
// cannot release the live replacement copy's reservation. (2) SUBMITTED
// plus the barrier gate: if execution ever consumed the order, its
// OrderSubmitted was confirmed before the crash that produced the
// dead-letter, so the gate proves risk.orders quiescent before the
// release decides, and a SUBMITTED reservation is released only by its
// fill — or by the deferred-release worker once the barrier AND the
// grace prove the fill will never land. An unacked crash re-queues a
// past-TTL message whose expiry is preserved (delivery XOR expiry does
// not hold), so a TTL dead-letter alone is never proof the order did
// not fill.
//
// The gate works by round-trip, not by polling: it publishes a
// lifecycle.barrier message into risk.orders and waits for the
// lifecycle worker to report it processed. That worker is the queue's
// only consumer and handles deliveries serially and in order, so a
// processed barrier proves every lifecycle event published before it
// has been applied — including anything sitting in the consumer's
// prefetch window, which no queue-depth poll can see (DeclareOk counts
// only broker-side ready messages; the prefetch window is
// unacked-and-pushed). And the barrier is bounded by the backlog ahead
// of it, never by whether new traffic keeps arriving, so continuous
// trading can neither starve it nor wedge it.
//
// barriers reports processed barriers back to waiting gates.
var barriers = newBarrierRegistry()

// barrierRegistry maps barrier ids to their completion signals. Only
// the lifecycle goroutine notifies; gates register, wait and unregister.
type barrierRegistry struct {
        mu    sync.Mutex
        waits map[string]chan struct{}
}

func newBarrierRegistry() *barrierRegistry {
        return &barrierRegistry{waits: make(map[string]chan struct{})}
}

func (r *barrierRegistry) register(id string) chan struct{} {
        r.mu.Lock()
        defer r.mu.Unlock()
        ch, ok := r.waits[id]
        if !ok {
                ch = make(chan struct{})
                r.waits[id] = ch
        }
        return ch
}

// notify closes the waiter for id if one is registered. Safe for
// unknown ids (a late redelivered barrier nobody waits for) and
// idempotent (a second notify must never double-close).
func (r *barrierRegistry) notify(id string) {
        r.mu.Lock()
        defer r.mu.Unlock()
        if ch, ok := r.waits[id]; ok {
                delete(r.waits, id)
                close(ch)
        }
}

func (r *barrierRegistry) unregister(id string) {
        r.mu.Lock()
        defer r.mu.Unlock()
        delete(r.waits, id)
}

func main() {
        ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
        defer stop()

        // Persistent state: positions, in-flight reservations and both inboxes
        // live in SQLite now — a restart can no longer under-count positions
        // and approve orders that breach the limit.
        db, err := storage.OpenDB(constants.DBPathRisk)
        if err != nil {
                log.Fatalf("Risk engine failed to open %s: %v", constants.DBPathRisk, err)
        }
        defer db.Close()

        store, err := storage.NewRiskStore(db)
        if err != nil {
                log.Fatalf("Failed to migrate risk store: %v", err)
        }

        rabbit, err := messaging.NewRabbitMQ()
        if err != nil {
                log.Fatalf("Risk engine failed to connect to RabbitMQ: %v", err)
        }
        defer rabbit.Close()

        orderCh, err := rabbit.ChannelWithConfirm()
        if err != nil {
                log.Fatalf("Failed to open order channel: %v", err)
        }
        defer orderCh.Close()

        lifecycleCh, err := rabbit.Channel()
        if err != nil {
                log.Fatalf("Failed to open lifecycle channel: %v", err)
        }
        defer lifecycleCh.Close()

        // The dead-letter channel doubles as the barrier gate's publisher,
        // so it is a confirm channel: a barrier publish the broker did not
        // confirm fails the gate loudly (requeue, retry on redelivery)
        // instead of silently timing out.
        deadLetterCh, err := rabbit.ChannelWithConfirm()
        if err != nil {
                log.Fatalf("Failed to open dead-letter channel: %v", err)
        }
        defer deadLetterCh.Close()

        // Worker cancellation: a worker that returns early — its channel
        // died (broker connection loss, queue deleted) — cancels every
        // other worker and stops the process. Without this, a partial
        // channel failure left the remaining workers running on a
        // degenerate pipeline: the dead-letter worker could wedge inside
        // the barrier gate holding an unacked delivery, and a full
        // connection loss left main blocked on the shutdown signal with
        // every worker already gone. Exiting non-zero hands recovery to
        // a supervisor — this system's reconnection strategy by design.
        runCtx, cancel := context.WithCancel(ctx)
        defer cancel()

        var wg sync.WaitGroup
        workerExited := make(chan string, 4)

        spawn := func(name string, fn func(context.Context)) {
                wg.Add(1)
                go func() {
                        defer wg.Done()
                        fn(runCtx)
                        select {
                        case workerExited <- name:
                        default:
                        }
                }()
        }

        // WORKER 1: order intent evaluator (owns orderCh)
        spawn("intent worker", func(c context.Context) { runIntentWorker(c, rabbit, orderCh, store) })

        // WORKER 2: order lifecycle tracker (owns lifecycleCh)
        spawn("lifecycle worker", func(c context.Context) { runOrderLifecycleWorker(c, rabbit, lifecycleCh, store) })

        // WORKER 3: dead-letter consumer — releases reservations for orders
        // the broker proved dead (TTL expiry, poison-drop). Shares the
        // *sql.DB; MaxOpenConns(1) serializes against the other workers.
        spawn("dead-letter worker", func(c context.Context) { runDeadLetterWorker(c, rabbit, deadLetterCh, store) })

        // WORKER 4: deferred releases — retires parked SUBMITTED
        // reservations once their grace elapsed and the barrier proves
        // the lifecycle queue quiet (the recovery for orders whose
        // dead-letter proved them dead between Submitted and Fill).
        spawn("deferred-release worker", func(c context.Context) { runDeferredReleaseWorker(c, rabbit, store) })

        log.Println("Risk engine started: intent, lifecycle, dead-letter and deferred-release workers.")
        lostWorker := false
        select {
        case <-ctx.Done():
                log.Println("Shutdown signal received. Waiting for workers to finish...")
        case name := <-workerExited:
                if ctx.Err() != nil {
                        // The shutdown signal raced the worker's return —
                        // treat it as the clean shutdown it is.
                        log.Println("Shutdown signal received. Waiting for workers to finish...")
                } else {
                        lostWorker = true
                        log.Printf("Risk engine: %s exited unexpectedly (broker connection lost?) — cancelling the remaining workers.", name)
                }
        }
        cancel()
        wg.Wait()
        if !lostWorker {
                log.Println("Risk engine stopped cleanly.")
                return
        }
        // os.Exit skips the deferred closes (db, broker, channels): the
        // process is deliberately dying the way a crash dies — SQLite is
        // crash-safe and the broker tolerates dropped connections.
        log.Println("Risk engine stopped: a worker exited; exiting non-zero so a supervisor restarts the process.")
        os.Exit(1)
}

func runIntentWorker(ctx context.Context, rabbit *messaging.RabbitMQ, ch *amqp.Channel, store *storage.RiskStore) {
        messages, err := rabbit.ConsumeWithQoS(ch, constants.QueueRiskIntents, 10)
        if err != nil {
                log.Printf("Intent worker error: %v", err)
                return
        }

        for {
                select {
                case <-ctx.Done():
                        return
                case msg, ok := <-messages:
                        if !ok {
                                log.Println("Intent worker: channel closed (connection lost). Stopping.")
                                return
                        }
                        handleIntent(ctx, rabbit, ch, store, msg)
                }
        }
}

func handleIntent(
        ctx context.Context,
        rabbit *messaging.RabbitMQ,
        ch *amqp.Channel,
        store *storage.RiskStore,
        msg amqp.Delivery,
) {
        env, err := events.Unwrap(msg.Body)
        if err != nil {
                log.Printf("Failed to unwrap envelope: %v", err)
                _ = msg.Nack(false, false)
                return
        }

        var intent events.OrderIntent
        if err := env.Unpack(&intent); err != nil {
                log.Printf("[Trace: %s] Failed to unpack OrderIntent: %v", env.TraceID, err)
                _ = msg.Nack(false, false)
                return
        }

        // An empty intent ID would make every such intent collide on the same
        // inbox key — treat it as poison, not as an intent.
        if intent.ID == "" {
                log.Printf("[Trace: %s] [Risk-Intent] Intent has no ID — discarding as poison.", env.TraceID)
                _ = msg.Nack(false, false)
                return
        }

        // Static validation (shared with the position service — one definition
        // of "valid order shape" so the two books cannot diverge on it).
        if verr := events.ValidateOrder(intent.Side, intent.Quantity, intent.Price); verr != nil {
                log.Printf("[Trace: %s] [Risk-Intent] REJECTED (invalid): intent [%s]: %v", env.TraceID, intent.ID, verr)
                _ = msg.Nack(false, false)
                return
        }

        // Static sanity limits — pure functions of the intent, no state needed.
        notional := intent.Price.Mul(intent.Quantity)
        if intent.Quantity.GreaterThan(MaxOrderQuantity) || notional.GreaterThan(MaxNotionalValue) {
                log.Printf("[Trace: %s] [Risk-Intent] REJECTED (sanity): intent [%s] qty=%s notional=%s",
                        env.TraceID, intent.ID, intent.Quantity, notional)
                _ = msg.Ack(false)
                return
        }

        // Deterministic OrderID: re-evaluating the same intent (crash before
        // publish, redelivery) converges on the SAME order instead of minting
        // a second one. Execution derives its ExecutionID from the OrderID the
        // same way, so the whole pipeline is convergent under replay.
        order := events.OrderCreated{
                OrderID:  uuid.NewSHA1(uuid.NameSpaceURL, []byte("order:"+intent.ID)).String(),
                SignalID: intent.SignalID,
                Symbol:   intent.Symbol,
                Side:     intent.Side,
                Quantity: intent.Quantity,
                Price:    intent.Price,
                Time:     time.Now().UnixMilli(),
        }

        decision, committed, err := store.ApproveAndReserve(ctx, intent, order, MaxPositionQuantity)
        if err != nil {
                log.Printf("[Trace: %s] [Risk-Intent] Store error, requeueing: %v", env.TraceID, err)
                _ = msg.Nack(false, true)
                return
        }
        // The store stamps the attempt every publish of this order must carry
        // (1 on first approval, bumped on every outbox replay).
        if committed != nil {
                order = *committed
        }

        switch decision {
        case storage.DecisionRejected:
                log.Printf("[Trace: %s] [Risk-Intent] REJECTED: projected position would breach limit %s",
                        env.TraceID, MaxPositionQuantity.StringFixed(4))
                _ = msg.Ack(false)
                return

        case storage.DecisionRetired:
                // Outbox replay for an order that is no longer live: it filled, or a
                // dead-letter released its reservation. Re-publishing would mint an
                // order nobody reserved (its capacity was re-spent or settled). The
                // locally built OrderID is deterministic from the intent, so it names
                // the stored order for the log.
                log.Printf("[Trace: %s] [Risk-Intent] RETIRED: intent [%s] re-delivered; order [%s] is no longer live (filled or dead-letter-released) — acknowledging without re-publishing",
                        env.TraceID, intent.ID, order.OrderID)
                _ = msg.Ack(false)
                return

        case storage.DecisionDuplicate:
                // Outbox replay: this intent was approved before but the publish
                // never completed (crash after COMMIT). Re-publish the stored order
                // with its bumped attempt; execution dedups on the deterministic
                // OrderID, so even a double publish is harmless.
                log.Printf("[Trace: %s] [Risk-Intent] REPLAY: re-publishing stored order [%s] (attempt %d) for intent [%s]",
                        env.TraceID, order.OrderID, order.Attempt, intent.ID)

        default: // DecisionApproved
                log.Printf("[Trace: %s] [Risk-Intent] APPROVED & RESERVED: order [%s] (attempt %d) for intent [%s]",
                        env.TraceID, order.OrderID, order.Attempt, intent.ID)
        }

        // Both Approved and Duplicate publish (Duplicate = outbox replay).
        body, err := events.Wrap(events.EventTypeOrderCreated, env.TraceID, order)
        if err != nil {
                // The approval is already committed; requeue and let the redelivery
                // replay it from the inbox. Never release the reservation here.
                log.Printf("[Trace: %s] [Risk-Intent] Wrap failed, requeueing for replay: %v", env.TraceID, err)
                _ = msg.Nack(false, true)
                return
        }

        // The TTL is the reservation's lease on life: if execution cannot
        // take the order within it, the broker dead-letters it and the
        // dead-letter worker releases the reservation — capacity returns
        // only when the order is provably dead, never while it is queued.
        if err := rabbit.PublishPersistentWithTTL(
                ch,
                constants.ExchangeOrders,
                constants.RoutingKeyOrderCreated+order.Symbol,
                body,
                constants.OrderCreatedTTLMillis,
        ); err != nil {
                // Do NOT release: the reservation and outbox row are committed, and
                // the redelivery replays the stored order from the inbox.
                log.Printf("[Trace: %s] [Risk-Intent] Publish failed, requeueing for replay: %v", env.TraceID, err)
                _ = msg.Nack(false, true)
                return
        }

        _ = msg.Ack(false)
}

func runOrderLifecycleWorker(ctx context.Context, rabbit *messaging.RabbitMQ, ch *amqp.Channel, store *storage.RiskStore) {
        messages, err := rabbit.ConsumeWithQoS(ch, constants.QueueRiskOrderLifecycle, 50)
        if err != nil {
                log.Printf("Lifecycle worker error: %v", err)
                return
        }

        for {
                select {
                case <-ctx.Done():
                        return
                case msg, ok := <-messages:
                        if !ok {
                                log.Println("Lifecycle worker: channel closed (connection lost). Stopping.")
                                return
                        }
                        handleLifecycle(ctx, store, msg)
                }
        }
}

func handleLifecycle(ctx context.Context, store *storage.RiskStore, msg amqp.Delivery) {
        env, err := events.Unwrap(msg.Body)
        if err != nil {
                log.Printf("Failed to unwrap envelope: %v", err)
                _ = msg.Nack(false, false)
                return
        }

        switch env.EventType {
        case events.EventTypeOrderSubmitted:
                var submitted events.OrderSubmitted
                if err := env.Unpack(&submitted); err != nil {
                        // Previously swallowed silently — poison must at least log.
                        log.Printf("[Trace: %s] [Risk-Lifecycle] Malformed OrderSubmitted: %v", env.TraceID, err)
                        _ = msg.Nack(false, false)
                        return
                }
                found, err := store.MarkSubmitted(ctx, submitted.OrderID)
                if err != nil {
                        log.Printf("[Trace: %s] [Risk-Lifecycle] Store error on SUBMITTED [%s], requeueing: %v",
                                env.TraceID, submitted.OrderID, err)
                        _ = msg.Nack(false, true)
                        return
                }
                if !found {
                        log.Printf("[Trace: %s] [Risk-Lifecycle] Order [%s] SUBMITTED (ExecID: %s) — no live reservation (already filled or released via dead-letter)",
                                env.TraceID, submitted.OrderID, submitted.ExecutionID)
                } else {
                        log.Printf("[Trace: %s] [Risk-Lifecycle] Order [%s] confirmed SUBMITTED at exchange (ExecID: %s)",
                                env.TraceID, submitted.OrderID, submitted.ExecutionID)
                }
                _ = msg.Ack(false)

        case events.EventTypeOrderFilled:
                var fill events.OrderFilled
                if err := env.Unpack(&fill); err != nil {
                        log.Printf("[Trace: %s] [Risk-Lifecycle] Malformed OrderFilled: %v", env.TraceID, err)
                        _ = msg.Nack(false, false)
                        return
                }
                if fill.ExecutionID == "" {
                        log.Printf("[Trace: %s] [Risk-Lifecycle] Fill has no ExecutionID — discarding as poison.", env.TraceID)
                        _ = msg.Nack(false, false)
                        return
                }
                if err := events.ValidateOrder(fill.Side, fill.Quantity, fill.Price); err != nil {
                        log.Printf("[Trace: %s] [Risk-Lifecycle] Invalid fill [%s]: %v", env.TraceID, fill.ExecutionID, err)
                        _ = msg.Nack(false, false)
                        return
                }
                applied, err := store.ApplyFill(ctx, fill)
                if err != nil {
                        log.Printf("[Trace: %s] [Risk-Lifecycle] Store error on fill [%s], requeueing: %v",
                                env.TraceID, fill.ExecutionID, err)
                        _ = msg.Nack(false, true)
                        return
                }
                if applied {
                        log.Printf("[Trace: %s] [Risk-Lifecycle] Order [%s] FILLED. Reservation released.", env.TraceID, fill.OrderID)
                } else {
                        log.Printf("[Trace: %s] [Risk-Lifecycle] Duplicate fill [%s] skipped.", env.TraceID, fill.ExecutionID)
                }
                _ = msg.Ack(false)

        case events.EventTypeBarrier:
                // Gate round-trip: a dead-letter or deferred-release
                // worker is waiting for this id. Reaching this case
                // proves every message delivered ahead of the barrier
                // has been handled — that is the whole point of the
                // barrier.
                barriers.notify(env.TraceID)
                _ = msg.Ack(false)

        default:
                _ = msg.Ack(false)
        }
}

func runDeadLetterWorker(ctx context.Context, rabbit *messaging.RabbitMQ, ch *amqp.Channel, store *storage.RiskStore) {
        messages, err := rabbit.ConsumeWithQoS(ch, constants.QueueExecutionDeadLetters, 10)
        if err != nil {
                log.Printf("Dead-letter worker error: %v", err)
                return
        }

        for {
                select {
                case <-ctx.Done():
                        return
                case msg, ok := <-messages:
                        if !ok {
                                log.Println("Dead-letter worker: channel closed (connection lost). Stopping.")
                                return
                        }
                        handleDeadLetter(ctx, rabbit, store, ch, msg)
                }
        }
}

// handleDeadLetter consumes the ORIGINAL OrderCreated bytes the broker
// dead-lettered from execution.orders: TTL expiry (the order never got
// executed in time — execution down or backlog) or execution's
// poison-drop. Most dead-lettered orders can never fill, so their
// reservations are released — but not unconditionally: the order may
// have been consumed and filled before an unacked crash re-queued and
// expired it (delivery XOR expiry does not hold), and the dead-letter
// may be stale relative to a newer replayed copy. ReleaseReservation
// decides; the barrier gate below gives it an up-to-date view first
// (and a SUBMITTED outcome parks a deferred release instead of leaving
// the row stuck). Risk encoded this payload itself, so a decode failure
// should be impossible; if it happens anyway the message is dropped as
// unrecoverable garbage — never redelivered.
func handleDeadLetter(ctx context.Context, rabbit *messaging.RabbitMQ, store *storage.RiskStore, ch *amqp.Channel, msg amqp.Delivery) {
        env, err := events.Unwrap(msg.Body)
        if err != nil {
                log.Printf("Failed to unwrap dead-letter: %v", err)
                _ = msg.Nack(false, false)
                return
        }

        if env.EventType != events.EventTypeOrderCreated {
                // The dead-letter queue is fed exclusively by execution.orders;
                // anything else is unexpected but carries no releaseable order.
                log.Printf("[Trace: %s] [Risk-DeadLetter] Unexpected event type %q — discarding", env.TraceID, env.EventType)
                _ = msg.Ack(false)
                return
        }

        var order events.OrderCreated
        if err := env.Unpack(&order); err != nil {
                // Risk minted this payload; failing to decode our own bytes
                // means it is unrecoverable garbage — drop, never redeliver.
                log.Printf("[Trace: %s] [Risk-DeadLetter] Malformed OrderCreated: %v", env.TraceID, err)
                _ = msg.Nack(false, false)
                return
        }

        attempt := order.Attempt
        if attempt < 1 {
                // Legacy OrderCreated minted before attempts existed; the
                // migration backfilled every live reservation to attempt 1.
                attempt = 1
        }

        // Barrier gate: if execution ever consumed this order, its
        // OrderSubmitted was confirmed before any crash that could
        // produce this dead-letter, so it is already enqueued in
        // risk.orders. Round-trip a barrier through that queue so the
        // release decides against SUBMITTED-or-gone instead of releasing
        // a reservation whose fill is still queued (or shadowed in the
        // lifecycle consumer's prefetch window). An unacked crash
        // re-queues a past-TTL message whose expiry is preserved —
        // delivery XOR expiry does not hold — so a TTL dead-letter alone
        // is never proof the order did not fill.
        if gerr := waitForLifecycleQuiescent(ctx, rabbit, ch); gerr != nil {
                // Never release blind: the queue's state is unproven, and
                // the store's attempt + status guards alone cannot see a
                // queued or shadowed fill for this very order. Requeue the
                // dead-letter — each redelivery retries the gate, and a
                // gate that keeps failing means the lifecycle pipeline
                // itself is broken, which the worker-exit cancellation
                // escalates.
                log.Printf("[Trace: %s] [Risk-DeadLetter] Barrier gate failed for order [%s]: %v — requeueing (release retried on redelivery)",
                        env.TraceID, order.OrderID, gerr)
                _ = msg.Nack(false, true)
                return
        }

        outcome, err := store.ReleaseReservation(ctx, order.OrderID, attempt)
        if err != nil {
                log.Printf("[Trace: %s] [Risk-DeadLetter] Store error on order [%s], requeueing: %v",
                        env.TraceID, order.OrderID, err)
                _ = msg.Nack(false, true)
                return
        }
        switch outcome {
        case storage.ReleaseReleased:
                log.Printf("[Trace: %s] [Risk-DeadLetter] Order [%s] (attempt %d) dead-lettered (expired or poison) — reservation released",
                        env.TraceID, order.OrderID, attempt)
        case storage.ReleaseSubmitted:
                // The fill may still be in flight (queued or shadowed), so
                // the release is neither done now nor refused forever:
                // park it durably and let the deferred-release worker
                // retire it once the grace elapsed and the barrier
                // proves the queue quiet — the recovery for the
                // fail-closed edge where an execution killed between
                // Submitted and Fill past TTL used to leave this row
                // stuck until reset.
                dueAt := time.Now().Add(time.Duration(constants.SubmittedReleaseGraceMillis) * time.Millisecond)
                if derr := store.DeferSubmittedRelease(ctx, order.OrderID, attempt, dueAt); derr != nil {
                        log.Printf("[Trace: %s] [Risk-DeadLetter] Store error parking deferred release for order [%s], requeueing: %v",
                                env.TraceID, order.OrderID, derr)
                        _ = msg.Nack(false, true)
                        return
                }
                log.Printf("[Trace: %s] [Risk-DeadLetter] Order [%s] was SUBMITTED before its dead-letter — release parked until %s (deferred-release worker retires it once the queue is provably quiet and the grace elapsed)",
                        env.TraceID, order.OrderID, dueAt.Format(time.RFC3339))
        case storage.ReleaseStaleAttempt:
                log.Printf("[Trace: %s] [Risk-DeadLetter] Dead-letter for order [%s] attempt %d is stale — a newer attempt's copy is live; reservation kept",
                        env.TraceID, order.OrderID, attempt)
        default: // ReleaseNoMatch
                log.Printf("[Trace: %s] [Risk-DeadLetter] Dead-letter for order [%s] with no live reservation (already filled or released) — ignoring",
                        env.TraceID, order.OrderID)
        }
        _ = msg.Ack(false)
}

// waitForLifecycleQuiescent proves risk.orders quiescent by round-trip:
// it publishes a lifecycle.barrier message straight into the queue (the
// default exchange routes a routing key equal to the queue name 1:1) and
// waits for the lifecycle worker to report it processed. That worker is
// the queue's only consumer and handles deliveries serially and in
// order, so a processed barrier proves every message published before
// it — ready, unacked-and-pushed into the prefetch window, or
// mid-handling — has been applied. A queue-depth poll can never say
// that (DeclareOk counts only broker-side ready messages), and waiting
// for global emptiness starves under continuous traffic; the barrier
// does neither.
//
// It returns nil once the queue is proven quiet, or an error when the
// barrier cannot round-trip within LifecycleBarrierTimeoutMillis
// (lifecycle worker gone or wedged, or a backlog deeper than the
// deadline). Callers must NOT release on that error: the queue's state
// is unproven — the guards alone cannot see a queued or shadowed fill.
func waitForLifecycleQuiescent(ctx context.Context, rabbit *messaging.RabbitMQ, ch *amqp.Channel) error {
        id := "barrier-" + uuid.NewString()
        done := barriers.register(id)
        defer barriers.unregister(id)

        body, err := events.Wrap(events.EventTypeBarrier, id, struct{}{})
        if err != nil {
                return fmt.Errorf("wrap barrier: %w", err)
        }
        if err := rabbit.PublishPersistent(ch, "", constants.QueueRiskOrderLifecycle, body); err != nil {
                return fmt.Errorf("publish barrier into %s: %w", constants.QueueRiskOrderLifecycle, err)
        }

        timeout := time.Duration(constants.LifecycleBarrierTimeoutMillis) * time.Millisecond
        select {
        case <-done:
                return nil
        case <-ctx.Done():
                return fmt.Errorf("barrier %s abandoned: %w", id, ctx.Err())
        case <-time.After(timeout):
                return fmt.Errorf("barrier %s did not round-trip within %s — the lifecycle worker is not consuming %s (backlog past the deadline, or its channel died)",
                        id, timeout, constants.QueueRiskOrderLifecycle)
        }
}

// runDeferredReleaseWorker retires parked SUBMITTED releases: every
// DeferredReleaseScanMillis it scans for parks whose grace elapsed,
// proves the lifecycle queue quiet with a barrier, and releases them
// (ReleaseSubmittedReservation). Parks are durable, so a risk crash or
// restart loses nothing — the next boot picks them up on the first scan.
func runDeferredReleaseWorker(ctx context.Context, rabbit *messaging.RabbitMQ, store *storage.RiskStore) {
        ch, err := rabbit.ChannelWithConfirm()
        if err != nil {
                log.Printf("Deferred-release worker error: %v", err)
                return
        }
        defer ch.Close()

        // This worker consumes nothing, so unlike the other three it never
        // sees its channel's death as a closed delivery channel: its only
        // broker interaction is the barrier publish, which on a closed
        // channel fails fast with ErrClosed forever. Watch the channel so a
        // close exits this worker instead — the worker-exit cancellation
        // restarts the process, the durable parks survive the restart, and
        // the next boot retires them on its first scan. Buffered(1): the
        // library's single notification can never block, even if it fires
        // mid-scan (amqp091-go delivers it from a background goroutine when
        // the listener is full, and it closes the listener chan on final
        // teardown, so abnormal and graceful closes both wake the select
        // below).
        chClosed := ch.NotifyClose(make(chan *amqp.Error, 1))

        scanEvery := time.Duration(constants.DeferredReleaseScanMillis) * time.Millisecond
        tick := time.NewTicker(scanEvery)
        defer tick.Stop()

        for {
                releaseDueDeferred(ctx, rabbit, ch, store)
                select {
                case <-ctx.Done():
                        return
                case e := <-chClosed:
                        log.Printf("Deferred-release worker: channel closed (%v) — stopping so the supervisor restarts the process; the durable parks retire on the next boot's first scan.", e)
                        return
                case <-tick.C:
                }
        }
}

func releaseDueDeferred(ctx context.Context, rabbit *messaging.RabbitMQ, ch *amqp.Channel, store *storage.RiskStore) {
        due, err := store.DueDeferredReleases(ctx, time.Now())
        if err != nil {
                log.Printf("[Risk-Deferred] Scan error: %v", err)
                return
        }
        for _, d := range due {
                if gerr := waitForLifecycleQuiescent(ctx, rabbit, ch); gerr != nil {
                        // The gate's health is a property of the queue, not
                        // of this row: skip the rest of the scan and retry
                        // next tick. The parks stay — they are durable.
                        log.Printf("[Risk-Deferred] Barrier gate failed — retrying parked releases next scan: %v", gerr)
                        return
                }
                outcome, err := store.ReleaseSubmittedReservation(ctx, d.OrderID, d.Attempt)
                if err != nil {
                        log.Printf("[Risk-Deferred] Store error releasing order [%s] (attempt %d), retrying next scan: %v",
                                d.OrderID, d.Attempt, err)
                        continue
                }
                switch outcome {
                case storage.ReleaseReleased:
                        log.Printf("[Risk-Deferred] Order [%s] (attempt %d) was SUBMITTED, dead-lettered past TTL and never filled — reservation released after grace",
                                d.OrderID, d.Attempt)
                case storage.ReleaseNoMatch:
                        log.Printf("[Risk-Deferred] Order [%s] (attempt %d) filled before its deferred release — park retired, nothing to do",
                                d.OrderID, d.Attempt)
                default: // ReleaseStaleAttempt
                        log.Printf("[Risk-Deferred] Deferred release for order [%s] (attempt %d) is stale — a newer attempt owns the reservation; park retired",
                                d.OrderID, d.Attempt)
                }
        }
}
