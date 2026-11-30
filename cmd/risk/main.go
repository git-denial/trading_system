package main

import (
        "context"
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

        deadLetterCh, err := rabbit.Channel()
        if err != nil {
                log.Fatalf("Failed to open dead-letter channel: %v", err)
        }
        defer deadLetterCh.Close()

        var wg sync.WaitGroup

        // WORKER 1: order intent evaluator (owns orderCh)
        wg.Add(1)
        go func() {
                defer wg.Done()
                runIntentWorker(ctx, rabbit, orderCh, store)
        }()

        // WORKER 2: order lifecycle tracker (owns lifecycleCh)
        wg.Add(1)
        go func() {
                defer wg.Done()
                runOrderLifecycleWorker(ctx, rabbit, lifecycleCh, store)
        }()

        // WORKER 3: dead-letter consumer — releases reservations for orders
        // the broker proved dead (TTL expiry, poison-drop). Shares the
        // *sql.DB; MaxOpenConns(1) serializes against the other workers.
        wg.Add(1)
        go func() {
                defer wg.Done()
                runDeadLetterWorker(ctx, rabbit, deadLetterCh, store)
        }()

        log.Println("Risk engine started: intent worker, lifecycle worker, dead-letter worker.")
        <-ctx.Done()
        log.Println("Shutdown signal received. Waiting for workers to finish...")
        wg.Wait()
        log.Println("Risk engine stopped cleanly.")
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

        decision, stored, err := store.ApproveAndReserve(ctx, intent, order, MaxPositionQuantity)
        if err != nil {
                log.Printf("[Trace: %s] [Risk-Intent] Store error, requeueing: %v", env.TraceID, err)
                _ = msg.Nack(false, true)
                return
        }

        switch decision {
        case storage.DecisionRejected:
                log.Printf("[Trace: %s] [Risk-Intent] REJECTED: projected position would breach limit %s",
                        env.TraceID, MaxPositionQuantity.StringFixed(4))
                _ = msg.Ack(false)
                return

        case storage.DecisionDuplicate:
                // Outbox replay: this intent was approved before but the publish
                // never completed (crash after COMMIT). Re-publish the stored
                // order; execution dedups on the deterministic OrderID, so even a
                // double publish is harmless.
                order = *stored
                log.Printf("[Trace: %s] [Risk-Intent] REPLAY: re-publishing stored order [%s] for intent [%s]",
                        env.TraceID, order.OrderID, intent.ID)

        default: // DecisionApproved
                log.Printf("[Trace: %s] [Risk-Intent] APPROVED & RESERVED: order [%s] for intent [%s]",
                        env.TraceID, order.OrderID, intent.ID)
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
                        handleDeadLetter(ctx, store, msg)
                }
        }
}

// handleDeadLetter consumes the ORIGINAL OrderCreated bytes the broker
// dead-lettered from execution.orders: TTL expiry (the order never got
// executed in time — execution down or backlog) or execution's
// poison-drop. Either way the order can never fill, so its reservation
// is released. Risk encoded this payload itself, so a decode failure
// should be impossible; if it happens anyway the message is dropped
// as unrecoverable garbage — never redelivered.
func handleDeadLetter(ctx context.Context, store *storage.RiskStore, msg amqp.Delivery) {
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

        released, err := store.ReleaseReservation(ctx, order.OrderID)
        if err != nil {
                log.Printf("[Trace: %s] [Risk-DeadLetter] Store error on order [%s], requeueing: %v",
                        env.TraceID, order.OrderID, err)
                _ = msg.Nack(false, true)
                return
        }
        if released {
                log.Printf("[Trace: %s] [Risk-DeadLetter] Order [%s] dead-lettered (expired or poison) — reservation released",
                        env.TraceID, order.OrderID)
        } else {
                log.Printf("[Trace: %s] [Risk-DeadLetter] Dead-letter for order [%s] with no live reservation (already filled or released) — ignoring",
                        env.TraceID, order.OrderID)
        }
        _ = msg.Ack(false)
}
