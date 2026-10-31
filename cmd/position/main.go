package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"trading-system/constants"
	"trading-system/internal/messaging"
	"trading-system/internal/storage"
	"trading-system/pkg/events"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// Persistent state: the fills inbox and the position ledger live in
	// SQLite now — a restart no longer forgets positions or dedup markers.
	db, err := storage.OpenDB(constants.DBPathPosition)
	if err != nil {
		log.Fatalf("Position service failed to open %s: %v", constants.DBPathPosition, err)
	}
	defer db.Close()

	store, err := storage.NewPositionStore(db)
	if err != nil {
		log.Fatalf("Failed to migrate position store: %v", err)
	}

	// Startup replay: state lives in the DB; this is a log line and a
	// corruption check, not a rebuild step.
	positions, err := store.LoadAll(ctx)
	if err != nil {
		log.Fatalf("Failed to load positions: %v", err)
	}
	for symbol, pos := range positions {
		log.Printf("Restored %s: qty=%s avg=%s realized=%s",
			symbol, pos.Quantity.StringFixed(4), pos.Average.StringFixed(2), pos.RealizedPnL.StringFixed(2))
	}

	rabbit, err := messaging.NewRabbitMQ()
	if err != nil {
		log.Fatalf("Position service failed to connect: %v", err)
	}
	defer rabbit.Close()

	ch, err := rabbit.ChannelWithConfirm()
	if err != nil {
		log.Fatalf("Failed to open channel with confirms: %v", err)
	}
	defer ch.Close()

	messages, err := rabbit.ConsumeWithQoS(ch, constants.QueuePositionFills, 10)
	if err != nil {
		log.Fatalf("Failed to consume execution fills: %v", err)
	}

	log.Println("Position tracker started. Waiting for order fills...")

	for {
		select {
		case <-ctx.Done():
			log.Println("Shutdown signal received. Exiting.")
			return
		case message, ok := <-messages:
			if !ok {
				// The broker closed the channel (connection lost). There is
				// no reconnect logic yet — exiting loudly beats hanging silently.
				log.Println("Fill channel closed (connection lost). Exiting.")
				return
			}
			handleFill(ctx, store, rabbit, ch, message)
		}
	}
}

// handleFill applies one fill via the transactional inbox and publishes
// the resulting snapshot. On duplicates it RE-PUBLISHES the current
// snapshot: the inbox row proves the state change is committed, but the
// previous attempt may have died before publishing — skipping here would
// lose the output event. PositionUpdated is a full snapshot, so
// re-publishing is idempotent by construction.
func handleFill(
	ctx context.Context,
	store *storage.PositionStore,
	rabbit *messaging.RabbitMQ,
	ch *amqp.Channel,
	message amqp.Delivery,
) {
	env, err := events.Unwrap(message.Body)
	if err != nil {
		log.Printf("Failed to unwrap envelope: %v", err)
		_ = message.Nack(false, false)
		return
	}

	var fill events.OrderFilled
	if err := env.Unpack(&fill); err != nil {
		log.Printf("[Trace: %s] Failed to unpack OrderFilled: %v", env.TraceID, err)
		_ = message.Nack(false, false)
		return
	}

	// An empty execution ID would make every such fill collide on the same
	// inbox key — treat it as poison, not as a fill.
	if fill.ExecutionID == "" {
		log.Printf("[Trace: %s] Fill has no ExecutionID — discarding as poison.", env.TraceID)
		_ = message.Nack(false, false)
		return
	}

	// Shared ingress validation: unknown sides / non-positive qty or price
	// are rejected here instead of being silently booked (e.g. as a no-op
	// update, which the old service published and Acked).
	if err := events.ValidateOrder(fill.Side, fill.Quantity, fill.Price); err != nil {
		log.Printf("[Trace: %s] Invalid fill [%s] rejected: %v", env.TraceID, fill.ExecutionID, err)
		_ = message.Nack(false, false)
		return
	}

	result, err := store.ApplyFillTx(ctx, fill)
	if err != nil {
		// Transient storage failure (busy, disk): requeue and retry whole.
		log.Printf("[Trace: %s] Failed to apply fill [%s], requeueing: %v", env.TraceID, fill.ExecutionID, err)
		_ = message.Nack(false, true)
		return
	}

	if !result.Applied {
		log.Printf("[Trace: %s] Duplicate fill [%s] — re-publishing current snapshot for %s.",
			env.TraceID, fill.ExecutionID, fill.Symbol)
	}

	update := events.PositionUpdated{
		Symbol:      fill.Symbol,
		Quantity:    result.Snapshot.Quantity,
		Average:     result.Snapshot.Average,
		RealizedPnL: result.Snapshot.RealizedPnL,
		Time:        time.Now().UnixMilli(),
	}
	updateBody, err := events.Wrap(events.EventTypePositionUpdated, env.TraceID, update)
	if err != nil {
		// State is committed; requeue so the redelivery replays via the inbox.
		log.Printf("[Trace: %s] Failed to wrap position update, requeueing: %v", env.TraceID, err)
		_ = message.Nack(false, true)
		return
	}

	if err := rabbit.PublishPersistent(
		ch,
		constants.ExchangePositions,
		constants.RoutingKeyPositionUpdate+fill.Symbol,
		updateBody,
	); err != nil {
		// The transaction is committed. Requeue: the redelivery hits the
		// inbox and re-publishes the snapshot. Do not try to roll back.
		log.Printf("[Trace: %s] Failed to publish position update, requeueing: %v", env.TraceID, err)
		_ = message.Nack(false, true)
		return
	}

	if result.Applied {
		log.Printf("[Trace: %s] Fill [%s %s %s @ %s] -> Position: %s @ %s | Fill PnL: $%s | Total Realized: $%s",
			env.TraceID, fill.Symbol, fill.Side,
			fill.Quantity.StringFixed(4), fill.Price.StringFixed(2),
			result.Snapshot.Quantity.StringFixed(4), result.Snapshot.Average.StringFixed(2),
			result.FillPnL.StringFixed(2), result.Snapshot.RealizedPnL.StringFixed(2))
	}
	_ = message.Ack(false)
}
