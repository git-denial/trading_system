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

	"trading-system/constants"
	"trading-system/internal/messaging"
	"trading-system/pkg/events"
)

// Risk limits
const (
	MaxOrderQuantity    = 1.0     // Max quantity per single order
	MaxNotionalValue    = 50000.0 // Max $ value per single order
	MaxPositionQuantity = 0.2     // Max cumulative inventory holding per symbol
)

// In-memory thread-safe position store
type AccountState struct {
	mu        sync.RWMutex
	positions map[string]float64
}

func main() {
	// 1. Setup graceful shutdown context
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// 2. Connect to RabbitMQ
	rabbit, err := messaging.NewRabbitMQ()
	if err != nil {
		log.Fatalf("Risk engine failed to connect to RabbitMQ: %v", err)
	}
	defer rabbit.Close()

	// 3. Open dedicated channels for each worker
	orderCh, err := rabbit.ChannelWithConfirm()
	if err != nil {
		log.Fatalf("Failed to open order channel: %v", err)
	}
	defer orderCh.Close()

	posCh, err := rabbit.Channel()
	if err != nil {
		log.Fatalf("Failed to open position channel: %v", err)
	}
	defer posCh.Close()

	state := &AccountState{
		positions: make(map[string]float64),
	}

	var wg sync.WaitGroup

	// -------------------------------------------------------------
	// GOROUTINE 1: Position Tracker Worker
	// -------------------------------------------------------------
	wg.Add(1)
	go func() {
		defer wg.Done()
		runPositionWorker(ctx, rabbit, posCh, state)
	}()

	// -------------------------------------------------------------
	// GOROUTINE 2: Order Intent Evaluator Worker
	// -------------------------------------------------------------
	wg.Add(1)
	go func() {
		defer wg.Done()
		runIntentWorker(ctx, rabbit, orderCh, state)
	}()

	log.Println("Risk engine started with 2 workers. Press Ctrl+C to stop.")

	// Wait for shutdown signal
	<-ctx.Done()
	log.Println("Shutdown signal received. Waiting for workers to finish...")

	// Close channels to unblock message delivery channels
	_ = orderCh.Close()
	_ = posCh.Close()

	wg.Wait()
	log.Println("Risk engine stopped cleanly.")
}

// ---------------------------------------------------------------------
// Worker 1: Consumes position updates and updates internal inventory
// ---------------------------------------------------------------------
func runPositionWorker(
	ctx context.Context,
	rabbit *messaging.RabbitMQ,
	ch *amqp.Channel,
	state *AccountState,
) {
	messages, err := rabbit.ConsumeWithQoS(ch, constants.QueueRiskPositions, 50)
	if err != nil {
		log.Printf("Position worker error: %v", err)
		return
	}

	log.Println("✔ Position Worker active: consuming risk.positions")

	for {
		select {
		case <-ctx.Done():
			log.Println("Position Worker exiting...")
			return
		case msg, ok := <-messages:
			if !ok {
				return
			}

			env, err := events.Unwrap(msg.Body)
			if err != nil {
				_ = msg.Nack(false, false)
				continue
			}

			var posUpdate events.PositionUpdated
			if err := env.Unpack(&posUpdate); err != nil {
				_ = msg.Nack(false, false)
				continue
			}

			state.mu.Lock()
			state.positions[posUpdate.Symbol] = posUpdate.Quantity
			currentQty := state.positions[posUpdate.Symbol]
			state.mu.Unlock()

			log.Printf("[Trace: %s] [Position Worker] %s inventory updated = %.4f",
				env.TraceID, posUpdate.Symbol, currentQty)

			_ = msg.Ack(false)
		}
	}
}

// ---------------------------------------------------------------------
// Worker 2: Consumes order intents, validates risk, approves orders
// ---------------------------------------------------------------------
func runIntentWorker(
	ctx context.Context,
	rabbit *messaging.RabbitMQ,
	ch *amqp.Channel,
	state *AccountState,
) {
	messages, err := rabbit.ConsumeWithQoS(ch, constants.QueueRiskIntents, 10)
	if err != nil {
		log.Printf("Intent worker error: %v", err)
		return
	}

	log.Println("✔ Intent Worker active: consuming risk.intents")

	for {
		select {
		case <-ctx.Done():
			log.Println("Intent Worker exiting...")
			return
		case msg, ok := <-messages:
			if !ok {
				return
			}

			env, err := events.Unwrap(msg.Body)
			if err != nil {
				log.Printf("Failed to unwrap envelope: %v", err)
				_ = msg.Nack(false, false)
				continue
			}

			var intent events.OrderIntent
			if err := env.Unpack(&intent); err != nil {
				log.Printf("Failed to unpack OrderIntent: %v", err)
				_ = msg.Nack(false, false)
				continue
			}

			// 1. Basic sanity checks
			notional := intent.Price * intent.Quantity
			if intent.Quantity <= 0 || intent.Price <= 0 ||
				intent.Quantity > MaxOrderQuantity || notional > MaxNotionalValue {
				log.Printf("[Trace: %s] [Intent Worker] Risk REJECTED intent [%s]", env.TraceID, intent.ID)
				_ = msg.Ack(false)
				continue
			}

			// 2. Cumulative Position Limit Check
			state.mu.RLock()
			currentPos := state.positions[intent.Symbol]
			state.mu.RUnlock()

			projectedPos := currentPos + intent.Quantity
			if intent.Side == "SELL" {
				projectedPos = currentPos - intent.Quantity
			}

			if projectedPos > MaxPositionQuantity {
				log.Printf("[Trace: %s] [Intent Worker] REJECTED: projected %.4f exceeds limit %.4f",
					env.TraceID, projectedPos, MaxPositionQuantity)
				_ = msg.Ack(false)
				continue
			}

			// 3. Approved: Publish OrderCreated
			order := events.OrderCreated{
				OrderID:  uuid.NewString(),
				SignalID: intent.SignalID,
				Symbol:   intent.Symbol,
				Side:     intent.Side,
				Quantity: intent.Quantity,
				Price:    intent.Price,
				Time:     time.Now().UnixMilli(),
			}

			body, err := events.Wrap(events.EventTypeOrderCreated, env.TraceID, order)
			if err != nil {
				_ = msg.Nack(false, false)
				continue
			}

			err = rabbit.PublishPersistent(
				ch,
				constants.ExchangeOrders,
				constants.RoutingKeyOrderCreated+order.Symbol,
				body,
			)
			if err != nil {
				log.Printf("Failed to publish approved order: %v", err)
				_ = msg.Nack(false, true)
				continue
			}

			log.Printf("[Trace: %s] [Intent Worker] APPROVED: Order [%s] for intent [%s]",
				env.TraceID, order.OrderID, intent.ID)

			_ = msg.Ack(false)
		}
	}
}
