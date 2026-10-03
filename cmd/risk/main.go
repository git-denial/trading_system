package main

import (
	"log"
	"time"

	"github.com/google/uuid"

	"trading-system/constants"
	"trading-system/internal/messaging"
	"trading-system/pkg/events"
)

// Risk limits
const (
	MaxOrderQuantity = 1.0      // Maximum contracts/coins per order
	MaxNotionalValue = 50000.0 // Maximum $ value per order (Price * Quantity)
)

func main() {
	// 1. Connect to RabbitMQ using centralized config/defaults
	rabbit, err := messaging.NewRabbitMQ()
	if err != nil {
		log.Fatalf("Risk engine failed to connect to RabbitMQ: %v", err)
	}
	defer rabbit.Close()

	// 2. Open a channel with Publisher Confirms enabled
	ch, err := rabbit.ChannelWithConfirm()
	if err != nil {
		log.Fatalf("Failed to open channel with confirms: %v", err)
	}
	defer ch.Close()

	// 3. Start consuming intents with a prefetch limit (QoS = 10)
	messages, err := rabbit.ConsumeWithQoS(
		ch,
		constants.QueueRiskIntents,
		10,
	)
	if err != nil {
		log.Fatalf("Failed to consume risk intents: %v", err)
	}

	log.Println("Risk engine started")
	log.Println("Waiting for order intents...")

	for message := range messages {

		env, err := events.Unwrap(message.Body)
		if err != nil {
			log.Printf("Failed to unwrap envelope: %v", err)
			_ = message.Nack(false, false)
			continue
		}
		// -------------------------------------------------------------
		// 1. Decode incoming OrderIntent
		// -------------------------------------------------------------
		var intent events.OrderIntent
		if err := env.Unpack(&intent); err != nil {
			log.Printf("Failed to decode order intent: %v", err)
			_ = message.Nack(false, false)
			continue
		}

		log.Printf("[Trace: %s] Evaluating Intent [%s]: %s %s %.4f @ %.2f",env.TraceID, intent.ID, intent.Side, intent.Symbol, intent.Quantity, intent.Price)


		// -------------------------------------------------------------
		// 2. Pre-Trade Risk Checks
		// -------------------------------------------------------------
		notional := intent.Price * intent.Quantity

		// Check A: Basic sanity checks
		if intent.Quantity <= 0 || intent.Price <= 0 {
			log.Printf("[Trace: %s] Risk REJECTED intent [%s]", env.TraceID, intent.ID)
			_ = message.Ack(false)
			continue
		}

		// Check B: Max quantity threshold
		if intent.Quantity > MaxOrderQuantity {
			log.Printf(
				"Risk REJECTED [%s]: quantity %.4f exceeds max limit %.4f",
				intent.ID,
				intent.Quantity,
				MaxOrderQuantity,
			)
			_ = message.Ack(false)
			continue
		}

		// Check C: Notional exposure threshold (Price * Quantity)
		if notional > MaxNotionalValue {
			log.Printf(
				"Risk REJECTED [%s]: notional $%.2f exceeds max limit $%.2f",
				intent.ID,
				notional,
				MaxNotionalValue,
			)
			_ = message.Ack(false)
			continue
		}

		// -------------------------------------------------------------
		// 3. Risk APPROVED: Mint official firm OrderCreated event
		// -------------------------------------------------------------
		orderID := uuid.NewString()

		order := events.OrderCreated{
			OrderID:  orderID,
			SignalID: intent.SignalID,
			Symbol:   intent.Symbol,
			Side:     intent.Side,
			Quantity: intent.Quantity,
			Price:    intent.Price,
			Time:     time.Now().UnixMilli(),
		}

		body, err := events.Wrap(events.EventTypeOrderCreated, env.TraceID, order)
		if err != nil {
			log.Printf("Failed to wrap OrderCreated event: %v", err)
			_ = message.Nack(false, false)
			continue
		}

		// -------------------------------------------------------------
		// 4. Publish OrderCreated (Persistent + Wait for Publisher Confirm)
		// -------------------------------------------------------------
		err = rabbit.PublishPersistent(
			ch,
			constants.ExchangeOrders,
			constants.RoutingKeyOrderCreated+order.Symbol,
			body,
		)
		if err != nil {
			log.Printf("Failed to publish approved order to RabbitMQ: %v", err)
			// Requeue intent so it can be re-evaluated when the broker recovers
			_ = message.Nack(false, true)
			continue
		}

		log.Printf(
			"Risk APPROVED: Order created [%s] for intent [%s]: %s %s %.4f @ %.2f",
			order.OrderID,
			intent.ID,
			order.Side,
			order.Symbol,
			order.Quantity,
			order.Price,
		)

		// -------------------------------------------------------------
		// 5. Acknowledge incoming intent ONLY after outgoing order is confirmed
		// -------------------------------------------------------------

		log.Printf("[Trace: %s] Risk APPROVED: Order created [%s]", env.TraceID, order.OrderID)
		_ = message.Ack(false)

	}
}
