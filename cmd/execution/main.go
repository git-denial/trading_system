package main

import (
	"encoding/json"
	"log"
	"time"

	"github.com/google/uuid"

	"trading-system/constants"
	"trading-system/internal/messaging"
	"trading-system/pkg/events"
)

func main() {
	// 1. Connect to RabbitMQ using centralized config/defaults
	rabbit, err := messaging.NewRabbitMQ()
	if err != nil {
		log.Fatalf("Execution engine failed to connect to RabbitMQ: %v", err)
	}
	defer rabbit.Close()

	// 2. Open a channel with Publisher Confirms enabled
	ch, err := rabbit.ChannelWithConfirm()
	if err != nil {
		log.Fatalf("Failed to open channel with confirms: %v", err)
	}
	defer ch.Close()

	// 3. Strict prefetch limit (QoS = 5) to prevent order hoarding in RAM
	messages, err := rabbit.ConsumeWithQoS(
		ch,
		constants.QueueExecutionOrders,
		5,
	)
	if err != nil {
		log.Fatalf("Failed to consume execution orders: %v", err)
	}

	log.Println("Execution engine started")
	log.Println("Waiting for approved orders to execute...")

	for message := range messages {
		// -------------------------------------------------------------
		// 1. Decode incoming approved OrderCreated event
		// -------------------------------------------------------------
		var order events.OrderCreated
		if err := json.Unmarshal(message.Body, &order); err != nil {
			log.Printf("Failed to decode OrderCreated: %v", err)
			_ = message.Nack(false, false)
			continue
		}

		log.Printf(
			"Received approved order [%s]: %s %s %.4f @ %.2f (SignalID: %s)",
			order.OrderID,
			order.Side,
			order.Symbol,
			order.Quantity,
			order.Price,
			order.SignalID,
		)

		executionID := uuid.NewString()

		// -------------------------------------------------------------
		// 2. Publish OrderSubmitted (Order is resting on exchange book)
		// -------------------------------------------------------------
		submitted := events.OrderSubmitted{
			OrderID:     order.OrderID,
			ExecutionID: executionID,
			Symbol:      order.Symbol,
			Time:        time.Now().UnixMilli(),
		}

		submittedBody, err := json.Marshal(submitted)
		if err != nil {
			log.Printf("Failed to encode OrderSubmitted: %v", err)
		} else {
			// Transient publish (in-flight state notification)
			err = rabbit.Publish(
				ch,
				constants.ExchangeOrders,
				constants.RoutingKeyOrderSubmitted+order.Symbol,
				submittedBody,
			)
			if err != nil {
				log.Printf("Warning: failed to publish OrderSubmitted: %v", err)
			} else {
				log.Printf("Order SUBMITTED to exchange: orderID=%s execID=%s", submitted.OrderID, submitted.ExecutionID)
			}
		}

		// Simulate minor exchange/network matching latency (10ms)
		time.Sleep(10 * time.Millisecond)

		// -------------------------------------------------------------
		// 3. Publish OrderFilled (Trade execution report)
		// -------------------------------------------------------------
		filled := events.OrderFilled{
			OrderID:     order.OrderID,
			ExecutionID: executionID,
			Symbol:      order.Symbol,
			Side:        order.Side,
			Quantity:    order.Quantity,
			Price:       order.Price,
			Time:        time.Now().UnixMilli(),
		}

		fillBody, err := json.Marshal(filled)
		if err != nil {
			log.Printf("Failed to encode OrderFilled: %v", err)
			_ = message.Nack(false, false)
			continue
		}

		// Fills represent financial ledger items: Persistent + Wait for Confirm
		err = rabbit.PublishPersistent(
			ch,
			constants.ExchangeFills,
			constants.RoutingKeyOrderFilled,
			fillBody,
		)
		if err != nil {
			log.Printf("Failed to publish fill to RabbitMQ: %v", err)
			// Requeue order to retry execution
			_ = message.Nack(false, true)
			continue
		}

		log.Printf(
			"PAPER EXECUTION COMPLETE: [%s] %s %.4f %s @ %.2f (execID: %s)",
			filled.OrderID,
			filled.Side,
			filled.Quantity,
			filled.Symbol,
			filled.Price,
			filled.ExecutionID,
		)

		// -------------------------------------------------------------
		// 4. Acknowledge incoming order ONLY after fill is confirmed
		// -------------------------------------------------------------
		if err := message.Ack(false); err != nil {
			log.Printf("Failed to ack order: %v", err)
		}
	}
}
