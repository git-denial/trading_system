package main

import (
	"log"
	"time"

	"github.com/google/uuid"

	"trading-system/constants"
	"trading-system/internal/messaging"
	"trading-system/pkg/events"
)

func main() {
	rabbit, err := messaging.NewRabbitMQ()
	if err != nil {
		log.Fatalf("Execution engine failed to connect: %v", err)
	}
	defer rabbit.Close()

	ch, err := rabbit.ChannelWithConfirm()
	if err != nil {
		log.Fatalf("Failed to open channel with confirms: %v", err)
	}
	defer ch.Close()

	messages, err := rabbit.ConsumeWithQoS(ch, constants.QueueExecutionOrders, 5)
	if err != nil {
		log.Fatalf("Failed to consume execution orders: %v", err)
	}

	log.Println("Execution engine started. Waiting for approved orders...")

	for message := range messages {
		env, err := events.Unwrap(message.Body)
		if err != nil {
			log.Printf("Failed to unwrap envelope: %v", err)
			_ = message.Nack(false, false)
			continue
		}

		var order events.OrderCreated
		if err := env.Unpack(&order); err != nil {
			log.Printf("Failed to unpack OrderCreated: %v", err)
			_ = message.Nack(false, false)
			continue
		}

		executionID := uuid.NewString()

		// 1. Publish OrderSubmitted
		submitted := events.OrderSubmitted{
			OrderID:     order.OrderID,
			ExecutionID: executionID,
			Symbol:      order.Symbol,
			Time:        time.Now().UnixMilli(),
		}
		submittedBody, err := events.Wrap(events.EventTypeOrderSubmitted, env.TraceID, submitted)

		if err != nil {
			log.Printf("[Trace: %s] Failed to wrap OrderSubmitted: %v", env.TraceID, err)
			_ = message.Nack(false, false)
			continue
		}

		err = rabbit.PublishPersistent(
			ch,
			constants.ExchangeOrders,
			constants.RoutingKeyOrderSubmitted+order.Symbol,
			submittedBody,
		)


		if err != nil {
			log.Printf("[Trace: %s] Failed to publish OrderSubmitted: %v", env.TraceID, err)
			_ = message.Nack(false, true)
			continue
		}
		// Simulate matching engine latency
		time.Sleep(10 * time.Millisecond)

		// 2. Publish OrderFilled
		filled := events.OrderFilled{
			OrderID:     order.OrderID,
			ExecutionID: executionID,
			Symbol:      order.Symbol,
			Side:        order.Side,
			Quantity:    order.Quantity,
			Price:       order.Price,
			Time:        time.Now().UnixMilli(),
		}

		fillBody, err := events.Wrap(events.EventTypeOrderFilled, env.TraceID, filled)
		if err != nil {
			log.Printf("[Trace: %s] Failed to wrap OrderFilled: %v", env.TraceID, err)
			_ = message.Nack(false, false)
			continue
		}

                log.Printf("[Trace: %s] EXECUTION COMPLETE: [%s] %s %s @ %s", env.TraceID, filled.OrderID, filled.Side, filled.Quantity.StringFixed(4), filled.Price.StringFixed(2))

		err = rabbit.PublishPersistent(
			ch,
			constants.ExchangeFills,
			constants.RoutingKeyOrderFilled,
			fillBody,
		)
		if err != nil {
			log.Printf("[Trace: %s] Failed to publish fill: %v", env.TraceID, err)
			_ = message.Nack(false, true)
			continue
		}

		_ = message.Ack(false)
	}
}
