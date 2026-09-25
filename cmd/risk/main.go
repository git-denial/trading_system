package main

import (
	"encoding/json"
	"log"
	"time"

	"trading-system/internal/messaging"
	"trading-system/pkg/events"
)

func main() {
	rabbit, err := messaging.NewRabbitMQ(
		"amqp://guest:guest@localhost:5672/",
	)
	if err != nil {
		log.Fatal(err)
	}
	defer rabbit.Close()

	ch, err := rabbit.Channel()
	if err != nil {
		log.Fatal(err)
	}
	defer ch.Close()

	if err := rabbit.DeclareExchange(ch, "signals"); err != nil {
		log.Fatal(err)
	}

	if err := rabbit.DeclareExchange(ch, "orders"); err != nil {
		log.Fatal(err)
	}

	queue, err := rabbit.DeclareQueue(
		ch,
		"risk.signals",
	)
	if err != nil {
		log.Fatal(err)
	}

	if err := rabbit.BindQueue(
		ch,
		queue.Name,
		"signals",
		"signal.*",
	); err != nil {
		log.Fatal(err)
	}

	messages, err := rabbit.Consume(
		ch,
		queue.Name,
	)
	if err != nil {
		log.Fatal(err)
	}

	log.Println("Risk engine started")
	log.Println("Waiting for trading signals...")

	for message := range messages {
		// 1. Decode incoming message payload
		var signal events.TradingSignal
		if err := json.Unmarshal(message.Body, &signal); err != nil {
			log.Printf("Failed to decode signal: %v", err)
			if err := message.Nack(false, false); err != nil {
				log.Printf("Failed to nack message: %v", err)
			}
			continue
		}

		log.Printf(
			"Received signal: %s %s %.4f @ %.2f",
			signal.Side,
			signal.Symbol,
			signal.Quantity,
			signal.Price,
		)

		// 2. Perform risk checks
		if signal.Quantity > 1.0 {
			log.Printf(
				"Risk rejected: quantity %.4f exceeds limit",
				signal.Quantity,
			)
			// Acknowledge rejected signal so it is consumed and removed from queue
			if err := message.Ack(false); err != nil {
				log.Printf("Failed to ack rejected signal: %v", err)
			}
			continue
		}

		log.Printf(
			"Risk approved: %s %s %.4f @ %.2f",
			signal.Side,
			signal.Symbol,
			signal.Quantity,
			signal.Price,
		)

		orderID := uuid.NewString()

		// 3. Create Order Intent
		order := events.OrderIntent{
			ID:       orderID,
			SignalID: signal.ID,
			Symbol:   signal.Symbol,
			Side:     signal.Side,
			Quantity: signal.Quantity,
			Price:    signal.Price,
			Time:     time.Now().UnixMilli(),
		}

		body, err := json.Marshal(order)
		if err != nil {
			log.Printf("Failed to encode order: %v", err)
			if err := message.Nack(false, false); err != nil {
				log.Printf("Failed to nack message: %v", err)
			}
			continue
		}

		// 4. Publish Order
		if err := rabbit.Publish(
			ch,
			"orders",
			"order."+order.Symbol,
			body,
		); err != nil {
			log.Printf("Failed to publish order: %v", err)
			// Requeue message if publishing fails
			if err := message.Nack(false, true); err != nil {
				log.Printf("Failed to nack message: %v", err)
			}
			continue
		}

		log.Printf(
			"Order approved and published: %s %s %.4f @ %.2f",
			order.Side,
			order.Symbol,
			order.Quantity,
			order.Price,
		)

		// 5. Acknowledge original signal after successful processing
		if err := message.Ack(false); err != nil {
			log.Printf("Failed to ack signal: %v", err)
		}
	}
}
