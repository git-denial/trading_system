package main

import (
	"encoding/json"
	"log"
	"time"

	"github.com/google/uuid"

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

	messages, err := rabbit.Consume(
		ch,
		"execution.orders",
	)
	if err != nil {
		log.Fatal(err)
	}

	log.Println("Execution engine started")
	log.Println("Waiting for approved orders...")

	for message := range messages {
		var order events.OrderIntent

		if err := json.Unmarshal(message.Body, &order); err != nil {
			log.Printf("Failed to decode order: %v", err)
			if err := message.Nack(false, false); err != nil {
				log.Printf("Failed to nack message: %v", err)
			}
			continue
		}

		log.Printf(
			"Received order: %s %s %.4f @ %.2f",
			order.Side,
			order.Symbol,
			order.Quantity,
			order.Price,
		)

		log.Printf(
			"PAPER EXECUTION: %s %s %.4f @ %.2f",
			order.Side,
			order.Symbol,
			order.Quantity,
			order.Price,
		)

		executionID := uuid.NewString()

		submitted := events.OrderSubmitted{
			OrderID:     order.ID,
			ExecutionID: executionID,
			Symbol:      order.Symbol,
			Time:        time.Now().UnixMilli(),
		}
		log.Printf("Order submitted: orderID=%s execID=%s", submitted.OrderID, submitted.ExecutionID)

		filled := events.OrderFilled{
			OrderID:     order.ID,
			ExecutionID: executionID,
			Symbol:      order.Symbol,
			Side:        order.Side,
			Quantity:    order.Quantity,
			Price:       order.Price,
			Time:        time.Now().UnixMilli(),
		}

		fillBody, err := json.Marshal(filled)
		if err != nil {
			log.Printf("Failed to encode fill event: %v", err)
			if err := message.Nack(false, false); err != nil {
				log.Printf("Failed to nack message: %v", err)
			}
			continue
		}

		// Publish fill to RabbitMQ
		if err := rabbit.Publish(
			ch,
			"fills",
			"order.filled",
			fillBody,
		); err != nil {
			log.Printf("Failed to publish fill: %v", err)
			if err := message.Nack(false, true); err != nil {
				log.Printf("Failed to nack message: %v", err)
			}
			continue
		}

		log.Printf("Fill published: %s", fillBody)

		if err := message.Ack(false); err != nil {
			log.Printf("Failed to ack order: %v", err)
		}
	}
}
