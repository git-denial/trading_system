package main

import (
	"encoding/json"
	"log"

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

	if err := rabbit.DeclareExchange(ch, "orders"); err != nil {
		log.Fatal(err)
	}

	queue, err := rabbit.DeclareQueue(
		ch,
		"execution.orders",
	)
	if err != nil {
		log.Fatal(err)
	}

	if err := rabbit.BindQueue(
		ch,
		queue.Name,
		"orders",
		"order.*",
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

		// For now, we DO NOT send anything
		// to a real exchange.
		//
		// This is our paper-execution boundary.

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

		filled := events.OrderFilled{
			OrderID:     order.ID,
			ExecutionID: executionID,
			Symbol:      order.Symbol,
			Side:        order.Side,
			Quantity:    order.Quantity,
			Price:       order.Price,
			Time:        time.Now().UnixMilli(),
		}

		if err := message.Ack(false); err != nil {
			log.Printf("Failed to ack order: %v", err)
		}
	}
}
