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

	messages, err := rabbit.Consume(
		ch,
		"strategy.market-data",
	)
	if err != nil {
		log.Fatal(err)
	}

	log.Println("Strategy service started")
	log.Println("Waiting for market data...")

	for message := range messages {
		var tick events.MarketTick

		if err := json.Unmarshal(message.Body, &tick); err != nil {
			log.Printf("Failed to decode message: %v", err)

			// Reject malformed messages.
			if err := message.Nack(false, false); err != nil {
				log.Printf("Failed to nack message: %v", err)
			}

			continue
		}

		log.Printf(
			"Received %s: price=%.2f volume=%.4f",
			tick.Symbol,
			tick.Price,
			tick.Volume,
		)

		
				// Temporary strategy:
		// generate a BUY signal for every tick.
		signal := events.TradingSignal{
			Symbol:   tick.Symbol,
			Side:     "BUY",
			Quantity: 0.01,
			Price:    tick.Price,
			Time:     time.Now().UnixMilli(),
		}

		body, err := json.Marshal(signal)
		if err != nil {
			log.Printf("Failed to encode signal: %v", err)

			if err := message.Nack(false, false); err != nil {
				log.Printf("Failed to nack message: %v", err)
			}

			continue
		}

		if err := rabbit.Publish(
			ch,
			"signals",
			"signal."+signal.Symbol,
			body,
		); err != nil {
			log.Printf("Failed to publish signal: %v", err)

			// Requeue because publishing failed.
			if err := message.Nack(false, true); err != nil {
				log.Printf("Failed to nack message: %v", err)
			}

			continue
		}

		log.Printf(
			"Generated signal: %s %s %.4f @ %.2f",
			signal.Side,
			signal.Symbol,
			signal.Quantity,
			signal.Price,
		)

		if err := message.Ack(false); err != nil {
			log.Printf("Failed to ack message: %v", err)
		}
	}
}
