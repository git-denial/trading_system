package main

import (
	"encoding/json"
	"log"
	"time"

	"trading-system/internal/messaging"
	"trading-system/pkg/events"
	"trading-system/constants"

	"github.com/google/uuid"
)

func main() {
	rabbit, err := messaging.NewRabbitMQ()
	if err != nil {
		log.Fatal(err)
	}
	defer rabbit.Close()

	ch, err := rabbit.Channel()
	if err != nil {
		log.Fatal(err)
	}
	defer ch.Close()
	

	messages, err := rabbit.ConsumeWithQoS(ch,"strategy.market-data",50)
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
		intent := events.OrderIntent{
			ID:       uuid.NewString(),
			SignalID: uuid.NewString(),
			Symbol:   tick.Symbol,
			Side:     "BUY",
			Quantity: 0.01,
			Price:    tick.Price,
			Time:     time.Now().UnixMilli(),
		}

		body, err := json.Marshal(intent)
		if err != nil {
			log.Printf("Failed to encode order intent: %v", err)

			if err := message.Nack(false, false); err != nil {
				log.Printf("Failed to nack message: %v", err)
			}

			continue
		}

		if err := rabbit.Publish(
			ch,
			constants.ExchangeOrders, 
			constants.RoutingKeyOrderIntent+intent.Symbol, 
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
			"Generated order intent: %s %s %.4f @ %.2f",
			intent.Side,
			intent.Symbol,
			intent.Quantity,
			intent.Price,
		)

		if err := message.Ack(false); err != nil {
			log.Printf("Failed to ack message: %v", err)
		}
	}
}
