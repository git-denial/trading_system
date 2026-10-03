package main

import (
	"log"
	"time"

	"trading-system/constants"
	"trading-system/internal/messaging"
	"trading-system/pkg/events"
)

type Position struct {
	Quantity float64
	Average  float64
}

func main() {
	rabbit, err := messaging.NewRabbitMQ()
	if err != nil {
		log.Fatal(err)
	}
	defer rabbit.Close()

	// FIX: Use ChannelWithConfirm so PublishPersistent works without errors
	ch, err := rabbit.ChannelWithConfirm()
	if err != nil {
		log.Fatal(err)
	}
	defer ch.Close()

	messages, err := rabbit.ConsumeWithQoS(ch, constants.QueuePositionFills, 10)
	if err != nil {
		log.Fatal(err)
	}

	log.Println("Position tracker started. Waiting for order fills...")

	positions := make(map[string]*Position)

	for message := range messages {
		// 1. Unwrap envelope
		env, err := events.Unwrap(message.Body)
		if err != nil {
			log.Printf("Failed to unwrap envelope: %v", err)
			_ = message.Nack(false, false)
			continue
		}

		// 2. Unpack OrderFilled
		var fill events.OrderFilled
		if err := env.Unpack(&fill); err != nil {
			log.Printf("Failed to unpack OrderFilled: %v", err)
			_ = message.Nack(false, false)
			continue
		}

		// 3. Update inventory
		pos, exists := positions[fill.Symbol]
		if !exists {
			pos = &Position{}
			positions[fill.Symbol] = pos
		}

		if fill.Side == "BUY" {
			totalCost := (pos.Quantity * pos.Average) + (fill.Quantity * fill.Price)
			pos.Quantity += fill.Quantity
			if pos.Quantity > 0 {
				pos.Average = totalCost / pos.Quantity
			}
		} else if fill.Side == "SELL" {
			pos.Quantity -= fill.Quantity
			if pos.Quantity == 0 {
				pos.Average = 0
			}
		}

		// 4. Wrap and publish position update with TraceID
		update := events.PositionUpdated{
			Symbol:   fill.Symbol,
			Quantity: pos.Quantity,
			Average:  pos.Average,
			Time:     time.Now().UnixMilli(),
		}

		updateBody, err := events.Wrap(events.EventTypePositionUpdated, env.TraceID, update)
		if err != nil {
			log.Printf("Failed to wrap position update: %v", err)
			_ = message.Nack(false, false)
			continue
		}

		if err := rabbit.PublishPersistent(
			ch,
			constants.ExchangePositions,
			constants.RoutingKeyPositionUpdate+fill.Symbol,
			updateBody,
		); err != nil {
			log.Printf("Failed to publish position update: %v", err)
			_ = message.Nack(false, true)
			continue
		}

		log.Printf("[Trace: %s] Position updated: [%s] Quantity=%.4f AvgPrice=%.2f",env.TraceID, fill.Symbol, pos.Quantity, pos.Average)

		_ = message.Ack(false)
	}
}
