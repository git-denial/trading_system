package main

import (
	"encoding/json"
	"log"
	"time"

	"trading-system/internal/messaging"
	"trading-system/pkg/events"
	"trading-system/constants"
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

	ch, err := rabbit.ChannelWithConfirm()
	if err != nil {
		log.Fatal(err)
	}
	defer ch.Close()

	messages, err := rabbit.ConsumeWithQoS(ch, "position.fills",10)
	if err != nil {
		log.Fatal(err)
	}

	log.Println("Position tracker started")
	log.Println("Waiting for order fills...")

	positions := make(map[string]*Position)

	for message := range messages {
		var fill events.OrderFilled
		if err := json.Unmarshal(message.Body, &fill); err != nil {
			log.Printf("Failed to decode fill: %v", err)
			_ = message.Nack(false, false)
			continue
		}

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

		// Publish the new balance/inventory
		update := events.PositionUpdated{
		    Symbol:   fill.Symbol,
		    Quantity: pos.Quantity,
		    Average:  pos.Average,
		    Time:     time.Now().UnixMilli(),
		}

		updateBody, _ := json.Marshal(update)
		_ = rabbit.PublishPersistent(
		    ch, 
		    constants.ExchangePositions, 
		    constants.RoutingKeyPositionUpdate+fill.Symbol, 
		    updateBody,
		)

		log.Printf(
			"Position updated: [%s] Quantity=%.4f AvgPrice=%.2f (Fill: %s %.4f @ %.2f)",
			fill.Symbol,
			pos.Quantity,
			pos.Average,
			fill.Side,
			fill.Quantity,
			fill.Price,
		)

		if err := message.Ack(false); err != nil {
			log.Printf("Failed to ack fill message: %v", err)
		}
	}
}
