package main

import (
	"encoding/json"
	"log"
	"math/rand"
	"time"

	"trading-system/internal/messaging"
	"trading-system/pkg/events"
)

func main() {
	rabbit, err := messaging.NewRabbitMQ("amqp://guest:guest@localhost:5672/")
	if err != nil {
		log.Fatal(err)
	}
	defer rabbit.Close()

	ch, err := rabbit.Channel()
	if err != nil {
		log.Fatal(err)
	}
	defer ch.Close()

	log.Println("Market data stream started (publishing tick every 1s)...")

	basePrice := 65000.0
	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()

	for range ticker.C {
		delta := (rand.Float64() - 0.5) * 20
		price := basePrice + delta

		tick := events.MarketTick{
			Symbol: "BTCUSDT",
			Price:  price,
			Volume: 0.25,
			Time:   time.Now().UnixMilli(),
		}

		body, err := json.Marshal(tick)
		if err != nil {
			log.Printf("Failed to marshal tick: %v", err)
			continue
		}

		err = rabbit.Publish(ch, "market", "tick."+tick.Symbol, body)
		if err != nil {
			log.Printf("Failed to publish tick: %v", err)
			continue
		}

		log.Printf("Published tick: %s price=%.2f volume=%.4f", tick.Symbol, tick.Price, tick.Volume)
	}
}
