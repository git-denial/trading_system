package main

import (
	"log"
	"math/rand"
	"time"

	"github.com/shopspring/decimal"

	"trading-system/constants"
	"trading-system/internal/messaging"
	"trading-system/pkg/events"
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

	log.Println("Market data stream started (publishing tick every 1s)...")

	basePrice := decimal.NewFromFloat(65000.0)
	fixedVolume := decimal.RequireFromString("0.25")
	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()

	for range ticker.C {
		delta := decimal.NewFromFloat((rand.Float64() - 0.5) * 20)
		price := basePrice.Add(delta).Round(2)

		tick := events.MarketTick{
			Symbol: "BTCUSDT",
			Price:  price,
			Volume: fixedVolume,
			Time:   time.Now().UnixMilli(),
		}

		body, err := events.Wrap(events.EventTypeMarketTick, "", tick)
		if err != nil {
			log.Printf("Failed to wrap tick: %v", err)
			continue
		}

		err = rabbit.Publish(ch, constants.ExchangeMarket, "tick."+tick.Symbol, body)
		if err != nil {
			log.Printf("Failed to publish tick: %v", err)
			continue
		}

		log.Printf("Published tick: %s price=%s volume=%s", tick.Symbol, tick.Price.StringFixed(2), tick.Volume.StringFixed(4))
	}
}
