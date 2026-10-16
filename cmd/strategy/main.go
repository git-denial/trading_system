package main

import (
	"log"
	"time"
	"fmt"

	"github.com/google/uuid"
	"github.com/shopspring/decimal"

	"trading-system/constants"
	"trading-system/internal/messaging"
	"trading-system/pkg/events"
	"trading-system/pkg/dedup"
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

	messages, err := rabbit.ConsumeWithQoS(ch, constants.QueueStrategyMarketData, 50)
	if err != nil {
		log.Fatal(err)
	}

	deduplicator := dedup.New(3*time.Minute, 10000)
	log.Println("Strategy service started. Waiting for market data...")

	for message := range messages {
		env, err := events.Unwrap(message.Body)
		if err != nil {
			log.Printf("Failed to unwrap envelope: %v", err)
			_ = message.Nack(false, false)
			continue
		}

		var tick events.MarketTick
		if err := env.Unpack(&tick); err != nil {
			log.Printf("Failed to unpack MarketTick: %v", err)
			_ = message.Nack(false, false)
			continue
		}
		
		// IDEMPOTENCY CHECK: Dedup repeated ticks
		tickKey := fmt.Sprintf("%s:%d", tick.Symbol, tick.Time)
		if deduplicator.Check(tickKey) {
			log.Printf("[Trace: %s] Duplicate tick detected for [%s]. Skipping.", env.TraceID, tickKey)
			_ = message.Ack(false)
			continue
		}

		log.Printf("[Trace: %s] Received %s: price=%s volume=%s",env.TraceID, tick.Symbol, tick.Price.StringFixed(2), tick.Volume.StringFixed(4))

		// Fixed quantity per intent
		intent := events.OrderIntent{
			ID:       uuid.NewString(),
			SignalID: uuid.NewString(),
			Symbol:   tick.Symbol,
			Side:     "BUY",
			Quantity: decimal.RequireFromString("0.01"),
			Price:    tick.Price,
			Time:     time.Now().UnixMilli(),
		}

		body, err := events.Wrap(events.EventTypeOrderIntent, env.TraceID, intent)
		if err != nil {
			log.Printf("Failed to wrap order intent: %v", err)
			_ = message.Nack(false, false)
			continue
		}

		log.Printf("[Trace: %s] Generated order intent: %s %s %s @ %s", env.TraceID, intent.Side, intent.Symbol, intent.Quantity.StringFixed(4), intent.Price.StringFixed(2))

		if err := rabbit.Publish(
			ch,
			constants.ExchangeOrders,
			constants.RoutingKeyOrderIntent+intent.Symbol,
			body,
		); err != nil {
			log.Printf("Failed to publish intent: %v", err)
			// Requeue because publishing failed.
			if err := message.Nack(false, true); err != nil {
				log.Printf("Failed to nack message: %v", err)
			}

			continue
		}
		
		deduplicator.Set(tickKey)
		_ = message.Ack(false)
	}
}
