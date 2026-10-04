package main

import (
	"log"
	"trading-system/constants"
	"trading-system/internal/messaging"
)

func main() {
	conn, err := messaging.NewRabbitMQ()
	if err != nil {
		log.Fatalf("Failed to connect: %v", err)
	}
	defer conn.Close()

	ch, err := conn.Channel()
	if err != nil {
		log.Fatalf("Failed to open channel: %v", err)
	}
	defer ch.Close()

	// 1. Declare exchanges (signals removed, positions added)
	exchanges := []string{
		constants.ExchangeMarket,    // "market"
		constants.ExchangeOrders,    // "orders"
		constants.ExchangeFills,     // "fills"
		constants.ExchangePositions, // "positions"
	}
	for _, ex := range exchanges {
		if err := ch.ExchangeDeclare(ex, "topic", true, false, false, false, nil); err != nil {
			log.Fatalf("Failed to declare exchange %s: %v", ex, err)
		}
		log.Printf("✔ Exchange: %s", ex)
	}

	// 2. Declare all queues & precise topic bindings
	type binding struct {
		queue      string
		exchange   string
		routingKey string
	}

	topology := []binding{
		{queue: constants.QueueStrategyMarketData, exchange: constants.ExchangeMarket, routingKey: "tick.#"},
		{queue: constants.QueueRiskIntents, exchange: constants.ExchangeOrders, routingKey: "order.intent.#"},
		{queue: constants.QueueExecutionOrders, exchange: constants.ExchangeOrders, routingKey: "order.created.#"},
		{queue: constants.QueueRiskOrderLifecycle, exchange: constants.ExchangeOrders, routingKey: "order.submitted.#"},
		{queue: constants.QueueRiskOrderLifecycle, exchange: constants.ExchangeFills, routingKey: constants.RoutingKeyOrderFilled},
		{queue: constants.QueuePositionFills, exchange: constants.ExchangeFills, routingKey: constants.RoutingKeyOrderFilled},
		{queue: constants.QueueRiskPositions, exchange: constants.ExchangePositions, routingKey: "position.#"},

	}
	for _, b := range topology {
		_, err := ch.QueueDeclare(b.queue, true, false, false, false, nil)
		if err != nil {
			log.Fatalf("Failed to declare queue %s: %v", b.queue, err)
		}

		err = ch.QueueBind(b.queue, b.routingKey, b.exchange, false, nil)
		if err != nil {
			log.Fatalf("Failed to bind queue %s to %s: %v", b.queue, b.exchange, err)
		}

		log.Printf("✔ Queue: %s -> Bound to %s (%s)", b.queue, b.exchange, b.routingKey)
	}

	log.Println("\nTopology successfully provisioned!")
}
