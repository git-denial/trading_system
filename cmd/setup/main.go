package main

import (
	"log"

	amqp "github.com/rabbitmq/amqp091-go"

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

	// The dead-letter exchange is a fanout: everything execution.orders
	// refuses — TTL-expired OrderCreated messages, poison-drops — lands
	// in the dead-letter queue for the risk engine to release
	// reservations from (orders that will never fill).
	if err := ch.ExchangeDeclare(constants.ExchangeDeadLetter, "fanout", true, false, false, false, nil); err != nil {
		log.Fatalf("Failed to declare exchange %s: %v", constants.ExchangeDeadLetter, err)
	}
	log.Printf("✔ Exchange: %s (fanout, dead-letter)", constants.ExchangeDeadLetter)

	// 2. Declare all queues & precise topic bindings
	type binding struct {
		queue      string
		exchange   string
		routingKey string
		args       amqp.Table // queue-declare arguments (dead-lettering)
	}

	topology := []binding{
		{queue: constants.QueueStrategyMarketData, exchange: constants.ExchangeMarket, routingKey: "tick.#"},
		{queue: constants.QueueRiskIntents, exchange: constants.ExchangeOrders, routingKey: "order.intent.#"},
		{queue: constants.QueueExecutionOrders, exchange: constants.ExchangeOrders, routingKey: "order.created.#",
			args: amqp.Table{"x-dead-letter-exchange": constants.ExchangeDeadLetter}},
		{queue: constants.QueueRiskOrderLifecycle, exchange: constants.ExchangeOrders, routingKey: "order.submitted.#"},
		{queue: constants.QueueRiskOrderLifecycle, exchange: constants.ExchangeFills, routingKey: constants.RoutingKeyOrderFilled},
		{queue: constants.QueuePositionFills, exchange: constants.ExchangeFills, routingKey: constants.RoutingKeyOrderFilled},
		{queue: constants.QueueExecutionDeadLetters, exchange: constants.ExchangeDeadLetter, routingKey: ""},
	}
	for _, b := range topology {
		_, err := ch.QueueDeclare(b.queue, true, false, false, false, b.args)
		if err != nil {
			if b.queue == constants.QueueExecutionOrders {
				// Queue arguments (x-dead-letter-exchange) cannot change on an
				// existing queue — the broker rejects the redeclare outright.
				log.Fatalf("Failed to declare queue %s: %v\n"+
					"  A queue from an older topology is in the way. Stop the services and run\n"+
					"  `go run ./cmd/reset --recreate` once — setup will then re-declare it\n"+
					"  with dead-lettering.", b.queue, err)
			}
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
