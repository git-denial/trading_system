package main

import (
	"log"

	amqp "github.com/rabbitmq/amqp091-go"
)

func main() {
	conn, err := amqp.Dial("amqp://guest:guest@localhost:5672/")
	if err != nil {
		log.Fatalf("Failed to connect: %v", err)
	}
	defer conn.Close()

	ch, err := conn.Channel()
	if err != nil {
		log.Fatalf("Failed to open channel: %v", err)
	}
	defer ch.Close()

	// 1. Declare all exchanges
	exchanges := []string{"market", "signals", "orders", "fills"}
	for _, ex := range exchanges {
		if err := ch.ExchangeDeclare(ex, "topic", true, false, false, false, nil); err != nil {
			log.Fatalf("Failed to declare exchange %s: %v", ex, err)
		}
		log.Printf("✔ Exchange: %s", ex)
	}

	// 2. Declare all queues & bindings
	type binding struct {
		queue       string
		exchange    string
		routingKey  string
	}

	topology := []binding{
		{queue: "strategy.market-data", exchange: "market",  routingKey: "tick.*"},
		{queue: "risk.signals",         exchange: "signals", routingKey: "signal.*"},
		{queue: "execution.orders",     exchange: "orders",  routingKey: "order.*"},
		{queue: "position.fills",       exchange: "fills",   routingKey: "order.filled"},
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
