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


	tick := events.MarketTick{
		Symbol: "BTCUSDT",
		Price: 65000.50,
		Volume: 0.25,
		Time:   time.Now().UnixMilli(),
	}

	body, err := json.Marshal(tick)
	if err != nil {
		log.Fatal(err)
	}

	err = rabbit.Publish(
		ch,
		"market",
		"tick.BTCUSDT",
		body,
	)
	if err != nil {
		log.Fatal(err)
	}

	log.Printf("Published: %s\n", body)


}


