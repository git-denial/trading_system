package main

import (
	"context"
	"flag"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"trading-system/constants"
	"trading-system/internal/messaging"
	"trading-system/pkg/events"
	"trading-system/pkg/market"
)

// Market data is the pipeline's only event source. It used to emit a single
// symbol at a fixed 1s cadence around a constant base price; it is now a
// regime-switching multi-symbol simulator (see pkg/market) with jittered
// cadence, news bursts and gap shocks. The wire contract is unchanged:
// one events.MarketTick per tick, routed "tick.<symbol>" on the market
// exchange, published transient — consumers that miss ticks miss data,
// never state.
func main() {
	seed := flag.Int64("seed", 0, "simulator seed (0 = derive from the clock; printed so a run can be reproduced)")
	flag.Parse()
	if *seed == 0 {
		*seed = time.Now().UnixNano()
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	instruments := market.DefaultInstruments()
	sim := market.New(*seed, instruments...)
	sim.Debug = func(format string, args ...any) {
		log.Printf("[Market] "+format, args...)
	}
	names := make([]string, len(instruments))
	for i, in := range instruments {
		names[i] = in.Symbol
	}
	log.Printf("Market data simulator initialized: %s (seed=%d)", strings.Join(names, ", "), *seed)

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

	log.Println("Market data stream started (regime-switching prices, jittered cadence, shocks and bursts)")

	for {
		if wait := time.Until(sim.NextDue()); wait > 0 {
			select {
			case <-ctx.Done():
				log.Println("Market data stream stopped.")
				return
			case <-time.After(wait):
			}
		}
		for _, t := range sim.Advance(time.Now()) {
			tick := events.MarketTick{
				Symbol: t.Symbol,
				Price:  t.Price,
				Volume: t.Volume,
				Time:   t.Time,
			}

			body, err := events.Wrap(events.EventTypeMarketTick, "", tick)
			if err != nil {
				log.Printf("Failed to wrap tick: %v", err)
				continue
			}

			if err := rabbit.Publish(
				ch,
				constants.ExchangeMarket,
				"tick."+tick.Symbol,
				body,
			); err != nil {
				log.Printf("Failed to publish tick: %v", err)
				continue
			}

			log.Printf("Published tick: %s price=%s volume=%s", tick.Symbol, tick.Price.StringFixed(2), tick.Volume.StringFixed(4))
		}
	}
}
