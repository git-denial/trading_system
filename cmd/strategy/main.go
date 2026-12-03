package main

import (
	"flag"
	"fmt"
	"log"
	"time"

	"github.com/google/uuid"
	"github.com/shopspring/decimal"

	"trading-system/constants"
	"trading-system/internal/messaging"
	"trading-system/pkg/dedup"
	"trading-system/pkg/events"
	"trading-system/pkg/strategy"
)

func main() {
	window := flag.Int("window", 20, "rolling number of prices per symbol behind the mean-reversion mean")
	band := flag.String("band", "0.005", "signal band around the rolling mean, as a fraction (0.005 = 0.5%%: above -> SELL, below -> BUY)")
	maxClip := flag.String("max-clip", "0.05", "maximum quantity per signal, a whole multiple of the 0.01 base clip (four clips at the default pin risk's 0.2 per-side cap)")
	flag.Parse()

	bandDec, err := decimal.NewFromString(*band)
	if err != nil || !bandDec.IsPositive() {
		log.Fatalf("-band must be a positive fraction (e.g. 0.005), got %q", *band)
	}
	if *window < 2 {
		log.Fatalf("-window must be >= 2, got %d", *window)
	}
	maxDec, err := decimal.NewFromString(*maxClip)
	if err != nil || !maxDec.IsPositive() {
		log.Fatalf("-max-clip must be a positive quantity, got %q", *maxClip)
	}
	baseClip := decimal.RequireFromString("0.01")
	if !maxDec.Div(baseClip).IsInteger() {
		log.Fatalf("-max-clip must be a whole multiple of the 0.01 base clip, got %q", *maxClip)
	}

	// The engine trades once it has half a window of history.
	warmup := *window / 2
	if warmup < 1 {
		warmup = 1
	}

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
	engine := strategy.New(*window, warmup, bandDec, baseClip, maxDec)
	log.Printf("Strategy service started. Mean-reversion engine: window=%d warmup=%d band=%s%% base-clip=%s max-clip=%s (size scales with deviation: one base clip per band width, capped)",
		*window, warmup, bandDec.Mul(decimal.NewFromInt(100)).StringFixed(2), baseClip.StringFixed(2), maxDec.StringFixed(2))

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

		log.Printf("[Trace: %s] Received %s: price=%s volume=%s", env.TraceID, tick.Symbol, tick.Price.StringFixed(2), tick.Volume.StringFixed(4))

		// THE DECISION — two phases, because publishing can fail and the
		// broker requeues the tick for redelivery:
		//
		//   Evaluate is PURE — a redelivered tick is evaluated against the
		//   identical window and fires the identical signal, so the retry
		//   is exact. Record runs only when the tick's outcome is final,
		//   so a requeued tick is never counted twice in the rolling mean.
		signal, fire := engine.Evaluate(tick.Symbol, tick.Price)
		if !fire {
			// Inside the band: nothing to trade, outcome final.
			engine.Record(tick.Symbol, tick.Price)
			deduplicator.Set(tickKey)
			_ = message.Ack(false)
			continue
		}

		log.Printf("[Trace: %s] Signal: %s", env.TraceID, signal.Reason)

		intent := events.OrderIntent{
			ID:       uuid.NewString(),
			SignalID: uuid.NewString(),
			Symbol:   tick.Symbol,
			Side:     signal.Side,
			Quantity: signal.Quantity,
			Price:    tick.Price,
			Time:     time.Now().UnixMilli(),
		}

		body, err := events.Wrap(events.EventTypeOrderIntent, env.TraceID, intent)
		if err != nil {
			log.Printf("Failed to wrap order intent: %v", err)
			// Poison payload: dropped, never redelivered. The price itself
			// is real market data, so it still counts in the window.
			engine.Record(tick.Symbol, tick.Price)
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
			// Requeue: the broker will redeliver this tick. Do NOT
			// Record it and do NOT mark it seen — the retry must
			// re-evaluate it against the unchanged window and
			// re-fire the identical signal.
			if err := message.Nack(false, true); err != nil {
				log.Printf("Failed to nack message: %v", err)
			}

			continue
		}

		// Published: the tick's outcome is final.
		engine.Record(tick.Symbol, tick.Price)
		deduplicator.Set(tickKey)
		_ = message.Ack(false)
	}
}
