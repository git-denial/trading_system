// Package strategy implements the trading decision logic: a rolling
// mean-reversion band evaluated per symbol.
//
//	price < mean x (1 - band)  ->  BUY   (price dipped below recent history)
//	price > mean x (1 + band)  ->  SELL  (price ran above recent history)
//
// Size scales with the gap: one base clip per full band width of
// deviation from the mean, floored to one clip, capped at a maximum.
//
// The rule is deliberately symmetric: it sells strength and buys weakness
// regardless of current inventory, so the book can run long in selloffs,
// short in rallies, and flip through zero — exactly the two-sided flow
// the rest of the pipeline (risk's signed projected-position check,
// position's flip accounting) was built to handle.
//
// # Processing protocol
//
// Ticks are processed in two phases, because a signal must be published
// before its tick counts as processed — and publishing can fail, which
// requeues the tick for redelivery:
//
//	signal, fire := engine.Evaluate(symbol, price) // pure: mutates nothing
//	... attempt to publish the intent (may fail) ...
//	engine.Record(symbol, price)                   // only once the outcome is final
//
// Evaluate never mutates state, so a redelivered tick is evaluated
// against the identical window and fires the identical signal — the
// retry is exact. Recording eagerly instead (observe-then-publish) would
// insert the same price into the rolling window once per redelivery:
// each copy drags the mean toward that price, the measured deviation
// shrinks, and once it falls inside the band the redelivered tick is
// silently consumed without ever producing an intent.
//
// Call Record exactly once per tick that will NOT be seen again (no
// signal fired, intent published, or message dropped as poison), and
// never for a tick that may be redelivered (publish failed → requeue).
//
// The engine is pure in-memory math: no broker, no storage, no clock.
// On restart it re-learns from new ticks (warmup observations before
// the first signal). It is not safe for concurrent use — drive it from
// the consuming goroutine.
package strategy

import (
	"fmt"

	"github.com/shopspring/decimal"
)

// Signal is one trading decision: at most one per observed tick.
type Signal struct {
	Side     string          // "BUY" or "SELL"
	Quantity decimal.Decimal // deviation-scaled: base clips per band width of gap, capped
	Reason   string          // human-readable explanation, for logs
}

// Engine evaluates one symbol at a time against a rolling window of that
// symbol's recent prices.
type Engine struct {
	window int             // prices retained per symbol
	warmup int             // observations (recorded + candidate) required before any signal
	band   decimal.Decimal // fractional band around the mean (0.005 = 0.5%)
	qty    decimal.Decimal // base clip: quantity per full band width of deviation
	maxQty decimal.Decimal // cap on any single signal's quantity

	prices map[string][]decimal.Decimal
}

// New builds an Engine. Sizes scale with deviation: one base clip (qty)
// per full band width of gap from the mean, capped at maxQty. It panics
// on nonsensical configuration: a mis-configured trading engine should
// fail loudly at construction, not trade quietly with broken parameters.
func New(window, warmup int, band, qty, maxQty decimal.Decimal) *Engine {
	switch {
	case window <= 0:
		panic("strategy: window must be > 0")
	case warmup < 1 || warmup > window:
		panic("strategy: warmup must be within [1, window]")
	case !band.IsPositive():
		panic("strategy: band must be > 0")
	case !qty.IsPositive():
		panic("strategy: qty must be > 0")
	case !maxQty.IsPositive() || maxQty.LessThan(qty):
		panic("strategy: maxQty must be >= qty")
	case !maxQty.Div(qty).IsInteger():
		panic("strategy: maxQty must be a whole multiple of qty")
	}
	return &Engine{
		window: window,
		warmup: warmup,
		band:   band,
		qty:    qty,
		maxQty: maxQty,
		prices: make(map[string][]decimal.Decimal),
	}
}

// sizeFor scales the base clip by deviation: one base clip per full band
// width of fractional deviation from the mean, minimum one clip (the
// engine only fires beyond the band), capped at maxQty per signal.
func (e *Engine) sizeFor(dev decimal.Decimal) decimal.Decimal {
	clips := dev.Div(e.band).Floor()
	one := decimal.NewFromInt(1)
	if clips.LessThan(one) {
		clips = one
	}
	size := e.qty.Mul(clips)
	if size.GreaterThan(e.maxQty) {
		size = e.maxQty
	}
	return size
}

// Evaluate computes the signal a price would fire against the symbol's
// current rolling window — as if the price had been recorded — WITHOUT
// touching state. It is deterministic: evaluating the same price twice
// with no intervening Record returns the identical result, which is what
// makes a redelivered tick (publish failed, message requeued) retry
// exactly instead of double-counting in the window.
func (e *Engine) Evaluate(symbol string, price decimal.Decimal) (Signal, bool) {
	hist := e.prices[symbol]
	n := len(hist) + 1 // the window as it would be with this price recorded
	if n < e.warmup {
		return Signal{}, false
	}

	sum := price
	for _, p := range hist {
		sum = sum.Add(p)
	}
	mean := sum.Div(decimal.NewFromInt(int64(n)))
	if !mean.IsPositive() {
		return Signal{}, false // degenerate feed; nothing sensible to trade
	}

	one := decimal.NewFromInt(1)
	lower := mean.Mul(one.Sub(e.band)) // mean x (1 - band)
	upper := mean.Mul(one.Add(e.band)) // mean x (1 + band)

	bandPct := e.band.Mul(decimal.NewFromInt(100)).StringFixed(2)

	switch {
	case price.GreaterThan(upper):
		dev := price.Sub(mean).Div(mean) // fractional deviation above the mean
		devPct := dev.Mul(decimal.NewFromInt(100)).StringFixed(2)
		return Signal{
			Side:     "SELL",
			Quantity: e.sizeFor(dev),
			Reason: fmt.Sprintf("%s %s is %s%% above the %d-tick mean %s (band %s%%)",
				symbol, price.StringFixed(2), devPct, n, mean.StringFixed(2), bandPct),
		}, true
	case price.LessThan(lower):
		dev := mean.Sub(price).Div(mean) // fractional deviation below the mean
		devPct := dev.Mul(decimal.NewFromInt(100)).StringFixed(2)
		return Signal{
			Side:     "BUY",
			Quantity: e.sizeFor(dev),
			Reason: fmt.Sprintf("%s %s is %s%% below the %d-tick mean %s (band %s%%)",
				symbol, price.StringFixed(2), devPct, n, mean.StringFixed(2), bandPct),
		}, true
	}
	return Signal{}, false
}

// Record appends the price to the symbol's rolling window, evicting the
// oldest price once the window is full. Call it exactly once per
// processed tick, only after that tick's outcome is final — see the
// package comment for the protocol.
func (e *Engine) Record(symbol string, price decimal.Decimal) {
	w := append(e.prices[symbol], price)
	if len(w) > e.window {
		w = w[1:]
	}
	e.prices[symbol] = w
}
