// Package strategy implements the trading decision logic: a rolling
// mean-reversion band evaluated per symbol.
//
//	price < mean x (1 - band)  ->  BUY   (price dipped below recent history)
//	price > mean x (1 + band)  ->  SELL  (price ran above recent history)
//
// The rule is deliberately symmetric: it sells strength and buys weakness
// regardless of current inventory, so the book can run long in selloffs,
// short in rallies, and flip through zero — exactly the two-sided flow
// the rest of the pipeline (risk's signed projected-position check,
// position's flip accounting) was built to handle.
//
// The engine is pure in-memory math over the observed stream: no broker,
// no storage, no clock. On restart it simply re-learns from new ticks
// (warmup observations before the first signal). It is not safe for
// concurrent use — drive it from the consuming goroutine.
package strategy

import (
	"fmt"

	"github.com/shopspring/decimal"
)

// Signal is one trading decision: at most one per observed tick.
type Signal struct {
	Side     string          // "BUY" or "SELL"
	Quantity decimal.Decimal // fixed size
	Reason   string          // human-readable explanation, for logs
}

// Engine evaluates one symbol at a time against a rolling window of that
// symbol's recent prices.
type Engine struct {
	window int             // prices retained per symbol
	warmup int             // observations required before any signal
	band   decimal.Decimal // fractional band around the mean (0.005 = 0.5%)
	qty    decimal.Decimal // fixed quantity per signal

	prices map[string][]decimal.Decimal
}

// New builds an Engine. It panics on nonsensical configuration: a
// mis-configured trading engine should fail loudly at construction, not
// trade quietly with broken parameters.
func New(window, warmup int, band, qty decimal.Decimal) *Engine {
	switch {
	case window <= 0:
		panic("strategy: window must be > 0")
	case warmup < 1 || warmup > window:
		panic("strategy: warmup must be within [1, window]")
	case !band.IsPositive():
		panic("strategy: band must be > 0")
	case !qty.IsPositive():
		panic("strategy: qty must be > 0")
	}
	return &Engine{
		window: window,
		warmup: warmup,
		band:   band,
		qty:    qty,
		prices: make(map[string][]decimal.Decimal),
	}
}

// Observe feeds one price into the symbol's rolling window and evaluates
// the band. It returns (Signal, true) when the price breaks the band,
// otherwise (Signal{}, false). The window state is updated even when no
// signal fires — every observed tick counts.
func (e *Engine) Observe(symbol string, price decimal.Decimal) (Signal, bool) {
	window := append(e.prices[symbol], price)
	if len(window) > e.window {
		window = window[1:]
	}
	e.prices[symbol] = window

	if len(window) < e.warmup {
		return Signal{}, false
	}

	sum := decimal.Zero
	for _, p := range window {
		sum = sum.Add(p)
	}
	mean := sum.Div(decimal.NewFromInt(int64(len(window))))
	if !mean.IsPositive() {
		return Signal{}, false // degenerate feed; nothing sensible to trade
	}

	one := decimal.NewFromInt(1)
	lower := mean.Mul(one.Sub(e.band)) // mean x (1 - band)
	upper := mean.Mul(one.Add(e.band)) // mean x (1 + band)

	bandPct := e.band.Mul(decimal.NewFromInt(100)).StringFixed(2)

	switch {
	case price.GreaterThan(upper):
		dev := price.Sub(mean).Div(mean).Mul(decimal.NewFromInt(100)).StringFixed(2)
		return Signal{
			Side:     "SELL",
			Quantity: e.qty,
			Reason: fmt.Sprintf("%s %s is %s%% above the %d-tick mean %s (band %s%%)",
				symbol, price.StringFixed(2), dev, len(window), mean.StringFixed(2), bandPct),
		}, true
	case price.LessThan(lower):
		dev := mean.Sub(price).Div(mean).Mul(decimal.NewFromInt(100)).StringFixed(2)
		return Signal{
			Side:     "BUY",
			Quantity: e.qty,
			Reason: fmt.Sprintf("%s %s is %s%% below the %d-tick mean %s (band %s%%)",
				symbol, price.StringFixed(2), dev, len(window), mean.StringFixed(2), bandPct),
		}, true
	}
	return Signal{}, false
}
