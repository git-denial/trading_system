package strategy

import (
	"strings"
	"testing"

	"github.com/shopspring/decimal"
)

func d(s string) decimal.Decimal { return decimal.RequireFromString(s) }

// newTestEngine: window 20, warmup 8, band 0.5%, qty 0.01 — the service's
// default configuration (the service derives warmup = window/2; the test
// uses 8 to exercise the mechanics with hand-checkable numbers).
func newTestEngine() *Engine {
	return New(20, 8, d("0.005"), d("0.01"))
}

// feed mirrors the service's happy path for one tick: evaluate, publish
// (implicitly succeeds), record.
func feed(e *Engine, symbol, price string) (Signal, bool) {
	p := d(price)
	sig, fire := e.Evaluate(symbol, p)
	e.Record(symbol, p)
	return sig, fire
}

func TestNewRejectsBadConfig(t *testing.T) {
	cases := []struct {
		name string
		fn   func()
	}{
		{"window zero", func() { New(0, 1, d("0.005"), d("0.01")) }},
		{"window negative", func() { New(-5, 1, d("0.005"), d("0.01")) }},
		{"warmup zero", func() { New(20, 0, d("0.005"), d("0.01")) }},
		{"warmup above window", func() { New(20, 21, d("0.005"), d("0.01")) }},
		{"band zero", func() { New(20, 8, d("0"), d("0.01")) }},
		{"band negative", func() { New(20, 8, d("-0.005"), d("0.01")) }},
		{"qty zero", func() { New(20, 8, d("0.005"), d("0")) }},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			defer func() {
				if recover() == nil {
					t.Fatal("expected panic for bad configuration")
				}
			}()
			c.fn()
		})
	}
}

func TestWarmupHoldsFire(t *testing.T) {
	e := newTestEngine()
	for i := 0; i < 7; i++ {
		if _, ok := e.Evaluate("BTCUSDT", d("100")); ok {
			t.Fatalf("evaluation fired before warmup at observation %d", i+1)
		}
		// Warmup ticks are recorded even though they cannot fire: they
		// count toward the window the same way processed ticks do.
		e.Record("BTCUSDT", d("100"))
	}
	// 8th observation completes warmup; a 1% gap must now fire. The
	// evaluation itself must suffice — recording is a separate step.
	sig, ok := e.Evaluate("BTCUSDT", d("101"))
	if !ok || sig.Side != "SELL" {
		t.Fatalf("after warmup = %+v, fired=%v; want SELL", sig, ok)
	}
}

func TestDipBuysAndRallySells(t *testing.T) {
	e := newTestEngine()
	for i := 0; i < 8; i++ {
		feed(e, "BTCUSDT", "100")
	}

	// Rally: +1% in one tick -> SELL.
	sig, ok := feed(e, "BTCUSDT", "101")
	if !ok || sig.Side != "SELL" {
		t.Fatalf("rally tick = %+v, fired=%v; want SELL", sig, ok)
	}
	if !sig.Quantity.Equal(d("0.01")) {
		t.Fatalf("signal quantity = %s, want 0.01", sig.Quantity)
	}
	if !strings.Contains(sig.Reason, "BTCUSDT") {
		t.Fatalf("signal reason should mention the symbol, got %q", sig.Reason)
	}

	// Crash: -2% from the mean (window now carries the 101) -> BUY.
	// mean = (8x100 + 101)/9 = 100.111..; lower = mean x 0.995 = 99.61..; 99 < lower.
	sig, ok = feed(e, "BTCUSDT", "99")
	if !ok || sig.Side != "BUY" {
		t.Fatalf("dip tick = %+v, fired=%v; want BUY", sig, ok)
	}
	if !sig.Quantity.Equal(d("0.01")) {
		t.Fatalf("signal quantity = %s, want 0.01", sig.Quantity)
	}
	if !strings.Contains(sig.Reason, "BTCUSDT") {
		t.Fatalf("signal reason should mention the symbol, got %q", sig.Reason)
	}
}

func TestQuietInsideBand(t *testing.T) {
	e := newTestEngine()
	// Gentle +/-0.1% oscillation: well inside the 0.5% band.
	for i := 0; i < 200; i++ {
		price := "100"
		if i%2 == 1 {
			price = "100.1"
		}
		if _, ok := feed(e, "BTCUSDT", price); ok {
			t.Fatalf("signal fired inside the band at observation %d", i+1)
		}
	}
}

func TestBandEdgeIsStrict(t *testing.T) {
	// Upper edge: 20 flat ticks at 100 -> mean exactly 100, upper edge
	// exactly 100.5. A price ON the edge must not signal (strict >).
	e := newTestEngine()
	for i := 0; i < 20; i++ {
		feed(e, "BTCUSDT", "100")
	}
	if _, ok := e.Evaluate("BTCUSDT", d("100.5")); ok {
		t.Fatal("price exactly on the upper band must not signal")
	}
	// Service semantics: that tick's outcome is final (inside band, no
	// intent), so it is recorded like any other.
	e.Record("BTCUSDT", d("100.5"))
	// Window is now [100 x 19, 100.5], mean = 100.025, upper = 100.525125.
	// 100.6 clears it.
	sig, ok := feed(e, "BTCUSDT", "100.6")
	if !ok || sig.Side != "SELL" {
		t.Fatalf("above-band tick = %+v, fired=%v; want SELL", sig, ok)
	}

	// Lower edge, fresh engine: mean 100, lower edge exactly 99.5.
	e = newTestEngine()
	for i := 0; i < 20; i++ {
		feed(e, "BTCUSDT", "100")
	}
	if _, ok := e.Evaluate("BTCUSDT", d("99.5")); ok {
		t.Fatal("price exactly on the lower band must not signal")
	}
	e.Record("BTCUSDT", d("99.5"))
	// Window [100 x 19, 99.5], mean = 99.975, lower = 99.475125; 99.4 clears it.
	sig, ok = feed(e, "BTCUSDT", "99.4")
	if !ok || sig.Side != "BUY" {
		t.Fatalf("below-band tick = %+v, fired=%v; want BUY", sig, ok)
	}
}

func TestSymbolsAreIndependent(t *testing.T) {
	e := newTestEngine()
	// Warm both symbols flat.
	for i := 0; i < 8; i++ {
		feed(e, "BTCUSDT", "65000")
		feed(e, "ETHUSDT", "3500")
	}
	// BTC gaps up 2% -> SELL; ETH stays on its mean -> nothing.
	sig, ok := feed(e, "BTCUSDT", "66300")
	if !ok || sig.Side != "SELL" {
		t.Fatalf("BTC gap = %+v, fired=%v; want SELL", sig, ok)
	}
	if _, ok := feed(e, "ETHUSDT", "3500"); ok {
		t.Fatal("ETH signaled while flat on its own mean")
	}
	// BTC's signal must not have polluted ETH's window: ETH still quiet.
	if _, ok := feed(e, "ETHUSDT", "3500"); ok {
		t.Fatal("ETH window polluted by BTC activity")
	}
}

func TestWindowEvictsStalePrices(t *testing.T) {
	e := New(20, 8, d("0.005"), d("0.01"))
	for i := 0; i < 20; i++ {
		feed(e, "BTCUSDT", "100")
	}
	// Regime change: 20 ticks at 200 completely turn the window over.
	for i := 0; i < 20; i++ {
		feed(e, "BTCUSDT", "200")
	}
	// If eviction worked, the window is 20 x 200: mean 200, and a price of
	// 200 sits ON the mean — no signal. If stale 100s lingered, the mean
	// would sit below 200 and this would fire a SELL.
	if _, ok := e.Evaluate("BTCUSDT", d("200")); ok {
		t.Fatal("signal after full window turnover — stale prices still in the mean")
	}
}

func TestDegenerateFeedStaysQuiet(t *testing.T) {
	e := newTestEngine()
	// Zero prices would make the mean zero; the engine must hold fire
	// rather than divide into nonsense.
	for i := 0; i < 30; i++ {
		if _, ok := feed(e, "BTCUSDT", "0"); ok {
			t.Fatal("signal fired on a degenerate zero-price feed")
		}
	}
}

// TestRedeliveryDoesNotDoubleCount reproduces the publish-failure
// protocol from cmd/strategy: a tick fires a signal, the intent publish
// fails, the broker requeues and redelivers the tick. Evaluate must be
// pure — every redelivery fires the IDENTICAL signal against the
// IDENTICAL window — and Record must run exactly once, after the
// eventual publish success, so the window holds exactly one copy of the
// price.
//
// The pre-fix engine (record-then-publish) failed exactly this: each
// redelivery inserted another copy of the price, dragging the mean
// toward it (8x100+103 -> mean 100.33 with one copy, 100.60 with two)
// until the deviation shrank inside the band and the redelivered tick
// was consumed silently — the signal was lost, not just skewed.
func TestRedeliveryDoesNotDoubleCount(t *testing.T) {
	e := newTestEngine()
	for i := 0; i < 8; i++ {
		feed(e, "BTCUSDT", "100")
	}

	// First evaluation of the gap-up tick: fires SELL. Publish fails, so
	// the service requeues WITHOUT recording.
	sig1, ok1 := e.Evaluate("BTCUSDT", d("103"))
	if !ok1 || sig1.Side != "SELL" {
		t.Fatalf("first evaluation = %+v, fired=%v; want SELL", sig1, ok1)
	}

	// Six redeliveries, each with a failed publish: the decision must be
	// identical every time (pure evaluation, untouched window).
	for i := 0; i < 6; i++ {
		sig2, ok2 := e.Evaluate("BTCUSDT", d("103"))
		if !ok2 || sig2.Side != "SELL" {
			t.Fatalf("redelivery %d = %+v, fired=%v; want SELL (the retry must re-fire)", i+1, sig2, ok2)
		}
		if sig2.Reason != sig1.Reason {
			t.Fatalf("redelivery %d decision changed: %q -> %q", i+1, sig1.Reason, sig2.Reason)
		}
	}

	// The seventh attempt publishes successfully: NOW the tick is recorded.
	e.Record("BTCUSDT", d("103"))

	// The window holds exactly one copy of the redelivered price: 8
	// warmup prices + the single record. The pre-fix behavior left
	// 8 + 7 = 15 entries with 7 copies of 103.
	w := e.prices["BTCUSDT"]
	if len(w) != 9 {
		t.Fatalf("window length = %d, want 9 (one record per processed tick)", len(w))
	}
	copies := 0
	for _, p := range w {
		if p.Equal(d("103")) {
			copies++
		}
	}
	if copies != 1 {
		t.Fatalf("window holds %d copies of the redelivered price, want 1", copies)
	}

	// And the recorded state matches single-pass semantics: the 9-entry
	// window (8x100 + 103, sum 903) reads a follow-up tick at 100.5 as
	// candidate mean (903 + 100.5)/10 = 100.35 — inside the 0.5% band,
	// quiet. The pre-fix polluted window (7 copies of 103: sum 1521 over
	// 15 entries) would read the same 100.5 as BELOW its band (mean
	// 101.34 -> lower edge 100.84) and fire a phantom BUY — the mean-skew
	// harm the length/copies assertions above prevent.
	if sig, ok := feed(e, "BTCUSDT", "100.5"); ok {
		t.Fatalf("window diverged from single-pass semantics: fired %s unexpectedly", sig.Side)
	}
}
