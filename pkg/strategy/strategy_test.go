package strategy

import (
	"strings"
	"testing"

	"github.com/shopspring/decimal"
)

func d(s string) decimal.Decimal { return decimal.RequireFromString(s) }

// newTestEngine: window 20, warmup 8, band 0.5%, base clip 0.01, max clip
// 0.05 — the service's default configuration (the service derives warmup
// = window/2; the test uses 8 to exercise the mechanics with
// hand-checkable numbers).
func newTestEngine() *Engine {
	return New(20, 8, d("0.005"), d("0.01"), d("0.05"))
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
		{"window zero", func() { New(0, 1, d("0.005"), d("0.01"), d("0.05")) }},
		{"window negative", func() { New(-5, 1, d("0.005"), d("0.01"), d("0.05")) }},
		{"warmup zero", func() { New(20, 0, d("0.005"), d("0.01"), d("0.05")) }},
		{"warmup above window", func() { New(20, 21, d("0.005"), d("0.01"), d("0.05")) }},
		{"band zero", func() { New(20, 8, d("0"), d("0.01"), d("0.05")) }},
		{"band negative", func() { New(20, 8, d("-0.005"), d("0.01"), d("0.05")) }},
		{"qty zero", func() { New(20, 8, d("0.005"), d("0"), d("0.05")) }},
		{"max zero", func() { New(20, 8, d("0.005"), d("0.01"), d("0")) }},
		{"max negative", func() { New(20, 8, d("0.005"), d("0.01"), d("-0.05")) }},
		{"max below base", func() { New(20, 8, d("0.005"), d("0.01"), d("0.005")) }},
		{"max not a multiple of base", func() { New(20, 8, d("0.005"), d("0.01"), d("0.015")) }},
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

	// Rally: +1% in one tick -> SELL. The gap is 1.78 band widths (n=9,
	// mean = 901/9 = 100.11, dev = 8/901 = 0.89%), so the scaled size is
	// one base clip: floor(1.78) = 1 -> 0.01.
	sig, ok := feed(e, "BTCUSDT", "101")
	if !ok || sig.Side != "SELL" {
		t.Fatalf("rally tick = %+v, fired=%v; want SELL", sig, ok)
	}
	if !sig.Quantity.Equal(d("0.01")) {
		t.Fatalf("signal quantity = %s, want 0.01 (1.78 band widths -> 1 base clip)", sig.Quantity)
	}
	if !strings.Contains(sig.Reason, "BTCUSDT") {
		t.Fatalf("signal reason should mention the symbol, got %q", sig.Reason)
	}

	// Crash: -1% from the mean (window now carries the 101: 8x100 + 101,
	// sum 901) -> BUY. Candidate 99 makes n=10, sum 1000, mean exactly
	// 100; dev = 1% = exactly 2 band widths, so the scaled size is two
	// base clips: floor(2.0) = 2 -> 0.02.
	sig, ok = feed(e, "BTCUSDT", "99")
	if !ok || sig.Side != "BUY" {
		t.Fatalf("dip tick = %+v, fired=%v; want BUY", sig, ok)
	}
	if !sig.Quantity.Equal(d("0.02")) {
		t.Fatalf("signal quantity = %s, want 0.02 (exactly 2 band widths -> 2 base clips)", sig.Quantity)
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
	e := New(20, 8, d("0.005"), d("0.01"), d("0.05"))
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

// TestSizeScalesWithDeviation sweeps candidate ticks against a FIXED warm
// window (8 x 100, Evaluate-only so the window never moves) and checks
// the deviation-scaled size on both sides: one base clip (0.01) per full
// band width (0.5%) of gap from the mean, floored to one clip, capped at
// the 0.05 max. Every candidate p sees n = 9, mean = (800 + p)/9:
//
//	p      dev from mean        band widths  clips  size
//	100.6  4.8/900.6  = 0.53%   1.07         1      0.01
//	101    8/901      = 0.89%   1.78         1      0.01
//	101.5  12/901.5   = 1.33%   2.66         2      0.02
//	102    16/902     = 1.77%   3.55         3      0.03
//	103    24/903     = 2.66%   5.32         5      0.05  (5 clips = max)
//	110    80/910     = 8.79%   17.58        17     0.05  (capped from 0.17)
//
// The BUY side mirrors it exactly (same gaps below the mean): 99.4/99
// -> 0.01, 98.5 -> 0.02, 98 -> 0.03, 97 -> 0.05 (5 clips = max), 90 ->
// 0.05 (capped from 0.17). Strength sells and weakness buys at the same
// scale.
func TestSizeScalesWithDeviation(t *testing.T) {
	e := newTestEngine()
	for i := 0; i < 8; i++ {
		e.Record("BTCUSDT", d("100"))
	}
	cases := []struct {
		price string
		side  string
		size  string
	}{
		{"100.6", "SELL", "0.01"},
		{"101", "SELL", "0.01"},
		{"101.5", "SELL", "0.02"},
		{"102", "SELL", "0.03"},
		{"103", "SELL", "0.05"},
		{"110", "SELL", "0.05"},
		{"99.4", "BUY", "0.01"},
		{"99", "BUY", "0.01"},
		{"98.5", "BUY", "0.02"},
		{"98", "BUY", "0.03"},
		{"97", "BUY", "0.05"},
		{"90", "BUY", "0.05"},
	}
	for _, c := range cases {
		sig, ok := e.Evaluate("BTCUSDT", d(c.price))
		if !ok || sig.Side != c.side {
			t.Fatalf("tick %s = %+v, fired=%v; want %s", c.price, sig, ok, c.side)
		}
		if !sig.Quantity.Equal(d(c.size)) {
			t.Fatalf("tick %s quantity = %s, want %s", c.price, sig.Quantity, c.size)
		}
	}
}

// TestCapClampsSizes pins the cap with a tighter engine (max 0.02): a
// tick more than five band widths out carries 5+ clips raw, but the
// signal must clamp at the configured maximum; a mild tick below the
// cap stays unclamped.
func TestCapClampsSizes(t *testing.T) {
	e := New(20, 8, d("0.005"), d("0.01"), d("0.02"))
	for i := 0; i < 8; i++ {
		feed(e, "BTCUSDT", "100")
	}
	// 103 is 5.32 band widths out (n=9, mean 100.33, dev 24/903 = 2.66%):
	// 5 clips = 0.05 raw, clamped to the 0.02 max.
	sig, ok := feed(e, "BTCUSDT", "103")
	if !ok || sig.Side != "SELL" {
		t.Fatalf("gap-up tick = %+v, fired=%v; want SELL", sig, ok)
	}
	if !sig.Quantity.Equal(d("0.02")) {
		t.Fatalf("signal quantity = %s, want 0.02 (5 clips = 0.05 raw, clamped to max)", sig.Quantity)
	}
	// 101 after the recorded 103: n=10, sum 1004, mean 100.4, dev 0.60% =
	// 1.20 band widths — one clip, below the cap, unclamped.
	sig, ok = feed(e, "BTCUSDT", "101")
	if !ok || sig.Side != "SELL" {
		t.Fatalf("mild gap = %+v, fired=%v; want SELL", sig, ok)
	}
	if !sig.Quantity.Equal(d("0.01")) {
		t.Fatalf("signal quantity = %s, want 0.01 (1 clip, below the cap)", sig.Quantity)
	}
}
