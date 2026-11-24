package strategy

import (
	"strings"
	"testing"

	"github.com/shopspring/decimal"
)

func d(s string) decimal.Decimal { return decimal.RequireFromString(s) }

// newTestEngine: window 20, warmup 8, band 0.5%, qty 0.01 — the service's
// default configuration.
func newTestEngine() *Engine {
	return New(20, 8, d("0.005"), d("0.01"))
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
		if _, ok := e.Observe("BTCUSDT", d("100")); ok {
			t.Fatalf("signal fired before warmup at observation %d", i+1)
		}
	}
	// 8th observation completes warmup; a 1% gap must now fire.
	sig, ok := e.Observe("BTCUSDT", d("101"))
	if !ok || sig.Side != "SELL" {
		t.Fatalf("after warmup = %+v, fired=%v; want SELL", sig, ok)
	}
}

func TestDipBuysAndRallySells(t *testing.T) {
	e := newTestEngine()
	for i := 0; i < 8; i++ {
		e.Observe("BTCUSDT", d("100"))
	}

	// Rally: +1% in one tick -> SELL.
	sig, ok := e.Observe("BTCUSDT", d("101"))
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
	sig, ok = e.Observe("BTCUSDT", d("99"))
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
		p := d("100")
		if i%2 == 1 {
			p = d("100.1")
		}
		if _, ok := e.Observe("BTCUSDT", p); ok {
			t.Fatalf("signal fired inside the band at observation %d", i+1)
		}
	}
}

func TestBandEdgeIsStrict(t *testing.T) {
	// Upper edge: 20 flat ticks at 100 -> mean exactly 100, upper edge
	// exactly 100.5. A price ON the edge must not signal (strict >).
	e := newTestEngine()
	for i := 0; i < 20; i++ {
		e.Observe("BTCUSDT", d("100"))
	}
	if _, ok := e.Observe("BTCUSDT", d("100.5")); ok {
		t.Fatal("price exactly on the upper band must not signal")
	}
	// Window is now [100 x 19, 100.5], mean = 100.025, upper = 100.525125.
	// 100.6 clears it.
	sig, ok := e.Observe("BTCUSDT", d("100.6"))
	if !ok || sig.Side != "SELL" {
		t.Fatalf("above-band tick = %+v, fired=%v; want SELL", sig, ok)
	}

	// Lower edge, fresh engine: mean 100, lower edge exactly 99.5.
	e = newTestEngine()
	for i := 0; i < 20; i++ {
		e.Observe("BTCUSDT", d("100"))
	}
	if _, ok := e.Observe("BTCUSDT", d("99.5")); ok {
		t.Fatal("price exactly on the lower band must not signal")
	}
	// Window [100 x 19, 99.5], mean = 99.975, lower = 99.475125; 99.4 clears it.
	sig, ok = e.Observe("BTCUSDT", d("99.4"))
	if !ok || sig.Side != "BUY" {
		t.Fatalf("below-band tick = %+v, fired=%v; want BUY", sig, ok)
	}
}

func TestSymbolsAreIndependent(t *testing.T) {
	e := newTestEngine()
	// Warm both symbols flat.
	for i := 0; i < 8; i++ {
		e.Observe("BTCUSDT", d("65000"))
		e.Observe("ETHUSDT", d("3500"))
	}
	// BTC gaps up 2% -> SELL; ETH stays on its mean -> nothing.
	sig, ok := e.Observe("BTCUSDT", d("66300"))
	if !ok || sig.Side != "SELL" {
		t.Fatalf("BTC gap = %+v, fired=%v; want SELL", sig, ok)
	}
	if _, ok := e.Observe("ETHUSDT", d("3500")); ok {
		t.Fatal("ETH signaled while flat on its own mean")
	}
	// BTC's signal must not have polluted ETH's window: ETH still quiet.
	if _, ok := e.Observe("ETHUSDT", d("3500")); ok {
		t.Fatal("ETH window polluted by BTC activity")
	}
}

func TestWindowEvictsStalePrices(t *testing.T) {
	e := New(20, 8, d("0.005"), d("0.01"))
	for i := 0; i < 20; i++ {
		e.Observe("BTCUSDT", d("100"))
	}
	// Regime change: 20 ticks at 200 completely turn the window over.
	for i := 0; i < 20; i++ {
		e.Observe("BTCUSDT", d("200"))
	}
	// If eviction worked, the window is 20 x 200: mean 200, and a price of
	// 200 sits ON the mean — no signal. If stale 100s lingered, the mean
	// would sit below 200 and this would fire a SELL.
	if _, ok := e.Observe("BTCUSDT", d("200")); ok {
		t.Fatal("signal after full window turnover — stale prices still in the mean")
	}
}

func TestDegenerateFeedStaysQuiet(t *testing.T) {
	e := newTestEngine()
	// Zero prices would make the mean zero; the engine must hold fire
	// rather than divide into nonsense.
	for i := 0; i < 30; i++ {
		if _, ok := e.Observe("BTCUSDT", decimal.Zero); ok {
			t.Fatal("signal fired on a degenerate zero-price feed")
		}
	}
}
