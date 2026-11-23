package market

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/shopspring/decimal"
)

func TestNewRejectsBadInstruments(t *testing.T) {
	cases := [][]Instrument{
		{},
		{{Symbol: "X", StartPrice: 0, BaseVolume: 1, BaseVol: 0.001, BaseEvery: time.Second}},
		{{Symbol: "X", StartPrice: 100, BaseVolume: 0, BaseVol: 0.001, BaseEvery: time.Second}},
		{{Symbol: "X", StartPrice: 100, BaseVolume: 1, BaseVol: 0, BaseEvery: time.Second}},
		{{Symbol: "X", StartPrice: 100, BaseVolume: 1, BaseVol: 0.001, BaseEvery: 0}},
	}
	for i, insts := range cases {
		func() {
			defer func() {
				if recover() == nil {
					t.Errorf("case %d: NewAt should panic on bad instruments", i)
				}
			}()
			NewAt(time.Unix(0, 0), 1, insts...)
		}()
	}
}

// The whole point of the seed: the same seed must reproduce the same run
// byte for byte. decimal.Decimal cannot be compared with == (big.Int
// pointers), so compare rendered strings.
func TestSameSeedReproducesRun(t *testing.T) {
	run := func() []string {
		t0 := time.Unix(1700000000, 0)
		s := NewAt(t0, 42, DefaultInstruments()...)
		var lines []string
		for now := t0; now.Before(t0.Add(60 * time.Second)); now = now.Add(250 * time.Millisecond) {
			for _, tk := range s.Advance(now) {
				lines = append(lines, fmt.Sprintf("%s %s %s %d", tk.Symbol, tk.Price, tk.Volume, tk.Time))
			}
		}
		return lines
	}
	a, b := run(), run()
	if len(a) < 100 {
		t.Fatalf("suspiciously few ticks in 60s: %d", len(a))
	}
	for i := range a {
		if a[i] != b[i] {
			t.Fatalf("divergence at tick %d: %q vs %q", i, a[i], b[i])
		}
	}
}

func TestSchedulingWindow(t *testing.T) {
	t0 := time.Unix(1700000000, 0)
	s := NewAt(t0, 7, DefaultInstruments()...)

	if ticks := s.Advance(t0); len(ticks) != 0 {
		t.Fatalf("Advance at t0 emitted %d ticks, want 0 (first tick is due later)", len(ticks))
	}

	// The 1s instruments jitter into [0.7s, 1.4s]; SOL's 1.3s base jitters
	// into [0.91s, 1.82s]. The earliest of the three therefore always lands
	// inside [0.7s, 1.4s].
	due := s.NextDue()
	lo, hi := t0.Add(700*time.Millisecond), t0.Add(1400*time.Millisecond)
	if due.Before(lo) || due.After(hi) {
		t.Fatalf("NextDue = %v, want within [%v, %v]", due, lo, hi)
	}

	// A driver that slept 10s gets the whole backlog at once, with each
	// tick still stamped with its scheduled slot.
	ticks := s.Advance(t0.Add(10 * time.Second))
	perSymbol := map[string]int{}
	for _, tk := range ticks {
		perSymbol[tk.Symbol]++
		if tk.Time > t0.Add(10*time.Second).UnixMilli() {
			t.Fatalf("tick scheduled after now: %d", tk.Time)
		}
	}
	for _, sym := range []string{"BTCUSDT", "ETHUSDT", "SOLUSDT"} {
		// Worst case cadence: 1.4s for BTC/ETH (>= 7 in 10s), 1.82s for
		// SOL (>= 5). Assert >= 3 to leave huge margin.
		if perSymbol[sym] < 3 {
			t.Fatalf("%s: only %d tick(s) in 10s — cadence broken", sym, perSymbol[sym])
		}
	}
	if due2 := s.NextDue(); !due2.After(t0.Add(10 * time.Second)) {
		t.Fatalf("after Advance(+10s), NextDue = %v, want > t0+10s", due2)
	}
}

// The statistical contract over a long run: prices stay positive and sane,
// timestamps are strictly increasing per symbol and non-decreasing globally
// (Advance emits chronologically), every symbol keeps ticking, the price
// actually moves, and shocks/bursts/regime changes all occur (their per-tick
// probabilities make their absence over ~6000 ticks effectively impossible).
func TestLongRunProperties(t *testing.T) {
	t0 := time.Unix(1700000000, 0)
	insts := DefaultInstruments()
	bounds := map[string][2]decimal.Decimal{}
	for _, in := range insts {
		bounds[in.Symbol] = [2]decimal.Decimal{
			decimal.NewFromFloat(in.StartPrice * priceFrac), // simulator floor
			decimal.NewFromFloat(in.StartPrice * 20),        // generous sanity ceiling
		}
	}

	s := NewAt(t0, 99, insts...)
	var events []string
	s.Debug = func(f string, a ...any) { events = append(events, fmt.Sprintf(f, a...)) }

	lastPerSymbol := map[string]int64{}
	loPrice, hiPrice := map[string]decimal.Decimal{}, map[string]decimal.Decimal{}
	perSymbol := map[string]int{}
	var lastGlobal int64
	total := 0

	now, end := t0, t0.Add(2000*time.Second)
	for now.Before(end) {
		for _, tk := range s.Advance(now) {
			total++
			perSymbol[tk.Symbol]++

			if prev, ok := lastPerSymbol[tk.Symbol]; ok && tk.Time <= prev {
				t.Fatalf("%s: timestamp not strictly increasing: %d after %d", tk.Symbol, tk.Time, prev)
			}
			lastPerSymbol[tk.Symbol] = tk.Time
			if tk.Time < lastGlobal {
				t.Fatalf("Advance emitted out of order: %d after %d", tk.Time, lastGlobal)
			}
			lastGlobal = tk.Time

			if !tk.Price.IsPositive() || !tk.Volume.IsPositive() {
				t.Fatalf("%s: non-positive price/volume: %s %s", tk.Symbol, tk.Price, tk.Volume)
			}
			b := bounds[tk.Symbol]
			if tk.Price.LessThan(b[0]) || tk.Price.GreaterThan(b[1]) {
				t.Fatalf("%s: price %s outside sane bounds [%s, %s]", tk.Symbol, tk.Price, b[0], b[1])
			}
			if cur, ok := loPrice[tk.Symbol]; !ok || tk.Price.LessThan(cur) {
				loPrice[tk.Symbol] = tk.Price
			}
			if cur, ok := hiPrice[tk.Symbol]; !ok || tk.Price.GreaterThan(cur) {
				hiPrice[tk.Symbol] = tk.Price
			}
		}
		now = now.Add(1 * time.Second)
	}

	// ~2000 ticks per 1s-symbol, ~1538 for SOL: assert generously below.
	for _, in := range insts {
		if perSymbol[in.Symbol] < 1000 {
			t.Errorf("%s: only %d ticks over 2000s", in.Symbol, perSymbol[in.Symbol])
		}
	}
	if total < 4000 {
		t.Errorf("total ticks = %d, want >= 4000", total)
	}

	// Prices must actually trade in a range, not sit still.
	for _, in := range insts {
		spread := hiPrice[in.Symbol].Sub(loPrice[in.Symbol])
		rel := spread.Div(decimal.NewFromFloat(in.StartPrice))
		if rel.LessThanOrEqual(decimal.NewFromFloat(0.002)) {
			t.Errorf("%s: price barely moved over 2000s (spread %s = %s of start)", in.Symbol, spread, rel.StringFixed(4))
		}
	}

	joined := strings.Join(events, "\n")
	for _, want := range []string{"SHOCK", "burst", "regime"} {
		if !strings.Contains(joined, want) {
			t.Errorf("2000s run never produced a %q event (%d debug events total) — dynamics broken?", want, len(events))
		}
	}
}

// The chaos harness and downstream consumers rely on ticks being ordinary
// data: a Tick from the simulator converts 1:1 into an events.MarketTick.
// This pins the fields the service maps over.
func TestTickCarriesWireFields(t *testing.T) {
	t0 := time.Unix(1700000000, 0)
	s := NewAt(t0, 5, DefaultInstruments()...)
	ticks := s.Advance(t0.Add(3 * time.Second))
	if len(ticks) == 0 {
		t.Fatal("no ticks in 3s")
	}
	for _, tk := range ticks {
		if tk.Symbol == "" || tk.Time <= 0 {
			t.Fatalf("tick missing identity fields: %+v", tk)
		}
		if !tk.Price.IsPositive() || !tk.Volume.IsPositive() {
			t.Fatalf("tick with non-positive price/volume: %+v", tk)
		}
	}
}
