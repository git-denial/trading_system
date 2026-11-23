// Package market implements a deterministic, regime-switching, multi-symbol
// tick simulator for the market-data service.
//
// The generator it replaces produced one symbol at a fixed 1s cadence, with
// prices jittering around a constant base and a fixed volume — fine for
// smoke tests, useless for exercising a trading pipeline. This one models:
//
//   - multiple instruments (DefaultInstruments) with different price
//     scales, per-tick volatilities and tick cadences;
//   - regime switching: calm ranges, rallies, selloffs and high-volatility
//     chop, each holding for a random number of ticks before re-rolling;
//   - rare gap shocks (news): an instant price jump that kicks the
//     instrument into the volatile regime with a volume spike;
//   - jittered tick intervals plus occasional news bursts — several ticks
//     arriving within a few hundred milliseconds;
//   - volume that scales with volatility instead of staying constant.
//
// Everything runs off one *rand.Rand seeded once, so a run reproduces from
// its seed. Time is injected: Advance(now) emits every tick whose scheduled
// slot has arrived, and tick timestamps stay on their scheduled slots even
// when the driver wakes late — a slow driver delays ticks, it never
// rewrites them.
package market

import (
	"fmt"
	"math"
	"math/rand"
	"time"

	"github.com/shopspring/decimal"
)

// Instrument describes one simulated symbol. BaseVol is the per-tick return
// sigma in calm conditions (0.0008 = 8 basis points of the price).
type Instrument struct {
	Symbol     string
	StartPrice float64
	BaseVolume float64
	BaseVol    float64
	BaseEvery  time.Duration
}

// DefaultInstruments is the feed the market-data service publishes. SOL's
// cadence is slower so the three streams interleave naturally instead of
// firing in lockstep.
func DefaultInstruments() []Instrument {
	return []Instrument{
		{Symbol: "BTCUSDT", StartPrice: 65000, BaseVolume: 0.25, BaseVol: 0.0008, BaseEvery: 1 * time.Second},
		{Symbol: "ETHUSDT", StartPrice: 3500, BaseVolume: 3.5, BaseVol: 0.0015, BaseEvery: 1 * time.Second},
		{Symbol: "SOLUSDT", StartPrice: 150, BaseVolume: 40, BaseVol: 0.003, BaseEvery: 1300 * time.Millisecond},
	}
}

// Tick is one simulated market tick. Time is the scheduled slot in unix
// milliseconds, not the emit time — replaying a seed produces identical
// ticks regardless of driver speed.
type Tick struct {
	Symbol string
	Price  decimal.Decimal
	Volume decimal.Decimal
	Time   int64
}

// regime is a market mood: an expected per-tick return (drift) and a
// volatility multiplier applied to Instrument.BaseVol.
type regime struct {
	name   string
	drift  float64
	volMul float64
}

var regimes = []regime{
	{name: "calm", drift: 0, volMul: 1},
	{name: "rally", drift: 0.0012, volMul: 1.6},
	{name: "selloff", drift: -0.0012, volMul: 1.6},
	{name: "volatile", drift: 0, volMul: 4},
}

// regimeWeight[i] is the probability of rolling regimes[i]; regimeHold[i]
// is the inclusive range of ticks a regime holds before re-rolling.
var (
	regimeWeight = []float64{0.5, 0.2, 0.2, 0.1}
	regimeHold   = [][2]int{{20, 120}, {8, 30}, {8, 30}, {5, 15}}
)

const (
	shockProb = 0.008 // per tick: gap move (news), enters volatile regime
	shockMin  = 0.003 // gap size range, as a fraction of price
	shockMax  = 0.015

	burstProb = 0.015 // per tick: the next few ticks arrive fast
	burstMin  = 3
	burstMax  = 6

	fastGapMin = 120 * time.Millisecond
	fastGapRnd = 180 * time.Millisecond // burst gap in [fastGapMin, +fastGapRnd)

	jitterLo = 0.7 // normal interval = BaseEvery * [jitterLo, jitterHi]
	jitterHi = 1.4

	maxReturn = 0.05 // hard cap on any single-tick return (defense in depth)
	priceFrac = 0.05 // price never falls below StartPrice * priceFrac
)

type instrumentState struct {
	inst   Instrument
	price  float64
	reg    int       // index into regimes
	left   int       // ticks left in the current regime
	burst  int       // fast ticks still owed
	next   time.Time // next scheduled tick
	lastMs int64     // last emitted timestamp, for strict monotonicity
}

// Simulator advances a set of instruments against an injected clock. It is
// not safe for concurrent use — drive it from one goroutine, the way the
// market-data service does.
type Simulator struct {
	insts []*instrumentState
	rng   *rand.Rand

	// Debug, when non-nil, receives human-readable regime changes, shocks
	// and bursts. Tests leave it nil; the service wires it to its logger.
	Debug func(format string, args ...any)
}

// New returns a Simulator whose clock starts now.
func New(seed int64, instruments ...Instrument) *Simulator {
	return NewAt(time.Now(), seed, instruments...)
}

// NewAt returns a Simulator whose clock starts at start. Tests use a fixed
// time so scheduling is fully deterministic.
func NewAt(start time.Time, seed int64, instruments ...Instrument) *Simulator {
	if len(instruments) == 0 {
		panic("market: at least one instrument required")
	}
	rng := rand.New(rand.NewSource(seed))
	s := &Simulator{rng: rng}
	for _, inst := range instruments {
		switch {
		case inst.StartPrice <= 0:
			panic(fmt.Sprintf("market: %s: StartPrice must be positive", inst.Symbol))
		case inst.BaseVolume <= 0:
			panic(fmt.Sprintf("market: %s: BaseVolume must be positive", inst.Symbol))
		case inst.BaseVol <= 0:
			panic(fmt.Sprintf("market: %s: BaseVol must be positive", inst.Symbol))
		case inst.BaseEvery <= 0:
			panic(fmt.Sprintf("market: %s: BaseEvery must be positive", inst.Symbol))
		}
		st := &instrumentState{inst: inst, price: inst.StartPrice}
		st.rollRegime(s)
		st.next = start.Add(jittered(inst.BaseEvery, s.rng))
		s.insts = append(s.insts, st)
	}
	return s
}

// NextDue is the earliest scheduled tick time across all instruments. The
// driver sleeps until this moment, then calls Advance.
func (s *Simulator) NextDue() time.Time {
	st := s.nextInstrument()
	if st == nil {
		return time.Time{} // unreachable: New rejects empty instrument sets
	}
	return st.next
}

// Advance emits every tick scheduled at or before now, in chronological
// order, and returns them (possibly empty). A late wake emits the backlog
// unchanged: timestamps stay on their scheduled slots.
func (s *Simulator) Advance(now time.Time) []Tick {
	var out []Tick
	for {
		st := s.nextInstrument()
		if st == nil || st.next.After(now) {
			return out
		}
		out = append(out, s.advanceOne(st, st.next))
	}
}

// advanceOne moves st exactly one tick forward; at is its scheduled slot.
// The RNG draw order is fixed, which is what makes a seed reproduce a run.
func (s *Simulator) advanceOne(st *instrumentState, at time.Time) Tick {
	// 1. Price: regime drift + volatility, unless a shock lands this tick.
	//    Volume breathes with the same randomness.
	shock := s.rng.Float64() < shockProb
	ret := regimes[st.reg].drift + regimes[st.reg].volMul*st.inst.BaseVol*s.gauss()
	volume := st.inst.BaseVolume * (0.6 + s.rng.Float64()) // 0.6x .. 1.6x
	var shockPct float64
	if shock {
		jump := shockMin + s.rng.Float64()*(shockMax-shockMin)
		if s.rng.Float64() < 0.5 {
			jump = -jump
		}
		shockPct = jump * 100
		ret += jump
		volume *= 4 + 6*s.rng.Float64() // 4x .. 10x
	}
	ret = clamp(ret, -maxReturn, maxReturn)
	st.price *= 1 + ret
	if floor := st.inst.StartPrice * priceFrac; st.price < floor {
		st.price = floor
	}

	// 2. Timestamp: the scheduled slot, strictly increasing per symbol.
	ms := at.UnixMilli()
	if ms <= st.lastMs {
		ms = st.lastMs + 1
	}
	st.lastMs = ms

	tick := Tick{
		Symbol: st.inst.Symbol,
		Price:  decimal.NewFromFloat(st.price).Round(2),
		Volume: decimal.NewFromFloat(volume).Round(4),
		Time:   ms,
	}

	// 3. Regime bookkeeping. A shock enters volatile directly with a fresh
	//    hold; otherwise the current regime runs out its hold and re-rolls.
	if shock {
		st.setRegime(len(regimes)-1, s)
		s.debugf("%s SHOCK: gap %+.2f%% — entering volatile regime", st.inst.Symbol, shockPct)
	} else if st.left--; st.left <= 0 {
		was := regimes[st.reg].name
		st.rollRegime(s)
		if name := regimes[st.reg].name; name != was {
			s.debugf("%s: regime %s -> %s", st.inst.Symbol, was, name)
		}
	}

	// 4. Cadence: an active burst owes fast gaps; otherwise a jittered
	//    normal interval, with a small chance of starting a burst.
	switch {
	case st.burst > 0:
		st.burst--
		st.next = at.Add(fastGap(s.rng))
	case s.rng.Float64() < burstProb:
		st.burst = burstMin - 1 + s.rng.Intn(burstMax-burstMin+1)
		st.next = at.Add(fastGap(s.rng))
		s.debugf("%s: news burst — next %d ticks arrive fast", st.inst.Symbol, st.burst+1)
	default:
		st.next = at.Add(jittered(st.inst.BaseEvery, s.rng))
	}

	return tick
}

// nextInstrument returns the instrument with the earliest scheduled tick.
func (s *Simulator) nextInstrument() *instrumentState {
	var best *instrumentState
	for _, st := range s.insts {
		if best == nil || st.next.Before(best.next) {
			best = st
		}
	}
	return best
}

// rollRegime picks the next regime by weight and sets a fresh hold.
func (st *instrumentState) rollRegime(s *Simulator) {
	r := s.rng.Float64()
	idx := len(regimes) - 1
	for i, w := range regimeWeight {
		if r < w {
			idx = i
			break
		}
		r -= w
	}
	st.setRegime(idx, s)
}

// setRegime forces a specific regime with a fresh random hold.
func (st *instrumentState) setRegime(idx int, s *Simulator) {
	st.reg = idx
	lo, hi := regimeHold[idx][0], regimeHold[idx][1]
	st.left = lo + s.rng.Intn(hi-lo+1)
}

// gauss returns one standard-normal draw (Box-Muller). 1-rng.Float64()
// keeps the log() argument inside (0, 1] — never zero, never negative.
func (s *Simulator) gauss() float64 {
	u1 := 1 - s.rng.Float64()
	u2 := s.rng.Float64()
	return math.Sqrt(-2*math.Log(u1)) * math.Cos(2*math.Pi*u2)
}

func jittered(base time.Duration, rng *rand.Rand) time.Duration {
	f := jitterLo + (jitterHi-jitterLo)*rng.Float64()
	return time.Duration(float64(base) * f)
}

func fastGap(rng *rand.Rand) time.Duration {
	return fastGapMin + time.Duration(rng.Int63n(int64(fastGapRnd)))
}

func clamp(v, lo, hi float64) float64 {
	if v < lo {
		return lo
	}
	if v > hi {
		return hi
	}
	return v
}

func (s *Simulator) debugf(format string, args ...any) {
	if s.Debug != nil {
		s.Debug(format, args...)
	}
}
