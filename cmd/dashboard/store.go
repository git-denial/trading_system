package main

import (
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/shopspring/decimal"

	"trading-system/pkg/events"
	"trading-system/pkg/position"
)

const (
	maxPriceHistory = 300
	maxPnLHistory   = 300
)

type posState struct {
	pos       position.Position
	updatedAt int64
}

type dashboardStore struct {
	mu              sync.RWMutex
	maxPosition     decimal.Decimal
	brokerConnected bool
	posDBReady      bool
	riskDBReady     bool

	positions    map[string]posState
	prices       map[string]decimal.Decimal
	priceHistory map[string][]PricePoint
	pnlHistory   []PnLPoint
	inFlight     []dbInFlightOrder
	lastUpdated  time.Time
}

func newDashboardStore(maxPosition decimal.Decimal) *dashboardStore {
	return &dashboardStore{
		maxPosition:  maxPosition,
		positions:    make(map[string]posState),
		prices:       make(map[string]decimal.Decimal),
		priceHistory: make(map[string][]PricePoint),
	}
}

// ---- View models for html/template -----------------------------------------

type PositionRow struct {
	Symbol         string
	Side           string
	SideClass      string
	Quantity       string
	Average        string
	LastPrice      string
	UnrealizedPnL  string
	UnrealizedSign string
	RealizedPnL    string
	RealizedSign   string
	TotalPnL       string
	TotalSign      string
	UtilPct        string
	UtilBarWidth   string
	NearLimit      bool
	UpdatedTime    string
}

type PositionsView struct {
	DBReady     bool
	MaxPosition string
	Rows        []PositionRow
}

type InFlightOrderRow struct {
	OrderID      string
	ShortOrderID string
	Symbol       string
	Side         string
	Quantity     string
	Status       string
	Age          string
	CreatedTime  string
}

type InFlightView struct {
	DBReady       bool
	ReservedCount int
	SubmittedCount int
	Rows          []InFlightOrderRow
}

type SummaryView struct {
	BrokerConnected    bool
	PosDBReady         bool
	RiskDBReady        bool
	OpenSymbols        int
	InFlightCount      int
	ReservedCount      int
	SubmittedCount     int
	TotalRealizedPnL   string
	RealizedSign       string
	TotalUnrealizedPnL string
	UnrealizedSign     string
	TotalPnL           string
	TotalSign          string
	MaxPosition        string
	LastUpdated        string
}

type PageData struct {
	Summary   SummaryView
	Positions PositionsView
	InFlight  InFlightView
}

// ---- JSON payloads for Apache ECharts --------------------------------------

type PricePoint struct {
	Symbol string  `json:"symbol"`
	Time   int64   `json:"time"`
	Price  float64 `json:"price"`
	Volume float64 `json:"volume"`
}

type PnLPoint struct {
	Time          int64   `json:"time"`
	RealizedPnL   float64 `json:"realized_pnl"`
	UnrealizedPnL float64 `json:"unrealized_pnl"`
	TotalPnL      float64 `json:"total_pnl"`
}

type ChartSnapshot struct {
	Prices map[string][]PricePoint `json:"prices"`
	PnL    []PnLPoint              `json:"pnl"`
}

// ---- Mutations -------------------------------------------------------------

func (s *dashboardStore) SetBrokerConnected(connected bool) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.brokerConnected == connected {
		return false
	}
	s.brokerConnected = connected
	return true
}

func (s *dashboardStore) ApplyMarketTick(tick events.MarketTick) (PricePoint, *PnLPoint) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.prices[tick.Symbol] = tick.Price
	ts := tick.Time
	if ts <= 0 {
		ts = time.Now().UnixMilli()
	}

	pt := PricePoint{
		Symbol: tick.Symbol,
		Time:   ts,
		Price:  tick.Price.InexactFloat64(),
		Volume: tick.Volume.InexactFloat64(),
	}
	hist := append(s.priceHistory[tick.Symbol], pt)
	if len(hist) > maxPriceHistory {
		hist = hist[len(hist)-maxPriceHistory:]
	}
	s.priceHistory[tick.Symbol] = hist
	s.lastUpdated = time.Now()

	// Emit a PnL point when there is open exposure on this symbol so the
	// unrealized PnL curve tracks live mark-to-market movement.
	if ps, ok := s.positions[tick.Symbol]; ok && !ps.pos.Quantity.IsZero() {
		pnlPt := s.appendPnLPointLocked(ts)
		return pt, &pnlPt
	}
	return pt, nil
}

func (s *dashboardStore) ApplyPositionUpdated(upd events.PositionUpdated) PnLPoint {
	s.mu.Lock()
	defer s.mu.Unlock()

	ts := upd.Time
	if ts <= 0 {
		ts = time.Now().UnixMilli()
	}
	s.positions[upd.Symbol] = posState{
		pos: position.Position{
			Quantity:    upd.Quantity,
			Average:     upd.Average,
			RealizedPnL: upd.RealizedPnL,
		},
		updatedAt: ts,
	}
	s.posDBReady = true
	s.lastUpdated = time.Now()
	return s.appendPnLPointLocked(ts)
}

func (s *dashboardStore) SyncPositionsFromDB(ready bool, rows map[string]position.Position) bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	changed := s.posDBReady != ready
	s.posDBReady = ready

	if !ready {
		if len(s.positions) > 0 {
			s.positions = make(map[string]posState)
			s.pnlHistory = nil
			changed = true
		}
		return changed
	}

	// Remove symbols wiped from DB (e.g. after reset).
	for sym := range s.positions {
		if _, ok := rows[sym]; !ok {
			delete(s.positions, sym)
			changed = true
		}
	}

	now := time.Now().UnixMilli()
	for sym, p := range rows {
		cur, exists := s.positions[sym]
		if !exists ||
			!cur.pos.Quantity.Equal(p.Quantity) ||
			!cur.pos.Average.Equal(p.Average) ||
			!cur.pos.RealizedPnL.Equal(p.RealizedPnL) {
			s.positions[sym] = posState{pos: p, updatedAt: now}
			changed = true
		}
	}

	if changed {
		s.lastUpdated = time.Now()
		if len(s.pnlHistory) == 0 && len(s.positions) > 0 {
			s.appendPnLPointLocked(now)
		}
	}
	return changed
}

func (s *dashboardStore) SyncInFlightFromDB(ready bool, orders []dbInFlightOrder) bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	changed := s.riskDBReady != ready
	s.riskDBReady = ready

	if !ready {
		if len(s.inFlight) > 0 {
			s.inFlight = nil
			changed = true
		}
		return changed
	}

	if len(s.inFlight) != len(orders) {
		changed = true
	} else {
		for i := range orders {
			if s.inFlight[i].OrderID != orders[i].OrderID ||
				s.inFlight[i].Status != orders[i].Status ||
				!s.inFlight[i].Quantity.Equal(orders[i].Quantity) ||
				s.inFlight[i].UpdatedAt != orders[i].UpdatedAt {
				changed = true
				break
			}
		}
	}

	if changed {
		cp := make([]dbInFlightOrder, len(orders))
		copy(cp, orders)
		s.inFlight = cp
		s.lastUpdated = time.Now()
	}
	return changed
}

func (s *dashboardStore) appendPnLPointLocked(ts int64) PnLPoint {
	realized, unrealized, total := s.totalsLocked()
	pt := PnLPoint{
		Time:          ts,
		RealizedPnL:   realized.InexactFloat64(),
		UnrealizedPnL: unrealized.InexactFloat64(),
		TotalPnL:      total.InexactFloat64(),
	}
	s.pnlHistory = append(s.pnlHistory, pt)
	if len(s.pnlHistory) > maxPnLHistory {
		s.pnlHistory = s.pnlHistory[len(s.pnlHistory)-maxPnLHistory:]
	}
	return pt
}

func (s *dashboardStore) totalsLocked() (realized, unrealized, total decimal.Decimal) {
	realized = decimal.Zero
	unrealized = decimal.Zero

	for sym, ps := range s.positions {
		realized = realized.Add(ps.pos.RealizedPnL)
		if !ps.pos.Quantity.IsZero() {
			if lastPx, ok := s.prices[sym]; ok && lastPx.IsPositive() {
				unrealized = unrealized.Add(ps.pos.Quantity.Mul(lastPx.Sub(ps.pos.Average)))
			}
		}
	}
	return realized, unrealized, realized.Add(unrealized)
}

// ---- Queries & View Builders -----------------------------------------------

func (s *dashboardStore) pageData() PageData {
	return PageData{
		Summary:   s.summaryView(),
		Positions: s.positionsView(),
		InFlight:  s.inFlightView(),
	}
}

func (s *dashboardStore) summaryView() SummaryView {
	s.mu.RLock()
	defer s.mu.RUnlock()

	realized, unrealized, total := s.totalsLocked()
	openSymbols := 0
	for _, ps := range s.positions {
		if !ps.pos.Quantity.IsZero() {
			openSymbols++
		}
	}

	reserved, submitted := 0, 0
	for _, o := range s.inFlight {
		switch o.Status {
		case "RESERVED":
			reserved++
		case "SUBMITTED":
			submitted++
		}
	}

	lastUpdated := "--"
	if !s.lastUpdated.IsZero() {
		lastUpdated = s.lastUpdated.Format("15:04:05")
	}

	return SummaryView{
		BrokerConnected:    s.brokerConnected,
		PosDBReady:         s.posDBReady,
		RiskDBReady:        s.riskDBReady,
		OpenSymbols:        openSymbols,
		InFlightCount:      len(s.inFlight),
		ReservedCount:      reserved,
		SubmittedCount:     submitted,
		TotalRealizedPnL:   formatSignedUSD(realized),
		RealizedSign:       signClass(realized),
		TotalUnrealizedPnL: formatSignedUSD(unrealized),
		UnrealizedSign:     signClass(unrealized),
		TotalPnL:           formatSignedUSD(total),
		TotalSign:          signClass(total),
		MaxPosition:        s.maxPosition.StringFixed(2),
		LastUpdated:        lastUpdated,
	}
}

func (s *dashboardStore) positionsView() PositionsView {
	s.mu.RLock()
	defer s.mu.RUnlock()

	syms := make([]string, 0, len(s.positions))
	for sym := range s.positions {
		syms = append(syms, sym)
	}
	sort.Strings(syms)

	rows := make([]PositionRow, 0, len(syms))
	for _, sym := range syms {
		ps := s.positions[sym]
		qty := ps.pos.Quantity

		side, sideClass := "FLAT", "flat"
		if qty.IsPositive() {
			side, sideClass = "LONG", "long"
		} else if qty.IsNegative() {
			side, sideClass = "SHORT", "short"
		}

		lastPriceStr := "--"
		unrealized := decimal.Zero
		if lastPx, ok := s.prices[sym]; ok && lastPx.IsPositive() {
			lastPriceStr = "$" + lastPx.StringFixed(2)
			if !qty.IsZero() {
				unrealized = qty.Mul(lastPx.Sub(ps.pos.Average))
			}
		}

		total := ps.pos.RealizedPnL.Add(unrealized)

		util := decimal.Zero
		if s.maxPosition.IsPositive() {
			util = qty.Abs().Div(s.maxPosition).Mul(decimal.NewFromInt(100))
		}
		bar := util
		if bar.GreaterThan(decimal.NewFromInt(100)) {
			bar = decimal.NewFromInt(100)
		}

		updatedStr := "--"
		if ps.updatedAt > 0 {
			updatedStr = time.UnixMilli(ps.updatedAt).Format("15:04:05")
		}

		rows = append(rows, PositionRow{
			Symbol:         sym,
			Side:           side,
			SideClass:      sideClass,
			Quantity:       qty.StringFixed(4),
			Average:        "$" + ps.pos.Average.StringFixed(2),
			LastPrice:      lastPriceStr,
			UnrealizedPnL:  formatSignedUSD(unrealized),
			UnrealizedSign: signClass(unrealized),
			RealizedPnL:    formatSignedUSD(ps.pos.RealizedPnL),
			RealizedSign:   signClass(ps.pos.RealizedPnL),
			TotalPnL:       formatSignedUSD(total),
			TotalSign:      signClass(total),
			UtilPct:        util.StringFixed(0) + "%",
			UtilBarWidth:   bar.StringFixed(0),
			NearLimit:      util.GreaterThanOrEqual(decimal.NewFromInt(80)),
			UpdatedTime:    updatedStr,
		})
	}

	return PositionsView{
		DBReady:     s.posDBReady,
		MaxPosition: s.maxPosition.StringFixed(2),
		Rows:        rows,
	}
}

func (s *dashboardStore) inFlightView() InFlightView {
	s.mu.RLock()
	defer s.mu.RUnlock()

	now := time.Now()
	reserved, submitted := 0, 0
	rows := make([]InFlightOrderRow, 0, len(s.inFlight))
	for _, o := range s.inFlight {
		switch o.Status {
		case "RESERVED":
			reserved++
		case "SUBMITTED":
			submitted++
		}

		shortID := o.OrderID
		if len(shortID) > 12 {
			shortID = shortID[:12]
		}

		age := now.Sub(time.UnixMilli(o.CreatedAt))
		if age < 0 {
			age = 0
		}

		rows = append(rows, InFlightOrderRow{
			OrderID:      o.OrderID,
			ShortOrderID: shortID,
			Symbol:       o.Symbol,
			Side:         o.Side,
			Quantity:     o.Quantity.StringFixed(4),
			Status:       o.Status,
			Age:          formatAge(age),
			CreatedTime:  time.UnixMilli(o.CreatedAt).Format("15:04:05"),
		})
	}

	return InFlightView{
		DBReady:        s.riskDBReady,
		ReservedCount:  reserved,
		SubmittedCount: submitted,
		Rows:           rows,
	}
}

func (s *dashboardStore) chartSnapshot() ChartSnapshot {
	s.mu.RLock()
	defer s.mu.RUnlock()

	prices := make(map[string][]PricePoint, len(s.priceHistory))
	for sym, pts := range s.priceHistory {
		cp := make([]PricePoint, len(pts))
		copy(cp, pts)
		prices[sym] = cp
	}
	pnl := make([]PnLPoint, len(s.pnlHistory))
	copy(pnl, s.pnlHistory)

	return ChartSnapshot{
		Prices: prices,
		PnL:    pnl,
	}
}

func (s *dashboardStore) inFlightCount() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.inFlight)
}

func (s *dashboardStore) inFlightDigest() string {
	s.mu.RLock()
	defer s.mu.RUnlock()

	var b strings.Builder
	fmt.Fprintf(&b, "ready=%t;", s.riskDBReady)
	for _, o := range s.inFlight {
		fmt.Fprintf(&b, "%s:%s:%s;", o.OrderID, o.Status, o.Quantity.String())
	}
	return b.String()
}

func (s *dashboardStore) summaryDigest() string {
	s.mu.RLock()
	defer s.mu.RUnlock()

	realized, unrealized, total := s.totalsLocked()
	return fmt.Sprintf("b=%t;p=%t;r=%t;n=%d;rz=%s;uz=%s;tz=%s",
		s.brokerConnected, s.posDBReady, s.riskDBReady,
		len(s.inFlight), realized.String(), unrealized.String(), total.String())
}

func formatSignedUSD(d decimal.Decimal) string {
	if d.IsNegative() {
		return "-$" + d.Abs().StringFixed(2)
	}
	if d.IsPositive() {
		return "+$" + d.StringFixed(2)
	}
	return "$0.00"
}

func signClass(d decimal.Decimal) string {
	if d.IsPositive() {
		return "pos"
	}
	if d.IsNegative() {
		return "neg"
	}
	return "zero"
}

func formatAge(d time.Duration) string {
	if d < time.Second {
		return fmt.Sprintf("%dms", d.Milliseconds())
	}
	if d < time.Minute {
		return fmt.Sprintf("%.1fs", d.Seconds())
	}
	return d.Round(time.Second).String()
}

func marshalJSON(v any) (string, error) {
	b, err := json.Marshal(v)
	if err != nil {
		return "", err
	}
	return string(b), nil
}
