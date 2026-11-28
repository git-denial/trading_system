package main

import (
	"bufio"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/shopspring/decimal"

	"trading-system/internal/storage"
	"trading-system/pkg/events"
)

func TestReadPositionsAndInFlight(t *testing.T) {
	dir := t.TempDir()
	posPath := filepath.Join(dir, "position.db")
	riskPath := filepath.Join(dir, "risk.db")

	// Missing DBs must return ready=false without failing.
	if ready, _, err := readPositionsDB(posPath); err != nil || ready {
		t.Fatalf("missing posDB = (%v, %v), want (false, nil)", ready, err)
	}
	if ready, _, err := readInFlightDB(riskPath); err != nil || ready {
		t.Fatalf("missing riskDB = (%v, %v), want (false, nil)", ready, err)
	}

	posDB, err := storage.OpenDB(posPath)
	if err != nil {
		t.Fatalf("open posDB: %v", err)
	}
	defer posDB.Close()
	ps, err := storage.NewPositionStore(posDB)
	if err != nil {
		t.Fatalf("migrate posDB: %v", err)
	}

	riskDB, err := storage.OpenDB(riskPath)
	if err != nil {
		t.Fatalf("open riskDB: %v", err)
	}
	defer riskDB.Close()
	rs, err := storage.NewRiskStore(riskDB)
	if err != nil {
		t.Fatalf("migrate riskDB: %v", err)
	}

	fill := events.OrderFilled{
		OrderID:     "ord-1",
		ExecutionID: "exec-1",
		Symbol:      "BTCUSDT",
		Side:        "BUY",
		Quantity:    decimal.RequireFromString("0.05"),
		Price:       decimal.RequireFromString("65000"),
		Time:        time.Now().UnixMilli(),
	}
	if _, err := ps.ApplyFillTx(context.Background(), fill); err != nil {
		t.Fatalf("apply fill: %v", err)
	}

	intent := events.OrderIntent{
		ID:       uuid.NewString(),
		Symbol:   "ETHUSDT",
		Side:     "SELL",
		Quantity: decimal.RequireFromString("0.02"),
		Price:    decimal.RequireFromString("3500"),
		Time:     time.Now().UnixMilli(),
	}
	order := events.OrderCreated{
		OrderID:  "ord-inflight-1",
		Symbol:   "ETHUSDT",
		Side:     "SELL",
		Quantity: decimal.RequireFromString("0.02"),
		Price:    decimal.RequireFromString("3500"),
		Time:     time.Now().UnixMilli(),
	}
	if _, _, err := rs.ApproveAndReserve(context.Background(), intent, order, decimal.RequireFromString("0.2")); err != nil {
		t.Fatalf("approve: %v", err)
	}

	ready, posRows, err := readPositionsDB(posPath)
	if err != nil || !ready {
		t.Fatalf("readPositionsDB = (%v, %v), want ready=true", ready, err)
	}
	if got := posRows["BTCUSDT"].Quantity; !got.Equal(decimal.RequireFromString("0.05")) {
		t.Fatalf("BTCUSDT qty = %s, want 0.05", got)
	}

	ready, orders, err := readInFlightDB(riskPath)
	if err != nil || !ready {
		t.Fatalf("readInFlightDB = (%v, %v), want ready=true", ready, err)
	}
	if len(orders) != 1 || orders[0].OrderID != "ord-inflight-1" || orders[0].Status != "RESERVED" {
		t.Fatalf("orders = %+v, want 1 RESERVED order", orders)
	}
}

func TestStorePnLAndRingBuffer(t *testing.T) {
	store := newDashboardStore(decimal.RequireFromString("0.2"))

	// Open long 0.1 BTC @ 65000, realized 10.
	store.ApplyPositionUpdated(events.PositionUpdated{
		Symbol:      "BTCUSDT",
		Quantity:    decimal.RequireFromString("0.1"),
		Average:     decimal.RequireFromString("65000"),
		RealizedPnL: decimal.RequireFromString("10"),
		Time:        1000,
	})

	// Tick at 66000 -> unrealized = 0.1 * (66000 - 65000) = +100, total = +110.
	_, pnlPt := store.ApplyMarketTick(events.MarketTick{
		Symbol: "BTCUSDT",
		Price:  decimal.RequireFromString("66000"),
		Volume: decimal.RequireFromString("0.5"),
		Time:   2000,
	})
	if pnlPt == nil || pnlPt.UnrealizedPnL != 100 || pnlPt.TotalPnL != 110 {
		t.Fatalf("pnlPt = %+v, want unrealized=100 total=110", pnlPt)
	}

	sum := store.summaryView()
	if sum.TotalUnrealizedPnL != "+$100.00" || sum.TotalPnL != "+$110.00" {
		t.Fatalf("summary = %+v", sum)
	}

	// Verify ring buffer stays bounded at maxPriceHistory.
	for i := 0; i < maxPriceHistory+50; i++ {
		store.ApplyMarketTick(events.MarketTick{
			Symbol: "ETHUSDT",
			Price:  decimal.RequireFromString("3500"),
			Volume: decimal.RequireFromString("1"),
			Time:   int64(3000 + i),
		})
	}
	snap := store.chartSnapshot()
	if len(snap.Prices["ETHUSDT"]) != maxPriceHistory {
		t.Fatalf("ETHUSDT history len = %d, want %d", len(snap.Prices["ETHUSDT"]), maxPriceHistory)
	}
}

func TestHTTPEndpointsAndSSEFraming(t *testing.T) {
	tmpl, err := loadTemplates()
	if err != nil {
		t.Fatalf("loadTemplates: %v", err)
	}
	staticHandler, err := newStaticHandler()
	if err != nil {
		t.Fatalf("newStaticHandler: %v", err)
	}

	store := newDashboardStore(decimal.RequireFromString("0.2"))
	store.ApplyPositionUpdated(events.PositionUpdated{
		Symbol:      "BTCUSDT",
		Quantity:    decimal.RequireFromString("0.05"),
		Average:     decimal.RequireFromString("65000"),
		RealizedPnL: decimal.RequireFromString("12.50"),
		Time:        time.Now().UnixMilli(),
	})
	store.SyncInFlightFromDB(true, []dbInFlightOrder{{
		OrderID:   "ord-abc-1234567890",
		Symbol:    "BTCUSDT",
		Side:      "BUY",
		Quantity:  decimal.RequireFromString("0.01"),
		Status:    "SUBMITTED",
		CreatedAt: time.Now().Add(-2 * time.Second).UnixMilli(),
		UpdatedAt: time.Now().UnixMilli(),
	}})

	// 1. Index page renders hx-ext="sse", ECharts, and SSR tables.
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	rec := httptest.NewRecorder()
	handleIndex(store, tmpl)(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET / status = %d", rec.Code)
	}
	body := rec.Body.String()
	for _, want := range []string{`hx-ext="sse"`, `sse-swap="positions"`, `sse-swap="in-flight-orders"`, `echarts`, `BTCUSDT`, `SUBMITTED`} {
		if !strings.Contains(body, want) {
			t.Errorf("GET / body missing %q", want)
		}
	}

	// 2. Embedded static assets serve cleanly.
	for _, asset := range []string{"/static/style.css", "/static/app.js"} {
		req := httptest.NewRequest(http.MethodGet, asset, nil)
		rec := httptest.NewRecorder()
		http.StripPrefix("/static/", staticHandler).ServeHTTP(rec, req)
		if rec.Code != http.StatusOK || rec.Body.Len() == 0 {
			t.Errorf("GET %s failed: status=%d len=%d", asset, rec.Code, rec.Body.Len())
		}
	}

	// 3. HTMX SSE endpoint emits initial summary, positions, and in-flight-orders events.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	htmlHub := newSSEHub()
	ts := httptest.NewServer(handleHTMLEvents(ctx, store, tmpl, htmlHub))
	defer ts.Close()

	resp, err := http.Get(ts.URL)
	if err != nil {
		t.Fatalf("GET /events: %v", err)
	}
	defer resp.Body.Close()

	scanner := bufio.NewScanner(resp.Body)
	seenEvents := map[string]bool{}
	var curEvent string
	var curData strings.Builder
	for scanner.Scan() {
		line := scanner.Text()
		if strings.HasPrefix(line, "event: ") {
			curEvent = strings.TrimPrefix(line, "event: ")
			curData.Reset()
		} else if strings.HasPrefix(line, "data: ") {
			curData.WriteString(strings.TrimPrefix(line, "data: "))
			curData.WriteByte('\n')
		} else if line == "" && curEvent != "" {
			seenEvents[curEvent] = true
			if curEvent == "positions" && !strings.Contains(curData.String(), "BTCUSDT") {
				t.Errorf("positions SSE fragment missing BTCUSDT: %s", curData.String())
			}
			if curEvent == "in-flight-orders" && !strings.Contains(curData.String(), "SUBMITTED") {
				t.Errorf("in-flight-orders SSE fragment missing SUBMITTED: %s", curData.String())
			}
			curEvent = ""
			if len(seenEvents) == 3 {
				cancel()
				break
			}
		}
	}
	for _, ev := range []string{"summary", "positions", "in-flight-orders"} {
		if !seenEvents[ev] {
			t.Errorf("missing initial SSE event %q", ev)
		}
	}

	// 4. Chart SSE endpoint emits snapshot JSON.
	cCtx, cCancel := context.WithCancel(context.Background())
	defer cCancel()
	chartHub := newSSEHub()
	cts := httptest.NewServer(handleChartEvents(cCtx, store, chartHub))
	defer cts.Close()

	cResp, err := http.Get(cts.URL)
	if err != nil {
		t.Fatalf("GET /events/charts: %v", err)
	}
	defer cResp.Body.Close()

	cScanner := bufio.NewScanner(cResp.Body)
	for cScanner.Scan() {
		line := cScanner.Text()
		if strings.HasPrefix(line, "data: ") {
			var snap ChartSnapshot
			if err := json.Unmarshal([]byte(strings.TrimPrefix(line, "data: ")), &snap); err != nil {
				t.Fatalf("unmarshal snapshot: %v", err)
			}
			cCancel()
			break
		}
	}
}
