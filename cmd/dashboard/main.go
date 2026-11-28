package main

import (
	"context"
	"errors"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/shopspring/decimal"

	"trading-system/constants"
	"trading-system/internal/messaging"
	"trading-system/pkg/events"
)

func main() {
	addr := flag.String("addr", ":8080", "HTTP listen address")
	posDBPath := flag.String("pos-db", constants.DBPathPosition, "path to position SQLite database")
	riskDBPath := flag.String("risk-db", constants.DBPathRisk, "path to risk SQLite database")
	maxPosFlag := flag.String("max-pos", constants.MaxPositionQuantity, "max position quantity for limit utilization display")
	flag.Parse()

	maxPos, err := decimal.NewFromString(*maxPosFlag)
	if err != nil || !maxPos.IsPositive() {
		log.Fatalf("-max-pos must be a positive decimal, got %q", *maxPosFlag)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	tmpl, err := loadTemplates()
	if err != nil {
		log.Fatalf("load templates: %v", err)
	}

	store := newDashboardStore(maxPos)
	htmlHub := newSSEHub()
	chartHub := newSSEHub()
	orderTrigger := make(chan struct{}, 1)

	// Seed initial state from SQLite if DB files already exist.
	syncDatabases(store, *posDBPath, *riskDBPath)

	var wg sync.WaitGroup

	// Worker 1: poll SQLite read-only for in_flight_orders, initial/reconciled
	// positions, and reset detection.
	wg.Add(1)
	go func() {
		defer wg.Done()
		runDBPoller(ctx, store, tmpl, htmlHub, *posDBPath, *riskDBPath, orderTrigger)
	}()

	// Worker 2: consume live MarketTick, PositionUpdated, and order lifecycle
	// events from RabbitMQ via a transient exclusive queue (auto-reconnects).
	wg.Add(1)
	go func() {
		defer wg.Done()
		runRabbitConsumer(ctx, store, tmpl, htmlHub, chartHub, orderTrigger)
	}()

	mux := http.NewServeMux()
	mux.HandleFunc("GET /{$}", handleIndex(store, tmpl))
	mux.HandleFunc("GET /events", handleHTMLEvents(ctx, store, tmpl, htmlHub))
	mux.HandleFunc("GET /events/charts", handleChartEvents(ctx, store, chartHub))
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok\n"))
	})

	staticHandler, err := newStaticHandler()
	if err != nil {
		log.Fatalf("init static handler: %v", err)
	}
	mux.Handle("GET /static/", http.StripPrefix("/static/", staticHandler))

	srv := &http.Server{
		Addr:              *addr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}

	go func() {
		log.Printf("Dashboard listening on http://localhost%s (posDB=%s riskDB=%s)", *addr, *posDBPath, *riskDBPath)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("HTTP server error: %v", err)
		}
	}()

	<-ctx.Done()
	log.Println("Shutdown signal received, stopping dashboard...")

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutdownCtx)
	wg.Wait()
	log.Println("Dashboard stopped.")
}

func runDBPoller(
	ctx context.Context,
	store *dashboardStore,
	tmpl *dashboardTemplates,
	htmlHub *sseHub,
	posDBPath string,
	riskDBPath string,
	orderTrigger <-chan struct{},
) {
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()

	var lastInFlightDigest string
	var lastSummaryDigest string
	var lastAgePush time.Time

	push := func(forceAge bool) {
		posChanged, orderChanged := syncDatabases(store, posDBPath, riskDBPath)

		inFlightDigest := store.inFlightDigest()
		summaryDigest := store.summaryDigest()

		// Re-render in_flight_orders when rows change, or every 1s while
		// orders exist so the displayed order age keeps ticking.
		ordersExist := store.inFlightCount() > 0
		if orderChanged || inFlightDigest != lastInFlightDigest || (ordersExist && forceAge) {
			if html, err := tmpl.renderFragment("in-flight-orders", store.inFlightView()); err == nil {
				htmlHub.Broadcast(sseEvent{Event: "in-flight-orders", Data: html})
				lastInFlightDigest = inFlightDigest
			}
		}

		if posChanged {
			if html, err := tmpl.renderFragment("positions", store.positionsView()); err == nil {
				htmlHub.Broadcast(sseEvent{Event: "positions", Data: html})
			}
		}

		if posChanged || orderChanged || summaryDigest != lastSummaryDigest {
			if html, err := tmpl.renderFragment("summary", store.summaryView()); err == nil {
				htmlHub.Broadcast(sseEvent{Event: "summary", Data: html})
				lastSummaryDigest = summaryDigest
			}
		}
	}

	for {
		select {
		case <-ctx.Done():
			return
		case <-orderTrigger:
			push(false)
		case now := <-ticker.C:
			forceAge := now.Sub(lastAgePush) >= time.Second
			if forceAge {
				lastAgePush = now
			}
			push(forceAge)
		}
	}
}

func syncDatabases(store *dashboardStore, posDBPath, riskDBPath string) (posChanged, orderChanged bool) {
	posReady, posRows, err := readPositionsDB(posDBPath)
	if err != nil {
		log.Printf("[Dashboard-DB] position read warning: %v", err)
	}
	posChanged = store.SyncPositionsFromDB(posReady, posRows)

	riskReady, orders, err := readInFlightDB(riskDBPath)
	if err != nil {
		log.Printf("[Dashboard-DB] risk read warning: %v", err)
	}
	orderChanged = store.SyncInFlightFromDB(riskReady, orders)
	return posChanged, orderChanged
}

func runRabbitConsumer(
	ctx context.Context,
	store *dashboardStore,
	tmpl *dashboardTemplates,
	htmlHub *sseHub,
	chartHub *sseHub,
	orderTrigger chan<- struct{},
) {
	for {
		if ctx.Err() != nil {
			return
		}

		if err := consumeLoop(ctx, store, tmpl, htmlHub, chartHub, orderTrigger); err != nil && ctx.Err() == nil {
			log.Printf("[Dashboard-AMQP] disconnected (%v), retrying in 2s...", err)
		}

		if store.SetBrokerConnected(false) {
			broadcastSummary(store, tmpl, htmlHub)
		}

		select {
		case <-ctx.Done():
			return
		case <-time.After(2 * time.Second):
		}
	}
}

func consumeLoop(
	ctx context.Context,
	store *dashboardStore,
	tmpl *dashboardTemplates,
	htmlHub *sseHub,
	chartHub *sseHub,
	orderTrigger chan<- struct{},
) error {
	rabbit, err := messaging.NewRabbitMQ()
	if err != nil {
		return err
	}
	defer rabbit.Close()

	ch, err := rabbit.Channel()
	if err != nil {
		return err
	}
	defer ch.Close()

	// Ensure exchanges exist even if dashboard starts before setup.
	for _, ex := range []string{
		constants.ExchangeMarket,
		constants.ExchangeOrders,
		constants.ExchangeFills,
		constants.ExchangePositions,
	} {
		if err := rabbit.DeclareExchange(ch, ex); err != nil {
			return err
		}
	}

	// Exclusive, auto-delete, non-durable queue: receives a copy of live
	// broadcasts without competing with trading consumers or leaving residue.
	q, err := ch.QueueDeclare("", false, true, true, false, nil)
	if err != nil {
		return err
	}

	bindings := []struct {
		exchange string
		key      string
	}{
		{constants.ExchangeMarket, "tick.#"},
		{constants.ExchangePositions, constants.RoutingKeyPositionUpdate + "#"},
		{constants.ExchangeOrders, constants.RoutingKeyOrderCreated + "#"},
		{constants.ExchangeOrders, constants.RoutingKeyOrderSubmitted + "#"},
		{constants.ExchangeFills, constants.RoutingKeyOrderFilled},
	}
	for _, b := range bindings {
		if err := rabbit.BindQueue(ch, q.Name, b.exchange, b.key); err != nil {
			return err
		}
	}

	deliveries, err := rabbit.Consume(ch, q.Name)
	if err != nil {
		return err
	}

	if store.SetBrokerConnected(true) {
		broadcastSummary(store, tmpl, htmlHub)
	}
	log.Printf("[Dashboard-AMQP] subscribed on temporary queue %s", q.Name)

	for {
		select {
		case <-ctx.Done():
			return nil
		case msg, ok := <-deliveries:
			if !ok {
				return errors.New("delivery channel closed")
			}
			handleDelivery(store, tmpl, htmlHub, chartHub, orderTrigger, msg)
		}
	}
}

func handleDelivery(
	store *dashboardStore,
	tmpl *dashboardTemplates,
	htmlHub *sseHub,
	chartHub *sseHub,
	orderTrigger chan<- struct{},
	msg amqp.Delivery,
) {
	defer func() { _ = msg.Ack(false) }()

	env, err := events.Unwrap(msg.Body)
	if err != nil {
		return
	}

	switch env.EventType {
	case events.EventTypeMarketTick:
		var tick events.MarketTick
		if err := env.Unpack(&tick); err != nil {
			return
		}
		tickPt, pnlPt := store.ApplyMarketTick(tick)
		if data, err := marshalJSON(tickPt); err == nil {
			chartHub.Broadcast(sseEvent{Event: "tick", Data: data})
		}
		if pnlPt != nil {
			if data, err := marshalJSON(pnlPt); err == nil {
				chartHub.Broadcast(sseEvent{Event: "pnl", Data: data})
			}
			// Keep unrealized PnL & last price live in the HTML tables/cards.
			if html, err := tmpl.renderFragment("positions", store.positionsView()); err == nil {
				htmlHub.Broadcast(sseEvent{Event: "positions", Data: html})
			}
			broadcastSummary(store, tmpl, htmlHub)
		}

	case events.EventTypePositionUpdated:
		var upd events.PositionUpdated
		if err := env.Unpack(&upd); err != nil {
			return
		}
		pnlPt := store.ApplyPositionUpdated(upd)
		if html, err := tmpl.renderFragment("positions", store.positionsView()); err == nil {
			htmlHub.Broadcast(sseEvent{Event: "positions", Data: html})
		}
		broadcastSummary(store, tmpl, htmlHub)
		if data, err := marshalJSON(pnlPt); err == nil {
			chartHub.Broadcast(sseEvent{Event: "pnl", Data: data})
		}

	case events.EventTypeOrderCreated, events.EventTypeOrderSubmitted, events.EventTypeOrderFilled:
		select {
		case orderTrigger <- struct{}{}:
		default:
		}
	}
}

func broadcastSummary(store *dashboardStore, tmpl *dashboardTemplates, htmlHub *sseHub) {
	if html, err := tmpl.renderFragment("summary", store.summaryView()); err == nil {
		htmlHub.Broadcast(sseEvent{Event: "summary", Data: html})
	}
}
