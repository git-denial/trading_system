package main

import (
	"context"
	"fmt"
	"sync"
	"time"

	tea "github.com/charmbracelet/bubbletea"
	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/shopspring/decimal"

	"trading-system/constants"
	"trading-system/internal/messaging"
	"trading-system/pkg/events"
)

var monitoredQueues = []string{
	constants.QueueStrategyMarketData,
	constants.QueueRiskIntents,
	constants.QueueRiskOrderLifecycle,
	constants.QueueExecutionOrders,
	constants.QueuePositionFills,
}

type brokerStatusMsg struct {
	connected bool
	err       string
}

type tickMsg struct {
	tick events.MarketTick
}

type pipelineEvent struct {
	Time    time.Time
	Kind    string // INTENT, CREATED, SUBMITTED, FILLED, POS_UPD
	TraceID string
	Symbol  string
	Summary string
}

type pipelineMsg struct {
	ev pipelineEvent
}

type queueStat struct {
	Name      string
	Ready     int
	Consumers int
	Absent    bool
	Err       string
}

type queuesMsg struct {
	stats []queueStat
	err   string
}

// runBrokerTap maintains a passive, auto-deleting tap across all four
// topic exchanges and forwards decoded events into Bubble Tea.
// If RabbitMQ or the topology isn't ready yet, it retries every 2s.
func runBrokerTap(ctx context.Context, out chan<- tea.Msg) {
	send := func(msg tea.Msg) bool {
		select {
		case <-ctx.Done():
			return false
		case out <- msg:
			return true
		}
	}

	for {
		if ctx.Err() != nil {
			return
		}

		err := consumeTapOnce(ctx, send)
		if ctx.Err() != nil {
			return
		}
		errText := "disconnected"
		if err != nil {
			errText = err.Error()
		}
		if !send(brokerStatusMsg{connected: false, err: errText}) {
			return
		}

		select {
		case <-ctx.Done():
			return
		case <-time.After(2 * time.Second):
		}
	}
}

func consumeTapOnce(ctx context.Context, send func(tea.Msg) bool) error {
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

	// Exclusive, auto-delete, non-durable queue so it disappears on exit
	// and never interferes with real service queues.
	q, err := ch.QueueDeclare("", false, true, true, false, nil)
	if err != nil {
		return fmt.Errorf("declare tap queue: %w", err)
	}

	bindings := []struct {
		exchange string
		key      string
	}{
		{constants.ExchangeMarket, "tick.#"},
		{constants.ExchangeOrders, "#"},
		{constants.ExchangeFills, constants.RoutingKeyOrderFilled},
		{constants.ExchangePositions, "#"},
	}
	for _, b := range bindings {
		if err := ch.QueueBind(q.Name, b.key, b.exchange, false, nil); err != nil {
			return fmt.Errorf("bind %s (%s) — run ./bin/setup: %w", b.exchange, b.key, err)
		}
	}

	deliveries, err := ch.Consume(q.Name, "", true, true, false, false, nil)
	if err != nil {
		return fmt.Errorf("consume tap queue: %w", err)
	}

	if !send(brokerStatusMsg{connected: true}) {
		return nil
	}

	for {
		select {
		case <-ctx.Done():
			return nil
		case d, ok := <-deliveries:
			if !ok {
				return fmt.Errorf("broker channel closed")
			}
			for _, msg := range decodeDelivery(d) {
				if !send(msg) {
					return nil
				}
			}
		}
	}
}

func decodeDelivery(d amqp.Delivery) []tea.Msg {
	env, err := events.Unwrap(d.Body)
	if err != nil {
		return nil
	}
	ts := time.UnixMilli(env.Time)
	if env.Time <= 0 {
		ts = time.Now()
	}

	switch env.EventType {
	case events.EventTypeMarketTick:
		var t events.MarketTick
		if err := env.Unpack(&t); err != nil {
			return nil
		}
		return []tea.Msg{tickMsg{tick: t}}

	case events.EventTypeOrderIntent:
		var o events.OrderIntent
		if err := env.Unpack(&o); err != nil {
			return nil
		}
		return []tea.Msg{pipelineMsg{ev: pipelineEvent{
			Time:    ts,
			Kind:    "INTENT",
			TraceID: env.TraceID,
			Symbol:  o.Symbol,
			Summary: fmt.Sprintf("%s %s @ %s (intent:%s)", o.Side, o.Quantity.StringFixed(4), o.Price.StringFixed(2), shortID(o.ID)),
		}}}

	case events.EventTypeOrderCreated:
		var o events.OrderCreated
		if err := env.Unpack(&o); err != nil {
			return nil
		}
		return []tea.Msg{pipelineMsg{ev: pipelineEvent{
			Time:    ts,
			Kind:    "CREATED",
			TraceID: env.TraceID,
			Symbol:  o.Symbol,
			Summary: fmt.Sprintf("%s %s @ %s (order:%s)", o.Side, o.Quantity.StringFixed(4), o.Price.StringFixed(2), shortID(o.OrderID)),
		}}}

	case events.EventTypeOrderSubmitted:
		var o events.OrderSubmitted
		if err := env.Unpack(&o); err != nil {
			return nil
		}
		return []tea.Msg{pipelineMsg{ev: pipelineEvent{
			Time:    ts,
			Kind:    "SUBMITTED",
			TraceID: env.TraceID,
			Symbol:  o.Symbol,
			Summary: fmt.Sprintf("order:%s exec:%s", shortID(o.OrderID), shortID(o.ExecutionID)),
		}}}

	case events.EventTypeOrderFilled:
		var o events.OrderFilled
		if err := env.Unpack(&o); err != nil {
			return nil
		}
		return []tea.Msg{pipelineMsg{ev: pipelineEvent{
			Time:    ts,
			Kind:    "FILLED",
			TraceID: env.TraceID,
			Symbol:  o.Symbol,
			Summary: fmt.Sprintf("%s %s @ %s (exec:%s)", o.Side, o.Quantity.StringFixed(4), o.Price.StringFixed(2), shortID(o.ExecutionID)),
		}}}

	case events.EventTypePositionUpdated:
		var p events.PositionUpdated
		if err := env.Unpack(&p); err != nil {
			return nil
		}
		return []tea.Msg{pipelineMsg{ev: pipelineEvent{
			Time:    ts,
			Kind:    "POS_UPD",
			TraceID: env.TraceID,
			Symbol:  p.Symbol,
			Summary: fmt.Sprintf("qty=%s avg=%s pnl=$%s", p.Quantity.StringFixed(4), p.Average.StringFixed(2), p.RealizedPnL.StringFixed(2)),
		}}}
	}
	return nil
}

// queueInspector keeps one reusable connection for passive queue polling.
type queueInspector struct {
	mu     sync.Mutex
	rabbit *messaging.RabbitMQ
}

func newQueueInspector() *queueInspector {
	return &queueInspector{}
}

func (qi *queueInspector) close() {
	qi.mu.Lock()
	defer qi.mu.Unlock()
	if qi.rabbit != nil {
		_ = qi.rabbit.Close()
		qi.rabbit = nil
	}
}

func (qi *queueInspector) poll() queuesMsg {
	qi.mu.Lock()
	defer qi.mu.Unlock()

	if qi.rabbit == nil {
		r, err := messaging.NewRabbitMQ()
		if err != nil {
			return queuesMsg{err: err.Error()}
		}
		qi.rabbit = r
	}

	ch, err := qi.rabbit.Channel()
	if err != nil {
		_ = qi.rabbit.Close()
		qi.rabbit = nil
		return queuesMsg{err: err.Error()}
	}
	defer ch.Close()

	stats := make([]queueStat, 0, len(monitoredQueues))
	for _, name := range monitoredQueues {
		q, err := ch.QueueDeclarePassive(name, true, false, false, false, nil)
		if err != nil {
			// A 404 from QueueDeclarePassive closes the channel; reopen for remaining queues.
			stats = append(stats, queueStat{Name: name, Absent: true, Err: "absent"})
			ch.Close()
			ch, err = qi.rabbit.Channel()
			if err != nil {
				_ = qi.rabbit.Close()
				qi.rabbit = nil
				break
			}
			continue
		}
		stats = append(stats, queueStat{
			Name:      name,
			Ready:     q.Messages,
			Consumers: q.Consumers,
		})
	}
	return queuesMsg{stats: stats}
}

func shortID(id string) string {
	if len(id) <= 8 {
		return id
	}
	return id[:8]
}

// ensure decimal stays imported for future extensions if needed
var _ = decimal.Zero
