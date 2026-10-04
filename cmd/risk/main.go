package main

import (
	"context"
	"log"
	"math"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/google/uuid"
	amqp "github.com/rabbitmq/amqp091-go"

	"trading-system/constants"
	"trading-system/internal/messaging"
	"trading-system/pkg/events"
)

const (
	MaxOrderQuantity    = 0.5
	MaxNotionalValue    = 50000.0
	MaxPositionQuantity = 0.2
)

type OrderStatus string

const (
	StatusReserved  OrderStatus = "RESERVED"  // Risk approved, waiting for venue ack
	StatusSubmitted OrderStatus = "SUBMITTED" // Venue confirmed working order
)

type InFlightOrder struct {
	OrderID     string
	Symbol      string
	Side        string
	Quantity    float64
	Price       float64
	Status      OrderStatus
	ExecutionID string
	UpdatedAt   time.Time
}

type AccountState struct {
	mu             sync.RWMutex
	positions      map[string]float64        // Settled inventory from position service
	inFlightOrders map[string]*InFlightOrder // Working/unfilled orders
}

func NewAccountState() *AccountState {
	return &AccountState{
		positions:      make(map[string]float64),
		inFlightOrders: make(map[string]*InFlightOrder),
	}
}

// Calculate effective exposure: Settled + Net In-Flight
func (s *AccountState) ProjectedPosition(symbol, side string, qty float64) float64 {
	s.mu.RLock()
	defer s.mu.RUnlock()

	net := s.positions[symbol]

	for _, order := range s.inFlightOrders {
		if order.Symbol == symbol {
			if order.Side == "BUY" {
				net += order.Quantity
			} else if order.Side == "SELL" {
				net -= order.Quantity
			}
		}
	}

	if side == "BUY" {
		net += qty
	} else if side == "SELL" {
		net -= qty
	}

	return net
}

func (s *AccountState) Reserve(order events.OrderCreated) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.inFlightOrders[order.OrderID] = &InFlightOrder{
		OrderID:   order.OrderID,
		Symbol:    order.Symbol,
		Side:      order.Side,
		Quantity:  order.Quantity,
		Price:     order.Price,
		Status:    StatusReserved,
		UpdatedAt: time.Now(),
	}
}

func (s *AccountState) MarkSubmitted(orderID, execID string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if order, exists := s.inFlightOrders[orderID]; exists {
		order.Status = StatusSubmitted
		order.ExecutionID = execID
		order.UpdatedAt = time.Now()
	}
}

func (s *AccountState) Release(orderID string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.inFlightOrders, orderID)
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	rabbit, err := messaging.NewRabbitMQ()
	if err != nil {
		log.Fatalf("Risk engine failed to connect to RabbitMQ: %v", err)
	}
	defer rabbit.Close()

	orderCh, err := rabbit.ChannelWithConfirm()
	if err != nil {
		log.Fatalf("Failed to open order channel: %v", err)
	}
	defer orderCh.Close()

	posCh, err := rabbit.Channel()
	if err != nil {
		log.Fatalf("Failed to open position channel: %v", err)
	}
	defer posCh.Close()

	lifecycleCh, err := rabbit.Channel()
	if err != nil {
		log.Fatalf("Failed to open lifecycle channel: %v", err)
	}
	defer lifecycleCh.Close()

	state := NewAccountState()
	var wg sync.WaitGroup

	// WORKER 1: Position Updates
	wg.Add(1)
	go func() {
		defer wg.Done()
		runPositionWorker(ctx, rabbit, posCh, state)
	}()

	// WORKER 2: Order Intent Evaluator
	wg.Add(1)
	go func() {
		defer wg.Done()
		runIntentWorker(ctx, rabbit, orderCh, state)
	}()

	// WORKER 3: Order Lifecycle Tracker (Submitted & Filled)
	wg.Add(1)
	go func() {
		defer wg.Done()
		runOrderLifecycleWorker(ctx, rabbit, lifecycleCh, state)
	}()

	log.Println("Risk engine started with 3 workers. Press Ctrl+C to stop.")

	<-ctx.Done()
	log.Println("Shutdown signal received. Waiting for workers to finish...")

	wg.Wait()
	log.Println("Risk engine stopped cleanly.")
}

// Worker 1: Consumes Settled Inventory
func runPositionWorker(ctx context.Context, rabbit *messaging.RabbitMQ, ch *amqp.Channel, state *AccountState) {
	messages, err := rabbit.ConsumeWithQoS(ch, constants.QueueRiskPositions, 50)
	if err != nil {
		log.Printf("Position worker error: %v", err)
		return
	}

	for {
		select {
		case <-ctx.Done():
			return
		case msg, ok := <-messages:
			if !ok {
				return
			}

			env, err := events.Unwrap(msg.Body)
			if err != nil {
				_ = msg.Nack(false, false)
				continue
			}

			var posUpdate events.PositionUpdated
			if err := env.Unpack(&posUpdate); err != nil {
				_ = msg.Nack(false, false)
				continue
			}

			state.mu.Lock()
			state.positions[posUpdate.Symbol] = posUpdate.Quantity
			state.mu.Unlock()

			log.Printf("[Trace: %s] [Risk-Position] Settled inventory %s = %.4f",
				env.TraceID, posUpdate.Symbol, posUpdate.Quantity)

			_ = msg.Ack(false)
		}
	}
}

// Worker 2: Evaluates Intents against Settled + In-Flight exposure
func runIntentWorker(ctx context.Context, rabbit *messaging.RabbitMQ, ch *amqp.Channel, state *AccountState) {
	messages, err := rabbit.ConsumeWithQoS(ch, constants.QueueRiskIntents, 10)
	if err != nil {
		log.Printf("Intent worker error: %v", err)
		return
	}

	for {
		select {
		case <-ctx.Done():
			return
		case msg, ok := <-messages:
			if !ok {
				return
			}

			env, err := events.Unwrap(msg.Body)
			if err != nil {
				_ = msg.Nack(false, false)
				continue
			}

			var intent events.OrderIntent
			if err := env.Unpack(&intent); err != nil {
				_ = msg.Nack(false, false)
				continue
			}

			notional := intent.Price * intent.Quantity
			if intent.Quantity <= 0 || intent.Price <= 0 ||
				intent.Quantity > MaxOrderQuantity || notional > MaxNotionalValue {
				log.Printf("[Trace: %s] [Risk-Intent] REJECTED (Sanity check failed): [%s]", env.TraceID, intent.ID)
				_ = msg.Ack(false)
				continue
			}

			// Check combined settled + in-flight exposure (Handles both BUY and SELL)
			projected := state.ProjectedPosition(intent.Symbol, intent.Side, intent.Quantity)
			if math.Abs(projected) > MaxPositionQuantity {
				log.Printf("[Trace: %s] [Risk-Intent] REJECTED: Projected pos %.4f breaches limit %.4f",
					env.TraceID, projected, MaxPositionQuantity)
				_ = msg.Ack(false)
				continue
			}

			order := events.OrderCreated{
				OrderID:  uuid.NewString(),
				SignalID: intent.SignalID,
				Symbol:   intent.Symbol,
				Side:     intent.Side,
				Quantity: intent.Quantity,
				Price:    intent.Price,
				Time:     time.Now().UnixMilli(),
			}

			// 1. Immediately reserve exposure in-memory
			state.Reserve(order)

			// 2. Publish OrderCreated
			body, err := events.Wrap(events.EventTypeOrderCreated, env.TraceID, order)
			if err != nil {
				state.Release(order.OrderID) // rollback on error
				_ = msg.Nack(false, false)
				continue
			}

			err = rabbit.PublishPersistent(
				ch,
				constants.ExchangeOrders,
				constants.RoutingKeyOrderCreated+order.Symbol,
				body,
			)
			if err != nil {
				state.Release(order.OrderID) // rollback on publish failure
				log.Printf("Failed to publish approved order: %v", err)
				_ = msg.Nack(false, true)
				continue
			}

			log.Printf("[Trace: %s] [Risk-Intent] APPROVED & RESERVED: Order [%s] for intent [%s]",
				env.TraceID, order.OrderID, intent.ID)

			_ = msg.Ack(false)
		}
	}
}

// Worker 3: Consumes OrderSubmitted & OrderFilled to manage working state
func runOrderLifecycleWorker(ctx context.Context, rabbit *messaging.RabbitMQ, ch *amqp.Channel, state *AccountState) {
	messages, err := rabbit.ConsumeWithQoS(ch, constants.QueueRiskOrderLifecycle, 50)
	if err != nil {
		log.Printf("Lifecycle worker error: %v", err)
		return
	}

	for {
		select {
		case <-ctx.Done():
			return
		case msg, ok := <-messages:
			if !ok {
				return
			}

			env, err := events.Unwrap(msg.Body)
			if err != nil {
				_ = msg.Nack(false, false)
				continue
			}

			switch env.EventType {
			case events.EventTypeOrderSubmitted:
				var submitted events.OrderSubmitted
				if err := env.Unpack(&submitted); err == nil {
					state.MarkSubmitted(submitted.OrderID, submitted.ExecutionID)
					log.Printf("[Trace: %s] [Risk-Lifecycle] Order [%s] confirmed SUBMITTED at exchange (ExecID: %s)",
						env.TraceID, submitted.OrderID, submitted.ExecutionID)
				}

			case events.EventTypeOrderFilled:
				var filled events.OrderFilled
				if err := env.Unpack(&filled); err == nil {
					// Once filled, release in-flight reservation (position update will take over)
					state.Release(filled.OrderID)
					log.Printf("[Trace: %s] [Risk-Lifecycle] Order [%s] FILLED. Released in-flight reservation.",
						env.TraceID, filled.OrderID)
				}
			}

			_ = msg.Ack(false)
		}
	}
}
