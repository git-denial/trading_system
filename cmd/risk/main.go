package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/google/uuid"
	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/shopspring/decimal"

	"trading-system/constants"
	"trading-system/internal/messaging"
	"trading-system/pkg/events"
	"trading-system/pkg/dedup"
)

var (
	MaxOrderQuantity    = decimal.RequireFromString("1.0")
	MaxNotionalValue    = decimal.RequireFromString("50000.0")
	MaxPositionQuantity = decimal.RequireFromString("0.2")
)

type OrderStatus string

const (
	StatusReserved  OrderStatus = "RESERVED"
	StatusSubmitted OrderStatus = "SUBMITTED"
)

type InFlightOrder struct {
	OrderID     string
	Symbol      string
	Side        string
	Quantity    decimal.Decimal
	Price       decimal.Decimal
	Status      OrderStatus
	ExecutionID string
	UpdatedAt   time.Time
}

type AccountState struct {
	mu             sync.RWMutex
	positions      map[string]decimal.Decimal
	inFlightOrders map[string]*InFlightOrder
}

func NewAccountState() *AccountState {
	return &AccountState{
		positions:      make(map[string]decimal.Decimal),
		inFlightOrders: make(map[string]*InFlightOrder),
	}
}

func (s *AccountState) ProjectedPosition(symbol, side string, qty decimal.Decimal) decimal.Decimal {
	s.mu.RLock()
	defer s.mu.RUnlock()

	net := s.positions[symbol]

	for _, order := range s.inFlightOrders {
		if order.Symbol == symbol {
			if order.Side == "BUY" {
				net = net.Add(order.Quantity)
			} else if order.Side == "SELL" {
				net = net.Sub(order.Quantity)
			}
		}
	}

	if side == "BUY" {
		net = net.Add(qty)
	} else if side == "SELL" {
		net = net.Sub(qty)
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

func (s *AccountState) OnOrderFilled(filled events.OrderFilled){
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.inFlightOrders, filled.OrderID)

	if filled.Side == "BUY" {
           s.positions[filled.Symbol] = s.positions[filled.Symbol].Add(filled.Quantity)
	} else if filled.Side == "SELL" {
           s.positions[filled.Symbol] = s.positions[filled.Symbol].Sub(filled.Quantity)
	}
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


	lifecycleCh, err := rabbit.Channel()
	if err != nil {
		log.Fatalf("Failed to open lifecycle channel: %v", err)
	}
	defer lifecycleCh.Close()

	state := NewAccountState()
	var wg sync.WaitGroup

	intentDedup := dedup.New(15*time.Minute, 50000)
	lifecycleDedup := dedup.New(15*time.Minute, 50000)

 
	// WORKER 1: Order Intent Evaluator
	wg.Add(1)
	go func() {
		defer wg.Done()
		runIntentWorker(ctx, rabbit, orderCh, state, intentDedup)
	}()
 
	// WORKER 2: Order Lifecycle Tracker (Submitted & Filled)
	wg.Add(1)
	go func() {
		defer wg.Done()
		runOrderLifecycleWorker(ctx, rabbit, lifecycleCh, state, lifecycleDedup)
	}()
 
	log.Println("Risk engine started with 2 workers. Press Ctrl+C to stop.")
 
	<-ctx.Done()
	log.Println("Shutdown signal received. Waiting for workers to finish...")
 
	wg.Wait()
	log.Println("Risk engine stopped cleanly.")

}


func runIntentWorker(ctx context.Context, rabbit *messaging.RabbitMQ, ch *amqp.Channel, state *AccountState, deduplicator *dedup.Cache) {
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

			// IDEMPOTENCY CHECK: Ignore duplicate intent evaluation
			if deduplicator.Check(intent.ID) {
				log.Printf("[Trace: %s] Duplicate OrderIntent detected [%s]. Skipping.", env.TraceID, intent.ID)
				_ = msg.Ack(false)
				continue
			}

			notional := intent.Price.Mul(intent.Quantity)
			if intent.Quantity.LessThanOrEqual(decimal.Zero) || intent.Price.LessThanOrEqual(decimal.Zero) || intent.Quantity.GreaterThan(MaxOrderQuantity) || notional.GreaterThan(MaxNotionalValue) {
				log.Printf("[Trace: %s] [Risk-Intent] REJECTED (Sanity check failed): [%s]", env.TraceID, intent.ID)
				_ = msg.Ack(false)
				continue
			}

			projected := state.ProjectedPosition(intent.Symbol, intent.Side, intent.Quantity)
			if projected.Abs().GreaterThan(MaxPositionQuantity) {
				log.Printf("[Trace: %s] [Risk-Intent] REJECTED: Projected pos %s breaches limit %s",env.TraceID, projected.StringFixed(4), MaxPositionQuantity.StringFixed(4))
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

			state.Reserve(order)

			body, err := events.Wrap(events.EventTypeOrderCreated, env.TraceID, order)
			if err != nil {
				state.Release(order.OrderID)
				_ = msg.Nack(false, false)
				continue
			}

                        log.Printf("[Trace: %s] [Risk-Intent] APPROVED & RESERVED: Order [%s] for intent [%s]", env.TraceID, order.OrderID, intent.ID)

			err = rabbit.PublishPersistent(
				ch,
				constants.ExchangeOrders,
				constants.RoutingKeyOrderCreated+order.Symbol,
				body,
			)
			if err != nil {
				state.Release(order.OrderID)
				log.Printf("Failed to publish approved order: %v", err)
				_ = msg.Nack(false, true)
				continue
			}


			deduplicator.Set(intent.ID)
			_ = msg.Ack(false)
		}
	}
}

func runOrderLifecycleWorker(ctx context.Context, rabbit *messaging.RabbitMQ, ch *amqp.Channel, state *AccountState, deduplicator *dedup.Cache) {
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
					log.Printf("[Trace: %s] [Risk-Lifecycle] Order [%s] confirmed SUBMITTED at exchange (ExecID: %s)",env.TraceID, submitted.OrderID, submitted.ExecutionID)
				}

			case events.EventTypeOrderFilled:
				var filled events.OrderFilled
				if err := env.Unpack(&filled); err == nil {

					// IDEMPOTENCY CHECK: Skip duplicate fills
					if deduplicator.Check(filled.ExecutionID) {
						log.Printf("[Trace: %s] [Risk-Lifecycle] Duplicate OrderFilled detected for ExecutionID [%s]. Skipping.", env.TraceID, filled.ExecutionID)
						_ = msg.Ack(false)
						continue
					}

					state.OnOrderFilled(filled)
					
					log.Printf("[Trace: %s] [Risk-Lifecycle] Order [%s] FILLED. Released in-flight reservation.",env.TraceID, filled.OrderID)
					
					deduplicator.Set(filled.ExecutionID)
				}
			}

			_ = msg.Ack(false)
			
		}
	}
}
