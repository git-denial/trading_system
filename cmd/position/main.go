package main

import (
	"log"
	"math"
	"time"

	"trading-system/constants"
	"trading-system/internal/messaging"
	"trading-system/pkg/events"
)

const Epsilon = 1e-9

type Position struct {
	Quantity    float64 // > 0: Long, < 0: Short, 0: Flat
	Average     float64 // Cost basis per unit
	RealizedPnL float64 // Cumulative realized PnL
}

// ApplyFill updates position inventory, cost basis, and calculates realized PnL.
func (pos *Position) ApplyFill(side string, qty, price float64) (pnl float64) {
	if qty <= 0 || price <= 0 {
		return 0
	}

	signedQty := qty
	if side == "SELL" {
		signedQty = -qty
	}

	// 1. FLAT: Opening a brand new position
	if math.Abs(pos.Quantity) < Epsilon {
		pos.Quantity = signedQty
		pos.Average = price
		return 0
	}

	// 2. INCREASING: Long + BUY or Short + SELL
	isIncreasing := (pos.Quantity > 0 && side == "BUY") || (pos.Quantity < 0 && side == "SELL")
	if isIncreasing {
		currentAbs := math.Abs(pos.Quantity)
		totalCost := (currentAbs * pos.Average) + (qty * price)
		pos.Quantity += signedQty
		pos.Average = totalCost / math.Abs(pos.Quantity)
		return 0
	}

	// 3. DECREASING / CLOSING / FLIPPING
	currentAbs := math.Abs(pos.Quantity)

	// Case 3A: Partial reduction (inventory remaining in same direction)
	if qty < currentAbs-Epsilon {
		if pos.Quantity > 0 { // Closing Long
			pnl = qty * (price - pos.Average)
		} else { // Covering Short
			pnl = qty * (pos.Average - price)
		}
		pos.Quantity += signedQty
		pos.RealizedPnL += pnl
		// NOTE: Average entry price of remaining inventory remains UNCHANGED
		return pnl
	}

	// Case 3B: Exact complete close (position becomes flat)
	if math.Abs(qty-currentAbs) <= Epsilon {
		if pos.Quantity > 0 {
			pnl = currentAbs * (price - pos.Average)
		} else {
			pnl = currentAbs * (pos.Average - price)
		}
		pos.Quantity = 0
		pos.Average = 0
		pos.RealizedPnL += pnl
		return pnl
	}

	// Case 3C: Position Flip (e.g., Long 1.0 -> SELL 2.5 -> Short 1.5)
	// First: Close existing inventory
	if pos.Quantity > 0 {
		pnl = currentAbs * (price - pos.Average)
	} else {
		pnl = currentAbs * (pos.Average - price)
	}
	pos.RealizedPnL += pnl

	// Second: Open new opposite position with remainder
	remainderQty := qty - currentAbs
	if side == "BUY" {
		pos.Quantity = remainderQty
	} else {
		pos.Quantity = -remainderQty
	}
	pos.Average = price // New position cost basis is this fill's price

	return pnl
}

func main() {
	rabbit, err := messaging.NewRabbitMQ()
	if err != nil {
		log.Fatalf("Position service failed to connect: %v", err)
	}
	defer rabbit.Close()

	ch, err := rabbit.ChannelWithConfirm()
	if err != nil {
		log.Fatalf("Failed to open channel with confirms: %v", err)
	}
	defer ch.Close()

	messages, err := rabbit.ConsumeWithQoS(ch, constants.QueuePositionFills, 10)
	if err != nil {
		log.Fatalf("Failed to consume position fills: %v", err)
	}

	log.Println("Position tracker started. Waiting for order fills...")

	positions := make(map[string]*Position)

	for message := range messages {
		env, err := events.Unwrap(message.Body)
		if err != nil {
			log.Printf("Failed to unwrap envelope: %v", err)
			_ = message.Nack(false, false)
			continue
		}

		var fill events.OrderFilled
		if err := env.Unpack(&fill); err != nil {
			log.Printf("Failed to unpack OrderFilled: %v", err)
			_ = message.Nack(false, false)
			continue
		}

		pos, exists := positions[fill.Symbol]
		if !exists {
			pos = &Position{}
			positions[fill.Symbol] = pos
		}

		// Apply the fill mathematically
		fillPnL := pos.ApplyFill(fill.Side, fill.Quantity, fill.Price)

		// Publish updated position
		update := events.PositionUpdated{
			Symbol:      fill.Symbol,
			Quantity:    pos.Quantity,
			Average:     pos.Average,
			RealizedPnL: pos.RealizedPnL,
			Time:        time.Now().UnixMilli(),
		}

		updateBody, err := events.Wrap(events.EventTypePositionUpdated, env.TraceID, update)
		if err != nil {
			log.Printf("Failed to wrap position update: %v", err)
			_ = message.Nack(false, false)
			continue
		}

		err = rabbit.PublishPersistent(
			ch,
			constants.ExchangePositions,
			constants.RoutingKeyPositionUpdate+fill.Symbol,
			updateBody,
		)
		if err != nil {
			log.Printf("Failed to publish position update: %v", err)
			_ = message.Nack(false, true)
			continue
		}

		log.Printf("[Trace: %s] Fill [%s %s %.4f @ %.2f] -> Position: %.4f @ %.2f | Fill PnL: $%.2f | Total Realized: $%.2f",
			env.TraceID, fill.Symbol, fill.Side, fill.Quantity, fill.Price,
			pos.Quantity, pos.Average, fillPnL, pos.RealizedPnL)

		_ = message.Ack(false)
	}
}
