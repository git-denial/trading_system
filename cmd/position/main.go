package main

import (
	"log"
	"time"

	"github.com/shopspring/decimal"

	"trading-system/constants"
	"trading-system/internal/messaging"
	"trading-system/pkg/events"
	"trading-system/pkg/dedup"
)

type Position struct {
	Quantity    decimal.Decimal // > 0: Long, < 0: Short, 0: Flat
	Average     decimal.Decimal // Cost basis per unit
	RealizedPnL decimal.Decimal // Cumulative realized PnL
}

// ApplyFill updates position inventory, cost basis, and calculates realized PnL.
func (pos *Position) ApplyFill(side string, qty, price decimal.Decimal) (pnl decimal.Decimal) {
	if qty.LessThanOrEqual(decimal.Zero) || price.LessThanOrEqual(decimal.Zero) {
		return decimal.Zero
	}

	signedQty := qty
	if side == "SELL" {
		signedQty = qty.Neg()
	}

	// 1. FLAT: Opening a brand new position
	if pos.Quantity.IsZero() {
		pos.Quantity = signedQty
		pos.Average = price
		return decimal.Zero
	}

	// 2. INCREASING: Long + BUY or Short + SELL
	isIncreasing := (pos.Quantity.GreaterThan(decimal.Zero) && side == "BUY") ||
		(pos.Quantity.LessThan(decimal.Zero) && side == "SELL")
	if isIncreasing {
		currentAbs := pos.Quantity.Abs()
		totalCost := currentAbs.Mul(pos.Average).Add(qty.Mul(price))
		pos.Quantity = pos.Quantity.Add(signedQty)
		pos.Average = totalCost.Div(pos.Quantity.Abs())
		return decimal.Zero
	}

	// 3. DECREASING / CLOSING / FLIPPING
	currentAbs := pos.Quantity.Abs()

	// Case 3A: Partial reduction (inventory remaining in same direction)
	if qty.LessThan(currentAbs) {
		if pos.Quantity.GreaterThan(decimal.Zero) { // Closing Long
			pnl = qty.Mul(price.Sub(pos.Average))
		} else { // Covering Short
			pnl = qty.Mul(pos.Average.Sub(price))
		}
		pos.Quantity = pos.Quantity.Add(signedQty)
		pos.RealizedPnL = pos.RealizedPnL.Add(pnl)
		// NOTE: Average entry price of remaining inventory remains UNCHANGED
		return pnl
	}

	// Case 3B: Exact complete close (position becomes flat)
	if qty.Equal(currentAbs) {
		if pos.Quantity.GreaterThan(decimal.Zero) {
			pnl = currentAbs.Mul(price.Sub(pos.Average))
		} else {
			pnl = currentAbs.Mul(pos.Average.Sub(price))
		}
		pos.Quantity = decimal.Zero
		pos.Average = decimal.Zero
		pos.RealizedPnL = pos.RealizedPnL.Add(pnl)
		return pnl
	}

	// Case 3C: Position Flip (e.g., Long 1.0 -> SELL 2.5 -> Short 1.5)
	// First: Close existing inventory
	if pos.Quantity.GreaterThan(decimal.Zero) {
		pnl = currentAbs.Mul(price.Sub(pos.Average))
	} else {
		pnl = currentAbs.Mul(pos.Average.Sub(price))
	}
	pos.RealizedPnL = pos.RealizedPnL.Add(pnl)

	// Second: Open new opposite position with remainder
	remainderQty := qty.Sub(currentAbs)
	if side == "BUY" {
		pos.Quantity = remainderQty
	} else {
		pos.Quantity = remainderQty.Neg()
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

	deduplicator := dedup.New(15*time.Minute, 50000)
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

		// IDEMPOTENCY CHECK: Ensure fill is applied only once
		if deduplicator.Check(fill.ExecutionID) {
			log.Printf("[Trace: %s] Duplicate OrderFilled detected for ExecutionID [%s]. Skipping.", env.TraceID, fill.ExecutionID)
			_ = message.Ack(false)
			continue
		}
		
		pos,exists := positions[fill.Symbol]


		if !exists {
			pos = &Position{
				Quantity:    decimal.Zero,
				Average:     decimal.Zero,
				RealizedPnL: decimal.Zero,
			}
			positions[fill.Symbol] = pos
		}

        candidate := *pos 
               
        fillPnL := candidate.ApplyFill(fill.Side, fill.Quantity, fill.Price)


		// Publish updated position
		update := events.PositionUpdated{
			Symbol:      fill.Symbol,
			Quantity:    candidate.Quantity,
			Average:     candidate.Average,
			RealizedPnL: candidate.RealizedPnL,
			Time:        time.Now().UnixMilli(),
		}

		updateBody, err := events.Wrap(events.EventTypePositionUpdated, env.TraceID, update)
		if err != nil {
			log.Printf("Failed to wrap position update: %v", err)
			_ = message.Nack(false, false)
			continue
		}

                log.Printf("[Trace: %s] Fill [%s %s %s @ %s] -> Position: %s @ %s | Fill PnL: $%s | Total Realized: $%s",
                        env.TraceID, fill.Symbol, fill.Side,
                        fill.Quantity.StringFixed(4), fill.Price.StringFixed(2),
                        candidate.Quantity.StringFixed(4), candidate.Average.StringFixed(2),
                        fillPnL.StringFixed(2), candidate.RealizedPnL.StringFixed(2))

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


		positions[fill.Symbol] = &candidate
		deduplicator.Set(fill.ExecutionID)
		_ = message.Ack(false)
	}
}
