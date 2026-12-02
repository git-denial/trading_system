// Package position implements inventory, cost-basis and realized-PnL
// accounting for a single symbol. It is pure math (no broker, no storage)
// so it can be shared by services and unit-tested in isolation.
package position

import "github.com/shopspring/decimal"

// Position is the accounting state of one symbol.
type Position struct {
	Quantity    decimal.Decimal // > 0: Long, < 0: Short, 0: Flat
	Average     decimal.Decimal // Cost basis per unit
	RealizedPnL decimal.Decimal // Cumulative realized PnL
}

// ApplyFill updates position inventory, cost basis, and calculates
// realized PnL. It returns the PnL realized by this fill.
//
// Callers must validate side/qty/price first (events.ValidateOrder):
// non-positive qty or price leaves the position untouched, and any side
// that is not exactly "SELL" is treated as "BUY" (legacy behavior, kept
// only as a defensive fallback).
func (pos *Position) ApplyFill(side string, qty, price decimal.Decimal) (pnl decimal.Decimal) {
	if qty.LessThanOrEqual(decimal.Zero) || price.LessThanOrEqual(decimal.Zero) {
		return decimal.Zero
	}

	signedQty := qty
	if side == "SELL" {
		signedQty = qty.Neg()
	}

	// 1. FLAT: opening a brand new position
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

	// Case 3A: partial reduction (inventory remaining in same direction)
	if qty.LessThan(currentAbs) {
		if pos.Quantity.GreaterThan(decimal.Zero) { // closing long
			pnl = qty.Mul(price.Sub(pos.Average))
		} else { // covering short
			pnl = qty.Mul(pos.Average.Sub(price))
		}
		pos.Quantity = pos.Quantity.Add(signedQty)
		pos.RealizedPnL = pos.RealizedPnL.Add(pnl)
		// Average entry price of the remaining inventory is unchanged.
		return pnl
	}

	// Case 3B: exact complete close (position becomes flat)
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

	// Case 3C: position flip (e.g. Long 1.0 -> SELL 2.5 -> Short 1.5).
	// First close the existing inventory...
	if pos.Quantity.GreaterThan(decimal.Zero) {
		pnl = currentAbs.Mul(price.Sub(pos.Average))
	} else {
		pnl = currentAbs.Mul(pos.Average.Sub(price))
	}
	pos.RealizedPnL = pos.RealizedPnL.Add(pnl)

	// ...then open the new opposite position with the remainder.
	remainderQty := qty.Sub(currentAbs)
	if side == "BUY" {
		pos.Quantity = remainderQty
	} else {
		pos.Quantity = remainderQty.Neg()
	}
	pos.Average = price // New position cost basis is this fill's price

	return pnl
}
