package events

import (
	"errors"
	"fmt"

	"github.com/shopspring/decimal"
)

// ErrInvalidSide is returned for any side that is not exactly "BUY" or "SELL".
// Before this validator existed, the position service treated any unknown
// side as a BUY while the risk engine treated it as neutral — the two books
// silently diverged. One shared definition closes that gap.
var ErrInvalidSide = errors.New("side must be BUY or SELL")

// ValidateOrder checks the fields every order-shaped event (intent, fill)
// must satisfy before any service is allowed to book it. Call it at
// ingress, before any state change.
func ValidateOrder(side string, qty, price decimal.Decimal) error {
	if side != "BUY" && side != "SELL" {
		return fmt.Errorf("%w: got %q", ErrInvalidSide, side)
	}
	if !qty.IsPositive() {
		return fmt.Errorf("quantity must be positive, got %s", qty)
	}
	if !price.IsPositive() {
		return fmt.Errorf("price must be positive, got %s", price)
	}
	return nil
}
