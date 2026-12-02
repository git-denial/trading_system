package events

import "github.com/shopspring/decimal"

type OrderIntent struct {
	ID       string          `json:"id"`
	SignalID string          `json:"signal_id"`
	Symbol   string          `json:"symbol"`
	Side     string          `json:"side"`
	Quantity decimal.Decimal `json:"quantity"`
	Price    decimal.Decimal `json:"price"`
	Time     int64           `json:"time"`
}

// OrderCreated is the order the risk engine publishes for an approved
// intent. Attempt numbers the publish: 1 for the first, incremented on
// every outbox replay. A dead-lettered copy carries the attempt of the
// copy it expired from, so a stale dead-letter from an earlier copy can
// never release the reservation a newer copy stands for.
type OrderCreated struct {
	OrderID  string          `json:"order_id"`
	SignalID string          `json:"signal_id"`
	Symbol   string          `json:"symbol"`
	Side     string          `json:"side"`
	Quantity decimal.Decimal `json:"quantity"`
	Price    decimal.Decimal `json:"price"`
	Time     int64           `json:"time"`
	Attempt  int             `json:"attempt"`
}

type OrderSubmitted struct {
	OrderID     string `json:"order_id"`
	ExecutionID string `json:"execution_id"`
	Symbol      string `json:"symbol"`
	Time        int64  `json:"time"`
}

type OrderFilled struct {
	OrderID     string          `json:"order_id"`
	ExecutionID string          `json:"execution_id"`
	Symbol      string          `json:"symbol"`
	Side        string          `json:"side"`
	Quantity    decimal.Decimal `json:"quantity"`
	Price       decimal.Decimal `json:"price"`
	Time        int64           `json:"time"`
}

type PositionUpdated struct {
	Symbol      string          `json:"symbol"`
	Quantity    decimal.Decimal `json:"quantity"`
	Average     decimal.Decimal `json:"average"`
	RealizedPnL decimal.Decimal `json:"realized_pnl"`
	Time        int64           `json:"time"`
}
