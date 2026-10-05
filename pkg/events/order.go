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

type OrderCreated struct {
	OrderID  string          `json:"order_id"`
	SignalID string          `json:"signal_id"`
	Symbol   string          `json:"symbol"`
	Side     string          `json:"side"`
	Quantity decimal.Decimal `json:"quantity"`
	Price    decimal.Decimal `json:"price"`
	Time     int64           `json:"time"`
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
