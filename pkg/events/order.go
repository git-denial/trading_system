package events

type OrderIntent struct {
	ID       string  `json:"id"`
	SignalID string  `json:"signal_id"`
	Symbol   string  `json:"symbol"`
	Side     string  `json:"side"`
	Quantity float64 `json:"quantity"`
	Price    float64 `json:"price"`
	Time     int64   `json:"time"`
}

type OrderCreated struct {
	OrderID  string  `json:"order_id"`
	SignalID string  `json:"signal_id"`
	Symbol   string  `json:"symbol"`
	Side     string  `json:"side"`
	Quantity float64 `json:"quantity"`
	Price    float64 `json:"price"`
	Time     int64   `json:"time"`
}

type OrderSubmitted struct {
	OrderID      string `json:"order_id"`
	ExecutionID  string `json:"execution_id"`
	Symbol       string `json:"symbol"`
	Time         int64  `json:"time"`
}

type OrderFilled struct {
	OrderID      string  `json:"order_id"`
	ExecutionID  string  `json:"execution_id"`
	Symbol       string  `json:"symbol"`
	Side         string  `json:"side"`
	Quantity     float64 `json:"quantity"`
	Price        float64 `json:"price"`
	Time         int64   `json:"time"`
}

type PositionUpdated struct {
	Symbol   string  `json:"symbol"`
	Quantity float64 `json:"quantity"`
	RealizedPnL float64 `json:"realized_pnl"`
	Average  float64 `json:"average"`
	Time     int64   `json:"time"`
}
