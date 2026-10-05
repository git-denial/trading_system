package events

import "github.com/shopspring/decimal"

type MarketTick struct {
	Symbol string          `json:"symbol"`
	Price  decimal.Decimal `json:"price"`
	Volume decimal.Decimal `json:"volume"`
	Time   int64           `json:"time"`
}
