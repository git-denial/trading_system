package main

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"strings"

	"github.com/shopspring/decimal"

	"trading-system/internal/storage"
	"trading-system/pkg/position"
)

type dbInFlightOrder struct {
	OrderID   string
	Symbol    string
	Side      string
	Quantity  decimal.Decimal
	Status    string
	CreatedAt int64
	UpdatedAt int64
}

func readPositionsDB(path string) (ready bool, rowsOut map[string]position.Position, err error) {
	if _, statErr := os.Stat(path); errors.Is(statErr, fs.ErrNotExist) {
		return false, nil, nil
	} else if statErr != nil {
		return false, nil, statErr
	}

	db, err := storage.OpenReadOnly(path)
	if err != nil {
		return false, nil, err
	}
	defer db.Close()

	rows, err := db.Query(`SELECT symbol, quantity, average, realized_pnl FROM positions ORDER BY symbol`)
	if err != nil {
		if isNoSuchTable(err) {
			return false, nil, nil
		}
		return false, nil, fmt.Errorf("query positions: %w", err)
	}
	defer rows.Close()

	out := make(map[string]position.Position)
	for rows.Next() {
		var sym, qtyStr, avgStr, pnlStr string
		if err := rows.Scan(&sym, &qtyStr, &avgStr, &pnlStr); err != nil {
			return false, nil, err
		}
		qty, err := decimal.NewFromString(qtyStr)
		if err != nil {
			return false, nil, fmt.Errorf("%s quantity %q: %w", sym, qtyStr, err)
		}
		avg, err := decimal.NewFromString(avgStr)
		if err != nil {
			return false, nil, fmt.Errorf("%s average %q: %w", sym, avgStr, err)
		}
		pnl, err := decimal.NewFromString(pnlStr)
		if err != nil {
			return false, nil, fmt.Errorf("%s realized_pnl %q: %w", sym, pnlStr, err)
		}
		out[sym] = position.Position{
			Quantity:    qty,
			Average:     avg,
			RealizedPnL: pnl,
		}
	}
	if err := rows.Err(); err != nil {
		return false, nil, err
	}
	return true, out, nil
}

func readInFlightDB(path string) (ready bool, orders []dbInFlightOrder, err error) {
	if _, statErr := os.Stat(path); errors.Is(statErr, fs.ErrNotExist) {
		return false, nil, nil
	} else if statErr != nil {
		return false, nil, statErr
	}

	db, err := storage.OpenReadOnly(path)
	if err != nil {
		return false, nil, err
	}
	defer db.Close()

	rows, err := db.Query(`
		SELECT order_id, symbol, side, quantity, status, created_at, updated_at
		FROM in_flight_orders
		ORDER BY created_at DESC, order_id ASC`)
	if err != nil {
		if isNoSuchTable(err) {
			return false, nil, nil
		}
		return false, nil, fmt.Errorf("query in_flight_orders: %w", err)
	}
	defer rows.Close()

	for rows.Next() {
		var o dbInFlightOrder
		var qtyStr string
		if err := rows.Scan(&o.OrderID, &o.Symbol, &o.Side, &qtyStr, &o.Status, &o.CreatedAt, &o.UpdatedAt); err != nil {
			return false, nil, err
		}
		qty, err := decimal.NewFromString(qtyStr)
		if err != nil {
			return false, nil, fmt.Errorf("order %s quantity %q: %w", o.OrderID, qtyStr, err)
		}
		o.Quantity = qty
		orders = append(orders, o)
	}
	if err := rows.Err(); err != nil {
		return false, nil, err
	}
	return true, orders, nil
}

func isNoSuchTable(err error) bool {
	return err != nil && strings.Contains(err.Error(), "no such table")
}
