package main

import (
	"database/sql"
	"sort"
	"time"

	"github.com/shopspring/decimal"

	"trading-system/constants"
	"trading-system/internal/storage"
)

type symbolState struct {
	Symbol         string
	PosQty         decimal.Decimal
	Average        decimal.Decimal
	RealizedPnL    decimal.Decimal
	RiskQty        decimal.Decimal
	InFlightNet    decimal.Decimal
	ReservedCount  int
	SubmittedCount int
	HasPos         bool
	HasRisk        bool
}

type dbSnapshotMsg struct {
	PosReady       bool
	PosErr         string
	RiskReady      bool
	RiskErr        string
	Symbols        []symbolState
	FillsPos       int
	FillsRisk      int
	OnlyPosCount   int
	OnlyRiskCount  int
	TotalReserved  int
	TotalSubmitted int
	TotalPnL       decimal.Decimal
	FetchedAt      time.Time
}

func readDBSnapshot() dbSnapshotMsg {
	snap := dbSnapshotMsg{
		FetchedAt: time.Now(),
		TotalPnL:  decimal.Zero,
	}

	bySymbol := map[string]*symbolState{}
	getSym := func(sym string) *symbolState {
		if s, ok := bySymbol[sym]; ok {
			return s
		}
		s := &symbolState{
			Symbol:      sym,
			PosQty:      decimal.Zero,
			Average:     decimal.Zero,
			RealizedPnL: decimal.Zero,
			RiskQty:     decimal.Zero,
			InFlightNet: decimal.Zero,
		}
		bySymbol[sym] = s
		return s
	}

	var posFills map[string]bool
	if posDB, err := storage.OpenReadOnly(constants.DBPathPosition); err != nil {
		snap.PosErr = err.Error()
	} else {
		func() {
			defer posDB.Close()
			fills, err := loadInboxIDs(posDB)
			if err != nil {
				snap.PosErr = err.Error()
				return
			}
			posFills = fills
			snap.FillsPos = len(fills)

			rows, err := posDB.Query(`SELECT symbol, quantity, average, realized_pnl FROM positions`)
			if err != nil {
				snap.PosErr = err.Error()
				return
			}
			defer rows.Close()
			for rows.Next() {
				var sym, qStr, avgStr, pnlStr string
				if err := rows.Scan(&sym, &qStr, &avgStr, &pnlStr); err != nil {
					snap.PosErr = err.Error()
					return
				}
				q, err1 := decimal.NewFromString(qStr)
				avg, err2 := decimal.NewFromString(avgStr)
				pnl, err3 := decimal.NewFromString(pnlStr)
				if err1 != nil || err2 != nil || err3 != nil {
					continue
				}
				st := getSym(sym)
				st.PosQty = q
				st.Average = avg
				st.RealizedPnL = pnl
				st.HasPos = true
				snap.TotalPnL = snap.TotalPnL.Add(pnl)
			}
			if err := rows.Err(); err != nil {
				snap.PosErr = err.Error()
				return
			}
			snap.PosReady = true
		}()
	}

	var riskFills map[string]bool
	if riskDB, err := storage.OpenReadOnly(constants.DBPathRisk); err != nil {
		snap.RiskErr = err.Error()
	} else {
		func() {
			defer riskDB.Close()
			fills, err := loadInboxIDs(riskDB)
			if err != nil {
				snap.RiskErr = err.Error()
				return
			}
			riskFills = fills
			snap.FillsRisk = len(fills)

			rows, err := riskDB.Query(`SELECT symbol, quantity FROM positions`)
			if err != nil {
				snap.RiskErr = err.Error()
				return
			}
			defer rows.Close()
			for rows.Next() {
				var sym, qStr string
				if err := rows.Scan(&sym, &qStr); err != nil {
					snap.RiskErr = err.Error()
					return
				}
				q, err := decimal.NewFromString(qStr)
				if err != nil {
					continue
				}
				st := getSym(sym)
				st.RiskQty = q
				st.HasRisk = true
			}
			if err := rows.Err(); err != nil {
				snap.RiskErr = err.Error()
				return
			}

			inFlightRows, err := riskDB.Query(`SELECT symbol, side, quantity, status FROM in_flight_orders`)
			if err != nil {
				snap.RiskErr = err.Error()
				return
			}
			defer inFlightRows.Close()
			for inFlightRows.Next() {
				var sym, side, qStr, status string
				if err := inFlightRows.Scan(&sym, &side, &qStr, &status); err != nil {
					snap.RiskErr = err.Error()
					return
				}
				q, err := decimal.NewFromString(qStr)
				if err != nil {
					continue
				}
				st := getSym(sym)
				if side == "BUY" {
					st.InFlightNet = st.InFlightNet.Add(q)
				} else if side == "SELL" {
					st.InFlightNet = st.InFlightNet.Sub(q)
				}
				switch status {
				case "RESERVED":
					st.ReservedCount++
					snap.TotalReserved++
				case "SUBMITTED":
					st.SubmittedCount++
					snap.TotalSubmitted++
				}
			}
			if err := inFlightRows.Err(); err != nil {
				snap.RiskErr = err.Error()
				return
			}
			snap.RiskReady = true
		}()
	}

	if snap.PosReady && snap.RiskReady {
		for id := range posFills {
			if !riskFills[id] {
				snap.OnlyPosCount++
			}
		}
		for id := range riskFills {
			if !posFills[id] {
				snap.OnlyRiskCount++
			}
		}
	}

	names := make([]string, 0, len(bySymbol))
	for sym := range bySymbol {
		names = append(names, sym)
	}
	sort.Strings(names)
	for _, sym := range names {
		snap.Symbols = append(snap.Symbols, *bySymbol[sym])
	}

	return snap
}

func loadInboxIDs(db *sql.DB) (map[string]bool, error) {
	rows, err := db.Query(`SELECT execution_id FROM fills_inbox`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make(map[string]bool)
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		out[id] = true
	}
	return out, rows.Err()
}
