// Command reconcile cross-checks the position service's and the risk
// engine's databases — the two independent projections of the same fill
// stream. Both files are opened read-only (mode=ro), so it can run
// against live services with a structural guarantee of never writing.
//
// Checks:
//  1. Fill coverage — execution IDs present in one fills_inbox but not
//     the other means an event reached only one consumer (binding typo,
//     discarded message, misrouted queue).
//  2. Settled positions — net quantity per symbol differing between the
//     two views means the same fill was applied differently (application
//     bug or validation divergence).
//
// Run it while the queues are drained. A busy queue reads as "behind",
// not "divergent" — re-run to tell them apart (divergence persists,
// lag clears).
//
// Exit code: 0 = databases agree, 1 = disagreement (or error).
package main

import (
	"database/sql"
	"fmt"
	"os"
	"sort"

	"github.com/shopspring/decimal"

	"trading-system/constants"
	"trading-system/internal/storage"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintf(os.Stderr, "reconcile: %v\n", err)
		os.Exit(1)
	}
}

func run() error {
	posDB, err := storage.OpenReadOnly(constants.DBPathPosition)
	if err != nil {
		return fmt.Errorf("open position db: %w", err)
	}
	defer posDB.Close()

	riskDB, err := storage.OpenReadOnly(constants.DBPathRisk)
	if err != nil {
		return fmt.Errorf("open risk db: %w", err)
	}
	defer riskDB.Close()

	divergent := false

	// 1. Fill coverage.
	posFills, err := loadIDs(posDB)
	if err != nil {
		return fmt.Errorf("read position fills_inbox: %w", err)
	}
	riskFills, err := loadIDs(riskDB)
	if err != nil {
		return fmt.Errorf("read risk fills_inbox: %w", err)
	}

	onlyPos := setDiff(posFills, riskFills)
	onlyRisk := setDiff(riskFills, posFills)
	if len(onlyPos) > 0 || len(onlyRisk) > 0 {
		divergent = true
		fmt.Println("FILL COVERAGE MISMATCH")
		fmt.Printf("  in position.db only (%d): %s\n", len(onlyPos), preview(onlyPos))
		fmt.Printf("  in risk.db only     (%d): %s\n", len(onlyRisk), preview(onlyRisk))
	} else {
		fmt.Printf("fill coverage: OK (%d fills known to both)\n", len(posFills))
	}

	// 2. Settled positions.
	posPositions, err := loadPositions(posDB)
	if err != nil {
		return fmt.Errorf("read position positions: %w", err)
	}
	riskPositions, err := loadPositions(riskDB)
	if err != nil {
		return fmt.Errorf("read risk positions: %w", err)
	}

	symbols := make(map[string]bool)
	for s := range posPositions {
		symbols[s] = true
	}
	for s := range riskPositions {
		symbols[s] = true
	}
	sorted := make([]string, 0, len(symbols))
	for s := range symbols {
		sorted = append(sorted, s)
	}
	sort.Strings(sorted)

	mismatches := 0
	for _, s := range sorted {
		pq := posPositions[s]
		rq := riskPositions[s]
		if pq.Cmp(rq) != 0 {
			mismatches++
			fmt.Printf("POSITION MISMATCH %s: position.db=%s risk.db=%s\n", s, pq, rq)
		}
	}
	if mismatches > 0 {
		divergent = true
	} else {
		fmt.Println("settled positions: OK (both views agree)")
	}

	if divergent {
		fmt.Println("RESULT: DIVERGENT — investigate before trusting either view.")
		os.Exit(1)
	}
	fmt.Println("RESULT: databases agree.")
	return nil
}

func loadIDs(db *sql.DB) (map[string]bool, error) {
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

func loadPositions(db *sql.DB) (map[string]decimal.Decimal, error) {
	rows, err := db.Query(`SELECT symbol, quantity FROM positions`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make(map[string]decimal.Decimal)
	for rows.Next() {
		var symbol, qty string
		if err := rows.Scan(&symbol, &qty); err != nil {
			return nil, err
		}
		v, err := decimal.NewFromString(qty)
		if err != nil {
			return nil, fmt.Errorf("symbol %s: bad quantity %q: %w", symbol, qty, err)
		}
		out[symbol] = v
	}
	return out, rows.Err()
}

func setDiff(a, b map[string]bool) []string {
	var out []string
	for k := range a {
		if !b[k] {
			out = append(out, k)
		}
	}
	sort.Strings(out)
	return out
}

// preview keeps the report readable when the diff is large.
func preview(ids []string) string {
	const max = 5
	if len(ids) == 0 {
		return "(none)"
	}
	if len(ids) <= max {
		return fmt.Sprintf("%v", ids)
	}
	return fmt.Sprintf("%v ... and %d more", ids[:max], len(ids)-max)
}
