package main

import (
	"database/sql"
	"errors"
	"fmt"
	"sort"

	"github.com/shopspring/decimal"

	"trading-system/internal/storage"
)

// snapshot is a point-in-time view of both databases, used for reporting
// and for the replay probe's before/after comparison.
type snapshot struct {
	FillsPos     int
	FillsRisk    int
	PositionRows []string // human-readable, e.g. "BTCUSDT qty=0.20 avg=65001.23 pnl=0.00"
	posQty       map[string]decimal.Decimal
	riskQty      map[string]decimal.Decimal
}

// Summary is a stable one-line digest for equality comparison.
func (s snapshot) Summary() string {
	syms := make([]string, 0, len(s.posQty))
	for sym := range s.posQty {
		syms = append(syms, sym)
	}
	sort.Strings(syms)
	out := ""
	for _, sym := range syms {
		out += fmt.Sprintf("%s=%s;", sym, s.posQty[sym].String())
	}
	return fmt.Sprintf("fills %d/%d %s", s.FillsPos, s.FillsRisk, out)
}

// readSnapshot opens both databases read-only and reads everything the
// checks and reports need. It fails if either file cannot be opened —
// callers surface that as a check failure.
func readSnapshot(posPath, riskPath string) (snapshot, error) {
	var s snapshot

	posDB, err := storage.OpenReadOnly(posPath)
	if err != nil {
		return s, fmt.Errorf("position db: %w", err)
	}
	defer posDB.Close()

	riskDB, err := storage.OpenReadOnly(riskPath)
	if err != nil {
		return s, fmt.Errorf("risk db: %w", err)
	}
	defer riskDB.Close()

	if err := posDB.QueryRow(`SELECT COUNT(*) FROM fills_inbox`).Scan(&s.FillsPos); err != nil {
		return s, fmt.Errorf("position fills_inbox: %w", err)
	}
	if err := riskDB.QueryRow(`SELECT COUNT(*) FROM fills_inbox`).Scan(&s.FillsRisk); err != nil {
		return s, fmt.Errorf("risk fills_inbox: %w", err)
	}

	s.posQty = map[string]decimal.Decimal{}
	rows, err := posDB.Query(`SELECT symbol, quantity, average, realized_pnl FROM positions ORDER BY symbol`)
	if err != nil {
		return s, fmt.Errorf("position ledger: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var sym, qty, avg, pnl string
		if err := rows.Scan(&sym, &qty, &avg, &pnl); err != nil {
			return s, fmt.Errorf("scan position ledger: %w", err)
		}
		q, err := decimal.NewFromString(qty)
		if err != nil {
			return s, fmt.Errorf("position %s quantity %q: %w", sym, qty, err)
		}
		s.posQty[sym] = q
		s.PositionRows = append(s.PositionRows, fmt.Sprintf("%s qty=%s avg=%s pnl=%s", sym, qty, avg, pnl))
	}
	if err := rows.Err(); err != nil {
		return s, err
	}

	s.riskQty = map[string]decimal.Decimal{}
	rows, err = riskDB.Query(`SELECT symbol, quantity FROM positions`)
	if err != nil {
		return s, fmt.Errorf("risk positions: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var sym, qty string
		if err := rows.Scan(&sym, &qty); err != nil {
			return s, fmt.Errorf("scan risk positions: %w", err)
		}
		q, err := decimal.NewFromString(qty)
		if err != nil {
			return s, fmt.Errorf("risk %s quantity %q: %w", sym, qty, err)
		}
		s.riskQty[sym] = q
	}
	return s, rows.Err()
}

// inboxHas reports whether an execution id is already in a database's
// fills_inbox (used by the replay probe).
func inboxHas(dbPath, execID string) bool {
	db, err := storage.OpenReadOnly(dbPath)
	if err != nil {
		return false
	}
	defer db.Close()
	var seen bool
	if err := db.QueryRow(`SELECT EXISTS(SELECT 1 FROM fills_inbox WHERE execution_id = ?)`, execID).Scan(&seen); err != nil {
		return false
	}
	return seen
}

// runDBChecks verifies the database-level invariants (I1-I4). It takes
// explicit paths so tests can point it at seeded databases.
func runDBChecks(posPath, riskPath string, maxPosition decimal.Decimal) []CheckResult {
	var out []CheckResult

	snap, err := readSnapshot(posPath, riskPath)
	if err != nil {
		return append(out, CheckResult{"open databases", Fail,
			err.Error() + " — if a service was SIGKILLed, its -wal may need the owning service to have restarted once (see storage/readonly.go)"})
	}

	// I1: fill coverage — both inboxes know exactly the same execution ids.
	posIDs, err := loadFillIDs(posPath)
	if err != nil {
		return append(out, CheckResult{"fill coverage", Fail, err.Error()})
	}
	riskIDs, err := loadFillIDs(riskPath)
	if err != nil {
		return append(out, CheckResult{"fill coverage", Fail, err.Error()})
	}
	onlyPos, onlyRisk := setDiff(posIDs, riskIDs), setDiff(riskIDs, posIDs)
	switch {
	case len(onlyPos) > 0 || len(onlyRisk) > 0:
		out = append(out, CheckResult{"fill coverage", Fail, fmt.Sprintf(
			"diverged: %d fill(s) only in position.db %s; %d only in risk.db %s",
			len(onlyPos), preview(onlyPos), len(onlyRisk), preview(onlyRisk))})
	default:
		out = append(out, CheckResult{"fill coverage", Pass,
			fmt.Sprintf("%d fill(s) known to both services", len(posIDs))})
	}

	// I2: settled positions — both projections computed the same net quantity.
	symbols := make(map[string]bool)
	for sym := range snap.posQty {
		symbols[sym] = true
	}
	for sym := range snap.riskQty {
		symbols[sym] = true
	}
	sorted := make([]string, 0, len(symbols))
	for sym := range symbols {
		sorted = append(sorted, sym)
	}
	sort.Strings(sorted)
	var mism []string
	for _, sym := range sorted {
		pq, rq := snap.posQty[sym], snap.riskQty[sym] // missing = zero
		if pq.Cmp(rq) != 0 {
			mism = append(mism, fmt.Sprintf("%s position.db=%s risk.db=%s", sym, pq, rq))
		}
	}
	if len(mism) > 0 {
		out = append(out, CheckResult{"settled positions", Fail,
			"views disagree: " + joinAll(mism, "; ")})
	} else {
		out = append(out, CheckResult{"settled positions", Pass,
			fmt.Sprintf("both views agree across %d symbol(s)", len(sorted))})
	}

	// I3: position limit — settled positions respect the risk limit.
	// This is a hard invariant: a reservation can leave the book only
	// through its order's fill (which settles the same quantity 1:1) or
	// through a broker dead-letter (the order is provably expired or
	// poison-dropped and can never fill). Capacity can no longer be
	// minted while live orders sit in queues, so any breach is
	// unconditionally a bug.
	var breaches []string
	for _, sym := range sorted {
		q := snap.riskQty[sym]
		if q.Abs().GreaterThan(maxPosition) {
			breaches = append(breaches, fmt.Sprintf("%s=%s (limit %s)", sym, q, maxPosition))
		}
	}
	if len(breaches) > 0 {
		out = append(out, CheckResult{"position limit", Fail,
			"settled position exceeds limit: " + joinAll(breaches, "; ")})
	} else {
		out = append(out, CheckResult{"position limit", Pass,
			fmt.Sprintf("all positions within |qty| <= %s", maxPosition)})
	}

	// I4: reservations — nothing left RESERVED or SUBMITTED. RESERVED
	// means an approval whose order never reached execution; SUBMITTED
	// means an order that reached execution but never settled. Execution
	// Acks an order only after its fill is broker-confirmed, so an order
	// killed mid-flight is requeued by the durable queue and fills after
	// the restart — and the drain's restart sweeps give it every chance.
	// Once every state queue is empty, a SUBMITTED row therefore means
	// the fill was lost, dropped as poison, or mis-keyed: exactly the
	// lost-fill regression this suite exists to catch, and the only
	// check that catches it (a fill lost to BOTH services leaves
	// I1/I2/I3/I5 clean).
	reserved, submitted, err := reservationCounts(riskPath)
	if err != nil {
		out = append(out, CheckResult{"reservations", Fail, err.Error()})
	} else {
		switch {
		case reserved > 0:
			out = append(out, CheckResult{"reservations drained", Fail,
				fmt.Sprintf("%d order(s) still RESERVED after drain — approved but never published/submitted", reserved)})
		default:
			out = append(out, CheckResult{"reservations drained", Pass, "no RESERVED orders remain"})
		}
		switch {
		case submitted > 0:
			out = append(out, CheckResult{"submitted residue", Fail,
				fmt.Sprintf("%d SUBMITTED order(s) never settled — with the state queues empty, the fill was lost, dropped as poison, or mis-keyed (a killed order requeues and refills after restart)", submitted)})
		default:
			out = append(out, CheckResult{"submitted residue", Pass, "every submitted order settled"})
		}
	}

	return out
}

// loadFillIDs reads a fills_inbox as a set.
func loadFillIDs(dbPath string) (map[string]bool, error) {
	db, err := storage.OpenReadOnly(dbPath)
	if err != nil {
		return nil, fmt.Errorf("open %s: %w", dbPath, err)
	}
	defer db.Close()
	rows, err := db.Query(`SELECT execution_id FROM fills_inbox`)
	if err != nil {
		return nil, fmt.Errorf("read fills_inbox in %s: %w", dbPath, err)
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

// reservationCounts counts in-flight rows by status. The literals must
// match the status values used by storage.RiskStore.
func reservationCounts(riskPath string) (reserved, submitted int, err error) {
	db, err := storage.OpenReadOnly(riskPath)
	if err != nil {
		return 0, 0, fmt.Errorf("open %s: %w", riskPath, err)
	}
	defer db.Close()
	rows, err := db.Query(`SELECT status, COUNT(*) FROM in_flight_orders GROUP BY status`)
	if err != nil {
		return 0, 0, fmt.Errorf("read in_flight_orders: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var status string
		var n int
		if err := rows.Scan(&status, &n); err != nil {
			return 0, 0, err
		}
		switch status {
		case "RESERVED":
			reserved = n
		case "SUBMITTED":
			submitted = n
		}
	}
	return reserved, submitted, rows.Err()
}

// releasedReasonCounts reads the risk engine's dead-letter audit
// trail, split by release reason: "expired" is the immediate
// dead-letter release of a still-RESERVED order; "expired-submitted"
// is the deferred-release worker retiring a SUBMITTED order whose fill
// provably never landed. Only the latter proves the audit's
// stuck-SUBMITTED edge actually recovered, so the scenarios count the
// two paths separately. The long-outage scenario requires their total
// to be non-zero: zero means nothing expired and the scenario verified
// nothing.
func releasedReasonCounts(riskPath string) (expired, expiredSubmitted int, err error) {
	db, err := storage.OpenReadOnly(riskPath)
	if err != nil {
		return 0, 0, fmt.Errorf("open %s: %w", riskPath, err)
	}
	defer db.Close()
	rows, err := db.Query(`SELECT reason, COUNT(*) FROM released_orders GROUP BY reason`)
	if err != nil {
		return 0, 0, fmt.Errorf("read released_orders: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var reason string
		var n int
		if err := rows.Scan(&reason, &n); err != nil {
			return 0, 0, err
		}
		switch reason {
		case storage.ReleaseReasonExpired:
			expired = n
		case storage.ReleaseReasonExpiredSubmitted:
			expiredSubmitted = n
		}
	}
	return expired, expiredSubmitted, rows.Err()
}

// reservationStatus reports one order's in-flight row. The literals
// must match the status values used by storage.RiskStore; found=false
// means no live row (filled or released).
func reservationStatus(riskPath, orderID string) (status string, found bool, err error) {
	db, err := storage.OpenReadOnly(riskPath)
	if err != nil {
		return "", false, fmt.Errorf("open %s: %w", riskPath, err)
	}
	defer db.Close()
	err = db.QueryRow(`SELECT status FROM in_flight_orders WHERE order_id = ?`, orderID).Scan(&status)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return "", false, nil
	case err != nil:
		return "", false, fmt.Errorf("read in_flight_orders: %w", err)
	}
	return status, true, nil
}

// releaseReason reports the audit reason one order left the book
// with, if it left via a release at all.
func releaseReason(riskPath, orderID string) (reason string, found bool, err error) {
	db, err := storage.OpenReadOnly(riskPath)
	if err != nil {
		return "", false, fmt.Errorf("open %s: %w", riskPath, err)
	}
	defer db.Close()
	err = db.QueryRow(`SELECT reason FROM released_orders WHERE order_id = ?`, orderID).Scan(&reason)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return "", false, nil
	case err != nil:
		return "", false, fmt.Errorf("read released_orders: %w", err)
	}
	return reason, true, nil
}

// readRiskExposure returns what risk's own projection sees for one
// symbol: the settled position plus the per-side totals of the live
// in-flight clips. It mirrors projectedPositionTx exactly (risk_store):
// every live row counts toward its own side — RESERVED and SUBMITTED
// both hold capacity, and opposing sides are never netted. The
// stuck-submitted injection picks its side against exactly this view:
// the settled book alone is always zero in that scenario (execution
// is down, nothing fills), yet the in-flight clips can pin either
// side at the limit.
func readRiskExposure(riskPath, symbol string) (settled, buyIn, sellIn decimal.Decimal, err error) {
	settled, buyIn, sellIn = decimal.Zero, decimal.Zero, decimal.Zero

	db, err := storage.OpenReadOnly(riskPath)
	if err != nil {
		return settled, buyIn, sellIn, fmt.Errorf("open %s: %w", riskPath, err)
	}
	defer db.Close()

	var q string
	switch err := db.QueryRow(`SELECT quantity FROM positions WHERE symbol = ?`, symbol).Scan(&q); {
	case err == nil:
		v, perr := decimal.NewFromString(q)
		if perr != nil {
			return settled, buyIn, sellIn, fmt.Errorf("position %s quantity %q: %w", symbol, q, perr)
		}
		settled = v
	case errors.Is(err, sql.ErrNoRows):
		// No settled position yet — the projection starts from zero.
	default:
		return settled, buyIn, sellIn, fmt.Errorf("read position %s: %w", symbol, err)
	}

	rows, err := db.Query(`SELECT side, quantity FROM in_flight_orders WHERE symbol = ?`, symbol)
	if err != nil {
		return settled, buyIn, sellIn, fmt.Errorf("read in_flight_orders %s: %w", symbol, err)
	}
	defer rows.Close()
	for rows.Next() {
		var side, qty string
		if err := rows.Scan(&side, &qty); err != nil {
			return settled, buyIn, sellIn, fmt.Errorf("scan in-flight: %w", err)
		}
		v, cerr := decimal.NewFromString(qty)
		if cerr != nil {
			return settled, buyIn, sellIn, fmt.Errorf("in-flight %s quantity %q: %w", side, qty, cerr)
		}
		switch side {
		case "BUY":
			buyIn = buyIn.Add(v)
		case "SELL":
			sellIn = sellIn.Add(v)
		}
	}
	if err := rows.Err(); err != nil {
		return settled, buyIn, sellIn, fmt.Errorf("iterate in-flight: %w", err)
	}
	return settled, buyIn, sellIn, nil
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

func preview(ids []string) string {
	const max = 3
	if len(ids) == 0 {
		return "(none)"
	}
	if len(ids) <= max {
		return fmt.Sprintf("%v", ids)
	}
	return fmt.Sprintf("%v ... +%d more", ids[:max], len(ids)-max)
}

func joinAll(items []string, sep string) string {
	out := ""
	for i, it := range items {
		if i > 0 {
			out += sep
		}
		out += it
	}
	return out
}
