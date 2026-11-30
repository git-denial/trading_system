// Command chaos is a fault-injection harness for the trading system.
//
// It runs the real service binaries against the real broker and database
// files, injects failures (SIGKILL mid-stream, delayed starts, duplicate
// deliveries), then verifies the invariants the SQLite migration promised:
//
//	I1  both services saw exactly the same fills (transactional inboxes)
//	I2  both services computed the same net positions per symbol
//	I3  settled positions never breach the position limit
//	I4  no reservation is left RESERVED or SUBMITTED after the dust
//	    settles — a submitted order must fill once execution is back
//	I5  no state-bearing queue is left with stranded messages
//
// Scenarios (see -list):
//
//	baseline        clean run — validates the harness itself
//	late-start      risk+position start late (the first-run compile stagger)
//	crash-risk      SIGKILL risk mid-stream, restart
//	crash-position  SIGKILL position mid-stream, restart
//	crash-execution SIGKILL execution mid-stream, restart
//	crash-all       SIGKILL everything at once, restart all
//	replay          re-publish an already-applied fill; must be ignored
//	long-outage     execution down past the OrderCreated TTL: expired
//	                orders dead-letter and release reservations
//
// Each scenario starts from a virgin state (runs ./bin/reset --recreate), captures
// service logs under chaos-logs/, and ends with a drain-and-check phase.
// Exit code 0 = every scenario passed.
//
// Usage:
//
//	go run ./cmd/chaos                  # default suite
//	go run ./cmd/chaos -quick           # short timings, same faults
//	go run ./cmd/chaos -scenarios crash-risk,replay
//	go run ./cmd/chaos -list
//
// Requires: RabbitMQ reachable, go in PATH, run from the repo root.
// Linux/macOS (SIGKILL/SIGTERM semantics).
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"text/tabwriter"
	"time"

	"github.com/shopspring/decimal"

	"trading-system/constants"
)

// Status of a single check or a whole scenario.
type Status string

const (
	Pass Status = "PASS"
	Fail Status = "FAIL"
	Info Status = "INFO"
	Skip Status = "SKIP"
)

// CheckResult is one invariant verdict.
type CheckResult struct {
	Name   string
	Status Status
	Detail string
}

// ScenarioResult aggregates one scenario run.
type ScenarioResult struct {
	Name       string
	Verdict    Status
	Duration   time.Duration
	Fills      int      // fills (position.db inbox) at the end of the scenario
	AbortedMsg string   // non-empty when a service died unexpectedly
	StateRows  []string // final ledger rows (evidence)
	Checks     []CheckResult
}

// config holds all timing knobs so -quick can shrink them together.
type config struct {
	scenarios   []string
	seed        int64
	quick       bool
	soak        time.Duration // clean trading before the fault
	killWindow  time.Duration // fault lands at soak + rand(0..killWindow)
	downtime    time.Duration // victim stays down before restart
	recovery    time.Duration // trading after the victim restarts
	lateDelay   time.Duration // late-start: how late risk+position are
	readyWait   time.Duration // max wait for consumers to attach
	drainWait   time.Duration // max wait for queues to empty during drain
	maxPosition decimal.Decimal
}

func main() {
	cfg := config{}
	var list, allScenarios bool
	var scenarioFlag string

	flag.StringVar(&scenarioFlag, "scenarios", "default", "comma-separated scenarios, or 'default', or 'all'")
	flag.Int64Var(&cfg.seed, "seed", 0, "RNG seed for fault timing (0 = derive from clock; printed so failures reproduce)")
	flag.BoolVar(&cfg.quick, "quick", false, "short timings, same faults (whole suite in ~2 min)")
	flag.BoolVar(&list, "list", false, "list scenarios and exit")
	flag.BoolVar(&allScenarios, "all", false, "include every scenario (adds none today; reserved for long-running races)")
	flag.DurationVar(&cfg.soak, "soak", 10*time.Second, "clean trading time before the fault")
	flag.DurationVar(&cfg.killWindow, "kill-window", 5*time.Second, "fault lands at soak + rand(0..kill-window)")
	flag.DurationVar(&cfg.downtime, "downtime", 8*time.Second, "how long the victim stays dead")
	flag.DurationVar(&cfg.recovery, "recovery", 12*time.Second, "trading time after the victim restarts")
	flag.DurationVar(&cfg.lateDelay, "late-delay", 15*time.Second, "late-start: delay before risk+position boot")
	flag.Parse()

	scenarios := scenarioTable()

	if list {
		fmt.Println("scenarios:")
		for _, sc := range scenarios {
			fmt.Printf("  %-16s %s\n", sc.name, sc.desc)
		}
		return
	}

	if cfg.quick {
		cfg.soak, cfg.killWindow = 4*time.Second, 2*time.Second
		cfg.downtime, cfg.recovery = 3*time.Second, 6*time.Second
		cfg.lateDelay = 6 * time.Second
	}
	cfg.readyWait = 20 * time.Second
	cfg.drainWait = 20 * time.Second
	cfg.maxPosition = decimal.RequireFromString(constants.MaxPositionQuantity)

	// Which scenarios to run.
	byName := map[string]scenario{}
	for _, sc := range scenarios {
		byName[sc.name] = sc
	}
	var selected []scenario
	switch scenarioFlag {
	case "default":
		selected = scenarios
	case "all":
		selected = scenarios
	default:
		for _, name := range splitAndTrim(scenarioFlag) {
			sc, ok := byName[name]
			if !ok {
				fmt.Fprintf(os.Stderr, "chaos: unknown scenario %q (see -list)\n", name)
				os.Exit(2)
			}
			selected = append(selected, sc)
		}
	}
	if len(selected) == 0 {
		fmt.Fprintln(os.Stderr, "chaos: no scenarios selected")
		os.Exit(2)
	}

	if cfg.seed == 0 {
		cfg.seed = time.Now().UnixNano()
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	h, err := newHarness(ctx, cfg)
	if err != nil {
		fmt.Fprintf(os.Stderr, "chaos: %v\n", err)
		os.Exit(1)
	}
	defer h.shutdown()

	fmt.Printf("chaos harness — %d scenario(s), seed=%d\n", len(selected), cfg.seed)
	fmt.Printf("logs: %s\n\n", h.suiteDir)

	var results []ScenarioResult
	for i, sc := range selected {
		if ctx.Err() != nil {
			break
		}
		fmt.Printf("━━━ [%d/%d] %s ━━━ %s\n", i+1, len(selected), sc.name, sc.desc)
		res := h.runScenario(sc)
		results = append(results, res)
		printResult(res)
	}

	printSummary(results)
	if anyFailed(results) || ctx.Err() != nil {
		os.Exit(1)
	}
}

func splitAndTrim(s string) []string {
	var out []string
	start := 0
	for i := 0; i <= len(s); i++ {
		if i == len(s) || s[i] == ',' {
			part := trimSpace(s[start:i])
			if part != "" {
				out = append(out, part)
			}
			start = i + 1
		}
	}
	return out
}

func trimSpace(s string) string {
	for len(s) > 0 && (s[0] == ' ' || s[0] == '\t') {
		s = s[1:]
	}
	for len(s) > 0 && (s[len(s)-1] == ' ' || s[len(s)-1] == '\t') {
		s = s[:len(s)-1]
	}
	return s
}

// scenario is one fault-injection story.
type scenario struct {
	name string
	desc string
	run  func(*harness)
}

func scenarioTable() []scenario {
	return []scenario{
		{"baseline", "clean run, no faults — validates the harness and the happy path", scBaseline},
		{"late-start", "risk+position boot late while the others already publish (the compile-stagger regression test)", scLateStart},
		{"crash-risk", "SIGKILL the risk engine mid-stream, restart it", scCrashRisk},
		{"crash-position", "SIGKILL the position tracker mid-stream, restart it", scCrashPosition},
		{"crash-execution", "SIGKILL the execution engine mid-stream, restart it", scCrashExecution},
		{"crash-all", "SIGKILL all five services at once, restart all", scCrashAll},
		{"replay", "re-publish an already-applied fill; the inbox must ignore it", scReplay},
		{"long-outage", "execution down longer than the OrderCreated TTL — expired orders dead-letter and release reservations; the limit must hold on recovery", scLongOutage},
	}
}

// ---- scenarios ------------------------------------------------------------

func scBaseline(h *harness) {
	h.startAll()
	if !h.waitReadyAll() {
		return
	}
	h.note("no fault injected")
	h.sleep(h.cfg.soak)
}

func scLateStart(h *harness) {
	// The original bug: market-data/strategy/execution are up and publishing
	// while risk+position are still "compiling". Durable queues must absorb
	// the backlog and the late consumers must converge on consistent state.
	h.start("market-data", "strategy", "execution")
	if !h.waitReady("market-data", "strategy", "execution") {
		return
	}
	h.notef("risk+position delayed by %s (simulating the cold-compile stagger)", h.cfg.lateDelay)
	if !h.sleep(h.cfg.lateDelay) {
		return
	}
	h.start("risk", "position")
	if !h.waitReadyAll() {
		return
	}
	h.sleep(h.cfg.soak)
}

func scCrashRisk(h *harness) {
	h.startAll()
	if !h.waitReadyAll() {
		return
	}
	if !h.sleep(h.cfg.soak) {
		return
	}
	h.fault("risk")
	h.sleep(h.cfg.downtime)
	h.start("risk")
	if !h.waitReadyAll() {
		return
	}
	h.sleep(h.cfg.recovery)
}

func scCrashPosition(h *harness) {
	h.startAll()
	if !h.waitReadyAll() {
		return
	}
	if !h.sleep(h.cfg.soak) {
		return
	}
	h.fault("position")
	h.sleep(h.cfg.downtime)
	h.start("position")
	if !h.waitReadyAll() {
		return
	}
	h.sleep(h.cfg.recovery)
}

func scCrashExecution(h *harness) {
	h.startAll()
	if !h.waitReadyAll() {
		return
	}
	if !h.sleep(h.cfg.soak) {
		return
	}
	h.fault("execution")
	h.sleep(h.cfg.downtime)
	h.start("execution")
	if !h.waitReadyAll() {
		return
	}
	h.sleep(h.cfg.recovery)
	h.note("an order killed between submit and fill is not lost: it was never Acked, so the broker requeues it and execution refills it after the restart (same deterministic execution id) — SUBMITTED residue at the final check is a lost fill, not an expectation")
}

func scCrashAll(h *harness) {
	h.startAll()
	if !h.waitReadyAll() {
		return
	}
	if !h.sleep(h.cfg.soak) {
		return
	}
	h.fault("market-data", "strategy", "risk", "execution", "position")
	h.sleep(h.cfg.downtime)
	h.startAll()
	if !h.waitReadyAll() {
		return
	}
	h.sleep(h.cfg.recovery)
	h.note("orders killed mid-flight are requeued (never Acked) and fill once execution restarts — nothing is expected to be lost; SUBMITTED residue at the final check is a lost fill, not an expectation")
}

func scReplay(h *harness) {
	h.startAll()
	if !h.waitReadyAll() {
		return
	}
	if !h.sleep(h.cfg.soak) {
		return
	}
	h.replayProbe()
}

// scLongOutage pins the outage-minting bug (reproduced in Task 13:
// settled 0.18, four 0.01 approvals across two reap cycles, recovery
// settled 0.22 vs the 0.2 limit). Execution stays down LONGER than the
// OrderCreated TTL, so queued orders expire and the broker dead-letters
// them while risk is still up; each dead-letter releases exactly its
// own reservation — capacity re-opens only for orders that are
// provably dead. On recovery the surviving orders fill; the settled
// book must still respect the limit (I3) and no reservation may
// remain (I4). The pre-TTL build (age-based reaper) FAILED this
// scenario: every 30s reap cycle minted a fresh limit's worth of
// approvals, and recovery settled past the limit.
func scLongOutage(h *harness) {
	h.startAll()
	if !h.waitReadyAll() {
		return
	}
	if !h.sleep(h.cfg.soak) {
		return
	}
	h.fault("execution")

	// The outage must outlive the TTL; -quick cannot shrink it (the
	// expiry is physics, not a timing knob). The 20s margin lets the
	// backlog from early in the outage expire and dead-letter before
	// execution returns.
	outage := time.Duration(constants.OrderCreatedTTLMillis)*time.Millisecond + 20*time.Second
	h.notef("execution outage %s (OrderCreated TTL %s): queued orders expire and dead-letter while risk keeps approving",
		outage, time.Duration(constants.OrderCreatedTTLMillis)*time.Millisecond)
	h.sleep(outage)

	h.start("execution")
	if !h.waitReadyAll() {
		return
	}
	h.sleep(h.cfg.recovery)
	h.note("orders whose TTL lapsed during the outage were dead-lettered and their reservations released; the orders still live when execution returned filled normally")

	// Vacuous-pass guard: the scenario only proves something if
	// dead-letters actually happened.
	if n, err := releasedCount(constants.DBPathRisk); err == nil {
		if n == 0 {
			h.cur.Checks = append(h.cur.Checks, CheckResult{"ttl dead-letters", Fail,
				"no reservation was released via dead-letter — nothing expired during the outage (strategy quiet or TTL not enforced); the scenario verified nothing"})
		} else {
			h.cur.Checks = append(h.cur.Checks, CheckResult{"ttl dead-letters", Pass,
				fmt.Sprintf("%d expired order(s) dead-lettered and released during the outage", n)})
		}
	}
}

// ---- reporting ------------------------------------------------------------

func printResult(res ScenarioResult) {
	if res.AbortedMsg != "" {
		fmt.Printf("    ABORTED: %s\n", res.AbortedMsg)
	}
	for _, row := range res.StateRows {
		fmt.Printf("    state: %s\n", row)
	}
	if res.Fills >= 0 {
		fmt.Printf("    fills applied: %d\n", res.Fills)
	}
	for _, c := range res.Checks {
		mark := string(c.Status)
		fmt.Printf("    %-4s %-22s %s\n", mark, c.Name, c.Detail)
	}
	fmt.Printf("    VERDICT: %s (%.1fs)\n\n", res.Verdict, res.Duration.Seconds())
}

func printSummary(results []ScenarioResult) {
	fmt.Println("━━━ summary ━━━")
	w := tabwriter.NewWriter(os.Stdout, 2, 4, 2, ' ', 0)
	fmt.Fprintln(w, "  scenario\tverdict\tfills\tfailed checks")
	for _, r := range results {
		failed := 0
		for _, c := range r.Checks {
			if c.Status == Fail {
				failed++
			}
		}
		fmt.Fprintf(w, "  %s\t%s\t%d\t%d\n", r.Name, r.Verdict, r.Fills, failed)
	}
	w.Flush()
	fmt.Println()
}

func anyFailed(results []ScenarioResult) bool {
	for _, r := range results {
		if r.Verdict == Fail {
			return true
		}
	}
	return false
}
