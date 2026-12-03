package main

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/google/uuid"
	"github.com/shopspring/decimal"

	"trading-system/constants"
	"trading-system/internal/messaging"
	"trading-system/pkg/events"
)

// serviceNames in canonical start order.
var serviceNames = []string{"market-data", "strategy", "risk", "execution", "position"}

// queuesOwnedBy maps a service to the queues its consumers attach to —
// used for readiness polling and for deciding which service to restart
// when a queue refuses to drain.
var queuesOwnedBy = map[string][]string{
	"market-data": {},
	"strategy":    {constants.QueueStrategyMarketData},
	"risk":        {constants.QueueRiskIntents, constants.QueueRiskOrderLifecycle, constants.QueueExecutionDeadLetters},
	"execution":   {constants.QueueExecutionOrders},
	"position":    {constants.QueuePositionFills},
}

// stateQueues carry events that mutate persistent state; residue there
// after a drain means an event was never processed. The dead-letter
// queue belongs here too: an unconsumed dead-letter is a reservation
// that was never released.
var stateQueues = []string{
	constants.QueueRiskIntents,
	constants.QueueRiskOrderLifecycle,
	constants.QueueExecutionOrders,
	constants.QueuePositionFills,
	constants.QueueExecutionDeadLetters,
}

// harness owns the service processes, logs and broker handle for one run.
type harness struct {
	ctx      context.Context
	cfg      config
	rng      *rand.Rand
	suiteDir string
	scenDir  string
	broker   *messaging.RabbitMQ

	mu   sync.Mutex
	svcs map[string]*svc

	cur     *ScenarioResult // scenario being executed (replay probe appends checks here)
	aborted error           // set when a service exits unexpectedly
}

// svc is one running service binary.
type svc struct {
	cmd      *exec.Cmd
	logPath  string
	exited   chan struct{}
	mu       sync.Mutex
	expected bool // stop/kill was commanded by the harness
	exitErr  error
}

func newHarness(ctx context.Context, cfg config) (*harness, error) {
	// Everything the harness touches is relative to the repo root.
	if _, err := os.Stat(filepath.Join("cmd", "risk")); err != nil {
		return nil, fmt.Errorf("run from the repo root (cannot see cmd/risk): %w", err)
	}

	if _, err := exec.LookPath("go"); err != nil {
		return nil, fmt.Errorf("go not found in PATH: %w", err)
	}

	fmt.Println("==> building all service binaries...")
	build := exec.CommandContext(ctx, "go", "build", "-o", "bin/", "./cmd/...")
	if out, err := build.CombinedOutput(); err != nil {
		return nil, fmt.Errorf("go build failed: %v\n%s", err, out)
	}

	// Stop anything left over from a previous run (same anchored patterns
	// as reset_script.sh so an editor with a source file open survives).
	preClean()

	suiteDir := filepath.Join("chaos-logs", time.Now().Format("20060102-150405"))
	if err := os.MkdirAll(suiteDir, 0o755); err != nil {
		return nil, err
	}

	return &harness{
		ctx:      ctx,
		cfg:      cfg,
		rng:      rand.New(rand.NewSource(cfg.seed)),
		suiteDir: suiteDir,
		svcs:     map[string]*svc{},
	}, nil
}

// shutdown is the suite-level cleanup: kill everything we started.
func (h *harness) shutdown() {
	h.stopAll(2 * time.Second)
	if h.broker != nil {
		h.broker.Close()
	}
}

// ---- scenario lifecycle ----------------------------------------------------

// runScenario executes one scenario end to end and returns its verdict.
func (h *harness) runScenario(sc scenario) ScenarioResult {
	started := time.Now()
	res := ScenarioResult{Name: sc.name, Verdict: Pass, Fills: -1}
	h.cur = &res
	h.aborted = nil
	h.stopAll(2 * time.Second) // belt and braces: nothing should be running

	scenDir := filepath.Join(h.suiteDir, sc.name)
	_ = os.MkdirAll(scenDir, 0o755)
	h.scenDir = scenDir

	defer func() {
		h.stopAll(5 * time.Second)
		if h.broker != nil {
			h.broker.Close()
			h.broker = nil
		}
	}()

	// Virgin state for every scenario. --recreate (delete the queues,
	// not just purge them): queue arguments cannot change on a live
	// queue, so topology changes (the dead-letter arguments) take
	// effect without any manual migration step.
	if err := h.runTool("reset", "./bin/reset", "--recreate"); err != nil {
		res.Verdict = Fail
		res.Checks = append(res.Checks, CheckResult{"reset", Fail, err.Error()})
		return finish(res, started)
	}
	if err := h.runTool("setup", "./bin/setup"); err != nil {
		res.Verdict = Fail
		res.Checks = append(res.Checks, CheckResult{"setup", Fail, err.Error()})
		return finish(res, started)
	}

	broker, err := messaging.NewRabbitMQ()
	if err != nil {
		res.Verdict = Fail
		res.Checks = append(res.Checks, CheckResult{"broker", Fail, "unreachable: " + err.Error()})
		return finish(res, started)
	}
	h.broker = broker

	// The scenario itself (start / soak / fault / recover).
	sc.run(h)
	if h.aborted != nil {
		res.AbortedMsg = h.aborted.Error()
	}

	// Shared epilogue: drain the pipeline, stop everything, verify.
	h.drainAndStop()

	snap, snapErr := readSnapshot(constants.DBPathPosition, constants.DBPathRisk)
	if snapErr != nil {
		res.Checks = append(res.Checks, CheckResult{"snapshot", Fail, snapErr.Error()})
	} else {
		res.Fills = snap.FillsPos
		res.StateRows = snap.PositionRows
	}
	res.Checks = append(res.Checks, runDBChecks(constants.DBPathPosition, constants.DBPathRisk, h.cfg.maxPosition)...)
	res.Checks = append(res.Checks, h.queueChecks()...)

	for _, c := range res.Checks {
		if c.Status == Fail {
			res.Verdict = Fail
			break
		}
	}
	if h.aborted != nil {
		res.Verdict = Fail
	}
	return finish(res, started)
}

func finish(res ScenarioResult, started time.Time) ScenarioResult {
	res.Duration = time.Since(started)
	return res
}

// ---- process management ----------------------------------------------------

// start launches service binaries by name.
func (h *harness) start(names ...string) {
	for _, name := range names {
		h.startOne(name)
	}
}

func (h *harness) startAll() {
	h.start(serviceNames...)
}

func (h *harness) startOne(name string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if s := h.svcs[name]; s != nil && !s.done() {
		return // already running
	}

	logPath := filepath.Join(h.scenDir, name+".log")
	f, err := os.OpenFile(logPath, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		h.abort(fmt.Errorf("open log for %s: %w", name, err))
		return
	}
	fmt.Fprintf(f, "\n==== start %s @ %s ====\n", name, time.Now().Format(time.RFC3339))

	cmd := exec.Command("./bin/" + name)
	cmd.Stdout = f
	cmd.Stderr = f
	if err := cmd.Start(); err != nil {
		f.Close()
		h.abort(fmt.Errorf("start %s: %w", name, err))
		return
	}

	s := &svc{cmd: cmd, logPath: logPath, exited: make(chan struct{})}
	h.svcs[name] = s
	go func() {
		err := cmd.Wait()
		s.mu.Lock()
		s.exitErr = err
		s.mu.Unlock()
		_ = f.Close()
		close(s.exited)
	}()
}

func (s *svc) done() bool {
	select {
	case <-s.exited:
		return true
	default:
		return false
	}
}

// stop sends SIGTERM (graceful for risk/position, immediate for the others)
// and escalates to SIGKILL after grace.
func (h *harness) stop(name string, grace time.Duration) {
	h.mu.Lock()
	s := h.svcs[name]
	h.mu.Unlock()
	if s == nil || s.done() {
		return
	}
	s.mu.Lock()
	s.expected = true
	s.mu.Unlock()
	_ = s.cmd.Process.Signal(syscall.SIGTERM)

	select {
	case <-s.exited:
	case <-time.After(grace):
		_ = s.cmd.Process.Kill()
		<-s.exited
	}
}

func (h *harness) stopAll(grace time.Duration) {
	var wg sync.WaitGroup
	for _, name := range serviceNames {
		wg.Add(1)
		go func(name string) {
			defer wg.Done()
			h.stop(name, grace)
		}(name)
	}
	wg.Wait()
}

// kill9 crashes services immediately (the fault).
func (h *harness) kill9(names ...string) {
	for _, name := range names {
		h.mu.Lock()
		s := h.svcs[name]
		h.mu.Unlock()
		if s == nil || s.done() {
			continue
		}
		s.mu.Lock()
		s.expected = true // the crash is intentional; don't flag as early exit
		s.mu.Unlock()
		_ = s.cmd.Process.Kill()
		<-s.exited
		h.notef("SIGKILL %s", name)
	}
}

// fault kills the named services at a random offset inside the kill window.
func (h *harness) fault(names ...string) {
	delay := time.Duration(h.rng.Int63n(int64(h.cfg.killWindow) + 1))
	h.notef("fault in %s: SIGKILL %s", delay, strings.Join(names, ", "))
	if !h.sleep(delay) {
		return
	}
	h.kill9(names...)
}

// sleep waits for d, respecting cancellation and aborts.
// Returns false when the scenario should stop early.
func (h *harness) sleep(d time.Duration) bool {
	select {
	case <-h.ctx.Done():
		return false
	case <-time.After(d):
	}
	h.checkAlive()
	return h.aborted == nil && h.ctx.Err() == nil
}

// checkAlive flags services that died without being asked to.
func (h *harness) checkAlive() {
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, name := range serviceNames {
		s := h.svcs[name]
		if s == nil || !s.done() {
			continue
		}
		s.mu.Lock()
		expected, exitErr := s.expected, s.exitErr
		s.mu.Unlock()
		if !expected && h.aborted == nil {
			if exitErr != nil {
				h.aborted = fmt.Errorf("%s exited unexpectedly (%v) — see %s\n%s",
					name, exitErr, s.logPath, tailLog(s.logPath, 12))
			} else {
				h.aborted = fmt.Errorf("%s exited unexpectedly — see %s\n%s",
					name, s.logPath, tailLog(s.logPath, 12))
			}
		}
	}
}

// abort records a fatal harness-side problem.
func (h *harness) abort(err error) {
	if h.aborted == nil {
		h.aborted = err
	}
}

// runTool runs one of our own binaries (reset, setup) with output captured.
func (h *harness) runTool(name, bin string, args ...string) error {
	ctx, cancel := context.WithTimeout(h.ctx, 30*time.Second)
	defer cancel()
	out, err := exec.CommandContext(ctx, bin, args...).CombinedOutput()
	logPath := filepath.Join(h.scenDir, name+".log")
	_ = os.WriteFile(logPath, out, 0o644)
	if err != nil {
		tail := strings.ReplaceAll(strings.TrimSpace(tailString(string(out), 8)), "\n", " | ")
		return fmt.Errorf("%s failed: %v — %s (full log: %s)", bin, err, tail, logPath)
	}
	return nil
}

// ---- notes -----------------------------------------------------------------

func (h *harness) note(msg string) { h.notef("%s", msg) }
func (h *harness) notef(f string, a ...any) {
	fmt.Printf("    "+f+"\n", a...)
}

// ---- AMQP helpers ----------------------------------------------------------

// queueDepth asks the broker for a queue's ready-message and consumer counts.
func (h *harness) queueDepth(name string) (ready, consumers int, err error) {
	if h.broker == nil {
		return 0, 0, errors.New("no broker connection")
	}
	ch, err := h.broker.Channel()
	if err != nil {
		return 0, 0, err
	}
	defer ch.Close()
	q, err := ch.QueueDeclarePassive(name, true, false, false, false, nil)
	if err != nil {
		return 0, 0, err
	}
	return q.Messages, q.Consumers, nil
}

// waitReady blocks until every queue owned by the named services has at
// least one consumer attached.
func (h *harness) waitReady(names ...string) bool {
	deadline := time.Now().Add(h.cfg.readyWait)
	for time.Now().Before(deadline) {
		ok := true
		for _, name := range names {
			for _, q := range queuesOwnedBy[name] {
				_, consumers, err := h.queueDepth(q)
				if err != nil || consumers < 1 {
					ok = false
				}
			}
		}
		if ok {
			h.sleep(500 * time.Millisecond) // let consumers finish attaching
			return h.aborted == nil
		}
		if !h.sleepInner(300 * time.Millisecond) {
			return false
		}
	}
	h.abort(fmt.Errorf("services did not attach consumers within %s — is RabbitMQ healthy? see logs in %s", h.cfg.readyWait, h.scenDir))
	return false
}

func (h *harness) waitReadyAll() bool {
	return h.waitReady(serviceNames...)
}

// sleepInner is sleep without the checkAlive pass (used inside polling).
func (h *harness) sleepInner(d time.Duration) bool {
	select {
	case <-h.ctx.Done():
		return false
	case <-time.After(d):
	}
	return true
}

// ---- drain -----------------------------------------------------------------

// drainAndStop empties the pipeline in cascade order and stops services:
//
//  1. stop market-data (the only event source)
//  2. wait until the state queues sit at zero ready messages, stably
//  3. stop the remaining services
//  4. if state queues still have residue, restart just enough consumers
//     to drain it (up to two sweeps) — residue usually means a message was
//     mid-flight at SIGTERM; persistent residue means a stuck/poison loop
func (h *harness) drainAndStop() {
	h.stop("market-data", 3*time.Second)

	stable := 0
	deadline := time.Now().Add(h.cfg.drainWait)
	for time.Now().Before(deadline) && stable < 3 {
		clean := true
		for _, q := range stateQueues {
			if ready, _, err := h.queueDepth(q); err != nil || ready > 0 {
				clean = false
			}
		}
		if clean {
			stable++
		} else {
			stable = 0
		}
		if !h.sleepInner(500 * time.Millisecond) {
			return
		}
	}

	for _, name := range []string{"strategy", "execution", "risk", "position"} {
		h.stop(name, 8*time.Second)
	}
	h.sleepInner(1 * time.Second) // unacked messages return to ready

	// Sweep: restart the owner of any queue with residue, let it drain.
	for sweep := 0; sweep < 2; sweep++ {
		dirty := h.dirtyStateQueues()
		if len(dirty) == 0 {
			return
		}
		h.notef("drain sweep %d: residue in %s — restarting its consumer", sweep+1, strings.Join(dirty, ", "))
		owners := map[string]bool{}
		for _, q := range dirty {
			owners[ownerOf(q)] = true
		}
		for owner := range owners {
			h.startOne(owner)
		}
		h.sleepInner(3 * time.Second)
		for owner := range owners {
			h.stop(owner, 5*time.Second)
		}
		h.sleepInner(500 * time.Millisecond)
	}
}

func (h *harness) dirtyStateQueues() []string {
	var dirty []string
	for _, q := range stateQueues {
		if ready, _, err := h.queueDepth(q); err == nil && ready > 0 {
			dirty = append(dirty, q)
		}
	}
	return dirty
}

func ownerOf(queue string) string {
	for svc, queues := range queuesOwnedBy {
		for _, q := range queues {
			if q == queue {
				return svc
			}
		}
	}
	return "risk" // unreachable for known queues
}

// queueChecks verifies I5 after everything is stopped.
func (h *harness) queueChecks() []CheckResult {
	var out []CheckResult
	for _, q := range stateQueues {
		ready, _, err := h.queueDepth(q)
		switch {
		case err != nil:
			out = append(out, CheckResult{"queue " + q, Fail, "cannot inspect: " + err.Error()})
		case ready > 0:
			out = append(out, CheckResult{"queue " + q, Fail, fmt.Sprintf("%d message(s) stranded — never processed and no consumer running", ready)})
		default:
			out = append(out, CheckResult{"queue " + q, Pass, "empty"})
		}
	}
	// Ticks are ephemeral market data, not state: residue is worth noting
	// but not a correctness failure.
	if ready, _, err := h.queueDepth(constants.QueueStrategyMarketData); err == nil && ready > 0 {
		out = append(out, CheckResult{"queue strategy.market-data", Info,
			fmt.Sprintf("%d tick(s) left mid-flight at shutdown — ephemeral, not state", ready)})
	}
	return out
}

// ---- replay probe ----------------------------------------------------------

// quiesce stops the pipeline's only event source (market-data) and waits
// until nothing moves: every state queue at zero ready messages and two
// consecutive database snapshots identical. Once it returns, any change to
// the databases is attributable to the harness itself — the precondition
// the replay probe needs to interpret its before/after diff.
func (h *harness) quiesce() bool {
	h.stop("market-data", 3*time.Second)

	deadline := time.Now().Add(h.cfg.drainWait)
	var lastSummary string
	stable := 0
	for time.Now().Before(deadline) {
		queuesClean := true
		for _, q := range stateQueues {
			if ready, _, err := h.queueDepth(q); err != nil || ready > 0 {
				queuesClean = false
				break
			}
		}
		if queuesClean {
			if snap, err := readSnapshot(constants.DBPathPosition, constants.DBPathRisk); err == nil {
				if snap.Summary() == lastSummary {
					stable++
				} else {
					lastSummary, stable = snap.Summary(), 0
				}
			}
		} else {
			stable, lastSummary = 0, ""
		}
		if stable >= 2 {
			h.notef("replay probe: pipeline quiet — market-data stopped, queues empty, databases stable")
			return true
		}
		if !h.sleepInner(500 * time.Millisecond) {
			return false
		}
	}
	h.notef("replay probe: pipeline never fully quieted within %s — measuring anyway; leaked traffic will be named in the check", h.cfg.drainWait)
	return true
}

// replayProbe publishes a fill, waits for both services to apply it, then
// republishes the identical envelope and verifies nothing changes.
//
// The probe runs on a quiesced pipeline. With all five services trading at
// several fills per second (one stream per symbol), a live pipeline mints
// new fills inside any measurement window, and every new fill grows both
// inboxes by one — the exact signature this probe treats as "applied
// again". Quiescing first makes any change during the window attributable
// to the redelivery alone.
//
// The probe trades against the book: it seeds the side that REDUCES the
// current BTCUSDT settled position (BUY when short, SELL otherwise). With
// a two-sided strategy the book may be short when the probe runs, and a
// hardcoded SELL could push it past the -limit — the probe must never
// itself breach the invariant it helps verify.
func (h *harness) replayProbe() {
	if !h.quiesce() {
		return
	}

	side := "SELL"
	if snap, err := readSnapshot(constants.DBPathPosition, constants.DBPathRisk); err == nil {
		if q, ok := snap.riskQty["BTCUSDT"]; ok && q.IsNegative() {
			side = "BUY"
		}
	}

	execID := fmt.Sprintf("chaos-replay-%d", h.rng.Int63())
	fill := events.OrderFilled{
		OrderID:     "chaos-replay-order",
		ExecutionID: execID,
		Symbol:      "BTCUSDT",
		Side:        side,
		Quantity:    decimal.RequireFromString("0.01"),
		Price:       decimal.RequireFromString("65000"),
		Time:        time.Now().UnixMilli(),
	}
	body, err := events.Wrap(events.EventTypeOrderFilled, "chaos-replay", fill)
	if err != nil {
		h.abort(err)
		return
	}

	publish := func() error {
		ch, err := h.broker.Channel()
		if err != nil {
			return err
		}
		defer ch.Close()
		return h.broker.Publish(ch, constants.ExchangeFills, constants.RoutingKeyOrderFilled, body)
	}

	if err := publish(); err != nil {
		h.abort(fmt.Errorf("replay probe publish: %w", err))
		return
	}

	// Wait until both inboxes know the probe fill.
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		pIn, rIn := inboxHas(constants.DBPathPosition, execID), inboxHas(constants.DBPathRisk, execID)
		if pIn && rIn {
			break
		}
		if !h.sleepInner(300 * time.Millisecond) {
			return
		}
	}
	if !(inboxHas(constants.DBPathPosition, execID) && inboxHas(constants.DBPathRisk, execID)) {
		// FAIL, not just a note: a consumer that stopped applying would
		// otherwise make the probe pass vacuously ("nothing changed"
		// because nothing was ever processed).
		h.notef("replay probe: fill %s was never applied by both services", execID)
		h.cur.Checks = append(h.cur.Checks, CheckResult{"replay idempotency", Fail,
			fmt.Sprintf("probe fill %s never reached both inboxes within 10s on a quiesced pipeline — consumers not applying fills, replay unverifiable", execID)})
		return
	}

	before, err := readSnapshot(constants.DBPathPosition, constants.DBPathRisk)
	if err != nil {
		h.abort(err)
		return
	}
	beforePos, errPos := loadFillIDs(constants.DBPathPosition)
	beforeRisk, errRisk := loadFillIDs(constants.DBPathRisk)
	if errPos != nil || errRisk != nil {
		h.abort(fmt.Errorf("replay probe before-ids: %v / %v", errPos, errRisk))
		return
	}

	// The actual attack: byte-identical redelivery of an applied fill.
	if err := publish(); err != nil {
		h.abort(fmt.Errorf("replay probe republish: %w", err))
		return
	}
	h.notef("replay probe: republished fill %s (duplicate delivery)", execID)
	h.sleepInner(3 * time.Second)

	after, err := readSnapshot(constants.DBPathPosition, constants.DBPathRisk)
	if err != nil {
		h.abort(err)
		return
	}

	switch {
	case after.FillsPos != before.FillsPos || after.FillsRisk != before.FillsRisk:
		// A duplicate cannot add an inbox row (execution_id is the primary
		// key), so any growth is NEW fills. Name them: leaked live traffic
		// is a quiesce failure, not a replay failure — the distinction the
		// old message could not make.
		afterPos, _ := loadFillIDs(constants.DBPathPosition)
		afterRisk, _ := loadFillIDs(constants.DBPathRisk)
		leakedPos, leakedRisk := setDiff(afterPos, beforePos), setDiff(afterRisk, beforeRisk)
		detail := fmt.Sprintf("inboxes grew %d/%d -> %d/%d",
			before.FillsPos, before.FillsRisk, after.FillsPos, after.FillsRisk)
		if len(leakedPos) > 0 || len(leakedRisk) > 0 {
			detail += fmt.Sprintf(" — growth is NEW execution ids (position: %s, risk: %s): live traffic leaked into the window (quiesce failed); the duplicate itself was not re-applied",
				preview(leakedPos), preview(leakedRisk))
		} else {
			detail += " with no new execution ids — the redelivered fill was applied again"
		}
		h.notef("replay probe FAIL: inbox counts changed %d/%d -> %d/%d",
			before.FillsPos, before.FillsRisk, after.FillsPos, after.FillsRisk)
		h.cur.Checks = append(h.cur.Checks, CheckResult{"replay idempotency", Fail, detail})
	case after.Summary() != before.Summary():
		h.notef("replay probe FAIL: positions changed on duplicate delivery")
		h.cur.Checks = append(h.cur.Checks, CheckResult{"replay idempotency", Fail,
			fmt.Sprintf("positions changed on a duplicate fill: %s -> %s", before.Summary(), after.Summary())})
	default:
		h.cur.Checks = append(h.cur.Checks, CheckResult{"replay idempotency", Pass,
			fmt.Sprintf("duplicate fill %s ignored by both services (inboxes still %d/%d)",
				execID, after.FillsPos, after.FillsRisk)})
	}
}

// injectSubmittedNeverFill deterministically stages the crash window
// the stuck-submitted scenario pins: one real intent through the
// real risk pipeline (approve, reserve, publish OrderCreated with
// the real TTL), then the harness stands in for an execution that
// confirmed its OrderSubmitted and died before the fill — it
// publishes exactly that OrderSubmitted and nothing else. The real
// OrderCreated copy sits unconsumed in execution.orders (execution
// is down in that scenario), so its TTL expires it on the broker
// exactly as an unacked crash requeue would.
//
// The deterministic OrderID/ExecutionID derivations match risk's
// and execution's own (uuid.NewSHA1 over the stable namespaces), so
// the rows and the audit trail name the same order the real
// pipeline would have.
//
// The injected side is picked from the live exposure risk itself will
// project — settled plus per-side in-flight (pickStuckSide) — not
// from the settled book alone: execution is down in this scenario,
// so nothing ever settles, and a long soak's strategy traffic can
// pin one side at the limit; a settled-only pick would be rejected
// outright and the scenario would die waiting for RESERVED.
// maxStuckInjections bounds how many rejected intents the injection
// tolerates before failing the scenario. The side is picked from live
// exposure with the wider margin, so a rejection needs same-side
// strategy traffic to land inside the read-to-reserve window — three
// in a row means the book is being re-pinned faster than it drains,
// which is loud-worthy, not retry-worthy.
const maxStuckInjections = 3

// pickStuckSide picks the side risk would still approve one more clip
// for, mirroring ApproveAndReserve's directional bound exactly: the
// candidate projects settled + same-side in-flight + clip against
// ±maxPosition, breached only strictly, so a projection exactly at
// the limit still fits (with zero margin). Among fitting sides it
// takes the wider margin — the side concurrent strategy traffic
// cannot wedge shut between this read and risk's evaluation; ties (a
// fresh book is always one) go to SELL, exactly what the settled-only
// pick chose there. ok=false: neither side fits — the book is pinned
// on both sides and only dead-letter releases can open one.
func pickStuckSide(settled, buyIn, sellIn, clip, maxPosition decimal.Decimal) (string, bool) {
	sellProjected := settled.Sub(sellIn).Sub(clip)
	buyProjected := settled.Add(buyIn).Add(clip)
	sellOK := !sellProjected.LessThan(maxPosition.Neg())
	buyOK := !buyProjected.GreaterThan(maxPosition)
	switch {
	case sellOK && !buyOK:
		return "SELL", true
	case buyOK && !sellOK:
		return "BUY", true
	case !sellOK && !buyOK:
		return "", false
	}
	if maxPosition.Sub(buyProjected).GreaterThan(sellProjected.Add(maxPosition)) {
		return "BUY", true
	}
	return "SELL", true
}

func (h *harness) injectSubmittedNeverFill() (string, bool) {
	publish := func(routingKey string, body []byte) error {
		ch, err := h.broker.Channel()
		if err != nil {
			return err
		}
		defer ch.Close()
		return h.broker.Publish(ch, constants.ExchangeOrders, routingKey, body)
	}

	// A book pinned on BOTH sides (a selloff's BUY clips still live
	// when a rally pins the SELL side) rejects any side. Pinned rows
	// retire when their OrderCreated's TTL lapses — every strategy row
	// is RESERVED here (execution is down, nothing ever submits), and
	// its release is immediate once the dead-letter's barrier
	// round-trips — so the pin always drains; bound the wait with the
	// deferred-release machinery's own budget and fail loudly if a
	// pathological market keeps both sides pinned anyway.
	drainBudget := time.Duration(constants.OrderCreatedTTLMillis)*time.Millisecond +
		time.Duration(constants.SubmittedReleaseGraceMillis)*time.Millisecond +
		4*time.Duration(constants.DeferredReleaseScanMillis)*time.Millisecond +
		2*time.Second
	drainDeadline := time.Now().Add(drainBudget)

	// The real pipeline must reserve it. A rejection is legitimate
	// risk behavior under a pinned book, not a pipeline bug: risk
	// writes nothing when it rejects (ApproveAndReserve returns before
	// any insert), so the injection is retried with a fresh intent
	// instead of failing the scenario — loudly, after
	// maxStuckInjections tries.
	var orderID, side string
	injections := 0
	inDrain := false
	for {
		settled, buyIn, sellIn, err := readRiskExposure(constants.DBPathRisk, "BTCUSDT")
		if err != nil {
			h.abort(fmt.Errorf("stuck-submitted exposure read: %w", err))
			return "", false
		}
		pick, ok := pickStuckSide(settled, buyIn, sellIn, decimal.RequireFromString("0.01"), h.cfg.maxPosition)
		if !ok {
			if !inDrain {
				h.notef("stuck-submitted: BTCUSDT book pinned on both sides (settled %s, BUY %s, SELL %s in flight) — waiting for dead-letter releases to open a side",
					settled, buyIn, sellIn)
				inDrain = true
			}
			if time.Now().After(drainDeadline) {
				h.abort(fmt.Errorf("stuck-submitted: BTCUSDT book still pinned on both sides after %s (settled %s, BUY %s, SELL %s in flight) — dead-letter releases did not drain the limit",
					drainBudget, settled, buyIn, sellIn))
				return "", false
			}
			if !h.sleepInner(time.Duration(constants.DeferredReleaseScanMillis) * time.Millisecond) {
				return "", false
			}
			continue
		}
		inDrain = false
		side = pick
		h.notef("stuck-submitted: BTCUSDT exposure settled %s, BUY %s, SELL %s in flight — injecting %s 0.01",
			settled, buyIn, sellIn, side)

		intentID := fmt.Sprintf("chaos-stuck-%d", h.rng.Int63())
		orderID = uuid.NewSHA1(uuid.NameSpaceURL, []byte("order:"+intentID)).String()
		intent := events.OrderIntent{
			ID:       intentID,
			SignalID: "chaos-stuck-submitted",
			Symbol:   "BTCUSDT",
			Side:     side,
			Quantity: decimal.RequireFromString("0.01"),
			Price:    decimal.RequireFromString("65000"),
			Time:     time.Now().UnixMilli(),
		}
		body, err := events.Wrap(events.EventTypeOrderIntent, "chaos-stuck", intent)
		if err != nil {
			h.abort(err)
			return "", false
		}
		if err := publish(constants.RoutingKeyOrderIntent+intent.Symbol, body); err != nil {
			h.abort(fmt.Errorf("stuck-submitted intent publish: %w", err))
			return "", false
		}

		found, status := h.pollOrderStatus(orderID, "RESERVED")
		if h.aborted != nil || h.ctx.Err() != nil {
			return "", false
		}
		if found && status == "RESERVED" {
			break
		}
		if found {
			h.abort(fmt.Errorf("stuck-submitted: order %s is %s, never RESERVED — the real pipeline mis-processed the injected intent",
				orderID, status))
			return "", false
		}
		injections++
		if injections >= maxStuckInjections {
			h.abort(fmt.Errorf("stuck-submitted: %d intents rejected or unconsumed — the BTCUSDT book never opened a slot (settled %s, BUY %s, SELL %s in flight at the last read); see risk.log in the scenario dir",
				injections, settled, buyIn, sellIn))
			return "", false
		}
		h.notef("stuck-submitted: order %s (%s 0.01) rejected — book at the limit; re-reading exposure and retrying with a fresh intent",
			orderID, side)
	}

	// The crashed execution's confirmed OrderSubmitted — same bytes
	// execution publishes, same deterministic ExecutionID — and
	// nothing else: no fill exists.
	submitted := events.OrderSubmitted{
		OrderID:     orderID,
		ExecutionID: uuid.NewSHA1(uuid.NameSpaceURL, []byte("execution:"+orderID)).String(),
		Symbol:      "BTCUSDT",
		Time:        time.Now().UnixMilli(),
	}
	sbody, err := events.Wrap(events.EventTypeOrderSubmitted, "chaos-stuck", submitted)
	if err != nil {
		h.abort(err)
		return "", false
	}
	if err := publish(constants.RoutingKeyOrderSubmitted+submitted.Symbol, sbody); err != nil {
		h.abort(fmt.Errorf("stuck-submitted OrderSubmitted publish: %w", err))
		return "", false
	}

	// Deterministic by construction from here: the harness published
	// the OrderSubmitted itself, so the lifecycle worker must mark the
	// row — a miss really is a pipeline bug, loudly named.
	if !h.waitOrderStatus(orderID, "SUBMITTED") {
		return "", false
	}
	h.notef("stuck-submitted: order %s (%s 0.01) is SUBMITTED with no fill in flight", orderID, side)
	return orderID, true
}

// pollOrderStatus polls the risk db until the order's in-flight row
// shows the wanted status or 10s pass, returning the last observed
// row state. It does not abort on a timeout: found=false with no row
// at all is exactly risk's DecisionRejected (ApproveAndReserve returns
// before any insert), which the stuck-submitted injection retries
// with a fresh intent. DB errors still abort — the harness cannot
// proceed blind.
func (h *harness) pollOrderStatus(orderID, want string) (found bool, status string) {
	deadline := time.Now().Add(10 * time.Second)
	for {
		st, fd, err := reservationStatus(constants.DBPathRisk, orderID)
		if err != nil {
			h.abort(fmt.Errorf("stuck-submitted status poll for %s: %w", orderID, err))
			return false, ""
		}
		status, found = st, fd
		if found && status == want {
			return true, status
		}
		if time.Now().After(deadline) {
			return found, status
		}
		if !h.sleepInner(300 * time.Millisecond) {
			return false, ""
		}
	}
}

// waitOrderStatus polls the risk db until the order's in-flight
// row shows the wanted status, failing the scenario loudly if
// the real pipeline does not deliver it within 10s.
func (h *harness) waitOrderStatus(orderID, want string) bool {
	found, status := h.pollOrderStatus(orderID, want)
	if h.aborted != nil || h.ctx.Err() != nil {
		return false
	}
	if found && status == want {
		return true
	}
	h.abort(fmt.Errorf("stuck-submitted: order %s never became %s within 10s (found=%v status=%q) — the real pipeline did not process the injected event",
		orderID, want, found, status))
	return false
}

// ---- misc ------------------------------------------------------------------

// preClean kills leftover service processes from earlier runs. Patterns are
// anchored so an editor that has cmd/risk/main.go open is not killed.
func preClean() {
	for _, svc := range serviceNames {
		_ = exec.Command("pkill", "-f", "bin/"+svc+"$").Run()
		_ = exec.Command("pkill", "-f", "go run ./cmd/"+svc+"$").Run()
	}
	time.Sleep(500 * time.Millisecond)
}

// tailLog returns the last n lines of a file (for failure reports).
func tailLog(path string, n int) string {
	f, err := os.Open(path)
	if err != nil {
		return ""
	}
	defer f.Close()
	var lines []string
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 64*1024), 1024*1024)
	for sc.Scan() {
		lines = append(lines, sc.Text())
	}
	if len(lines) > n {
		lines = lines[len(lines)-n:]
	}
	return "  " + strings.Join(lines, "\n  ")
}

func tailString(s string, n int) string {
	lines := strings.Split(strings.TrimRight(s, "\n"), "\n")
	if len(lines) > n {
		lines = lines[len(lines)-n:]
	}
	return strings.Join(lines, "\n")
}
