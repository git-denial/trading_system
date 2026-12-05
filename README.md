# Trading System

An event-driven, fault-tolerant trading pipeline proof of concept written in Go, using **RabbitMQ** for durable messaging and **per-service SQLite (WAL mode)** for crash-safe transactional state.

## Architecture

```text
market-data ──(tick.#)──▶ [market] ──▶ strategy.market-data ──▶ strategy
                                                                   │
                                                           (order.intent.#)
                                                                   ▼
position ◀── position.fills ◀── [fills] ◀──(order.filled)── execution ◀── execution.orders ◀── [orders] ◀── risk
    │                              │                                                              ▲
    │                              └──────────────────▶ risk.orders ◀──(order.submitted.#)────────┘
    ▼                                                       │
(position.updated.#)                                        ▼
 [positions]                                              risk (lifecycle + settlement)
```

## Core Services (`cmd/`)

| Service | Binary | Role | State |
|:---|:---|:---|:---|
| **`cmd/market-data`** | `bin/market-data` | Deterministic, seedable multi-symbol simulator (`BTCUSDT`, `ETHUSDT`, `SOLUSDT`) with regime switching, gap shocks, and bursts (`pkg/market`). | Stateless |
| **`cmd/strategy`** | `bin/strategy` | Per-symbol rolling mean-reversion engine (`pkg/strategy`) with tick deduplication (`pkg/dedup`). Evaluates purely before recording so requeued ticks never skew the window. | In-memory |
| **`cmd/risk`** | `bin/risk` | Evaluates order intents against static sanity limits and persisted worst-case per-side exposure (`settled + same-side in-flight + candidate`). Uses transactional inbox/outbox and tracks `OrderSubmitted` / `OrderFilled` lifecycle events. | `data/risk.db` |
| **`cmd/execution`** | `bin/execution` | Consumes approved orders (`OrderCreated`), deduplicates `OrderID`, derives deterministic `ExecutionID`, and publishes persistent broker-confirmed `OrderSubmitted` and `OrderFilled` events. | In-memory dedup |
| **`cmd/position`** | `bin/position` | Applies fills atomically via transactional `fills_inbox` + ledger (`pkg/position`) for inventory, cost basis, and realized PnL, then publishes `PositionUpdated` snapshots. | `data/position.db` |

## Monitoring & Tooling (`cmd/`)

| Tool | Purpose |
|:---|:---|
| **`cmd/tui`** | Passive Bubble Tea terminal dashboard: live AMQP event stream, market sparklines, RabbitMQ queue depths/consumers, `position.db` vs. `risk.db` reconciliation status, and risk limit bars. |
| **`cmd/dashboard`** | Live web dashboard (`net/http` + HTMX SSE + Apache ECharts) serving mark-to-market PnL charts, price charts, positions, and in-flight orders on `:8080`. |
| **`cmd/setup`** | Idempotently declares the RabbitMQ exchanges, durable queues, and topic bindings. |
| **`cmd/reset`** | Safely resets state: purges (or `--recreate` deletes) RabbitMQ queues first, then removes `data/*.db` (`-wal`/`-shm`) files. |
| **`cmd/reconcile`** | Opens `data/position.db` and `data/risk.db` read-only (`mode=ro`) and verifies fill coverage and settled position agreement. |
| **`cmd/chaos`** | Automated fault-injection harness (`SIGKILL` mid-stream, delayed startup, duplicate fill replay) verifying invariants `I1`–`I5`. |

## Branches

| Branch | Focus | Key Additions / Differences |
| :--- | :--- | :--- |
| **`main`** | **Core Pipeline + Chaos Harness** | Implements the 5-service trading pipeline (`market-data`, `strategy`, `risk`, `execution`, `position`), RabbitMQ durable topic topology (`setup`, `reset`, `reconcile`), SQLite WAL transactional inbox/outbox, worst-case same-side `projectedPositionTx` + directional limit checks, age-based reservation reaper (`ReapStale`: 30s `RESERVED` / 5m `SUBMITTED`), and the `cmd/chaos` fault-injection suite (`baseline`, `late-start`, `crash-risk`, `crash-position`, `crash-execution`, `crash-all`, `replay`). |
| **`rabbitmqdlqttl`** | **Broker-Enforced TTL + DLQ Reservation Lifecycle** | Removes `ReapStale` and replaces age-based reaping with a 60s per-message TTL on `OrderCreated` + dead-lettering (`dead.letters` → `execution.orders.dead`). Adds monotonic `Attempt` versioning (`DecisionRetired`), a `lifecycle.barrier` quiescence gate on `risk.orders`, durable `deferred_releases` + `released_orders` auditing for stuck `SUBMITTED` rows, graceful between-delivery shutdown in `cmd/execution`, `cmd/reset --recreate` for topology updates, `long-outage` & `stuck-submitted` chaos scenarios, and `verify.sh` / `SHA256SUMS.tree` (pins Go `1.23.4`). |
| **`tui`** | **Bubble Tea Terminal Monitor** | Adds `cmd/tui`, a passive terminal UI built with Bubble Tea and Lip Gloss. Taps all 4 RabbitMQ exchanges via an exclusive auto-delete queue, polls queue depths/consumers, reads `data/position.db` and `data/risk.db` read-only (`mode=ro`) every 500ms, shows `fills_inbox` sync/divergence, market sparklines, risk limit bars, and a scrollable live event stream (`go.mod` adds `bubbletea` and `lipgloss`). |
| **`dashboard`** | **HTMX SSE + Apache ECharts Web UI** | Adds `cmd/dashboard` with zero extra Go module dependencies (all templates and JS/CSS assets embedded via `//go:embed`). Serves a live trading desk at `:8080` using SSE (`/events` for HTMX KPI/table swaps, `/events/charts` for ECharts live price & realized/unrealized PnL curves, and `/healthz`). |

### Combining Features Across Branches

* **`cmd/dashboard`** can be copied directly onto **`main`** or **`rabbitmqdlqttl`** with no dependency or code changes.
* **`cmd/tui`** can be copied directly onto **`main`** or **`rabbitmqdlqttl`**, followed by `go mod tidy` (do not overwrite `rabbitmqdlqttl`'s `go.mod`/`go.sum`, as it pins Go `1.23.4`).
* If merging **`tui`** via Git onto `main` or `rabbitmqdlqttl`, keep the target branch's `internal/storage/risk_store.go` and `risk_store_test.go` (since `tui` branched before `main`'s directional risk-check commit `a3f2aa1`).

## Prerequisites

- Go (version matching `go.mod`)
- RabbitMQ running locally at `amqp://guest:guest@localhost:5672/` (configured in `constants/constants.go`)

## Quick Start

All commands should be run from the repository root. Database paths (`data/position.db` and `data/risk.db`) are relative to the repository root.

### 1. Start the Trading Pipeline

`start_script.sh`:

- Compiles all `./cmd/...` binaries into `./bin/`.
- Provisions the RabbitMQ topology via `./bin/setup`.
- Launches all five core services.

```bash
./start_script.sh
```

Press `Ctrl+C` to stop all services cleanly.

### 2. Launch Monitoring (Optional)

In another terminal, from the repository root:

**Terminal UI (`cmd/tui`)**

```bash
./bin/tui
```

<img width="1085" height="563" alt="Screenshot 2026-12-03 212340" src="https://github.com/user-attachments/assets/5530b3e1-3370-4c96-a99d-74d97f5af8ef" />


Keybindings:

| Key | Action |
|:---|:---|
| `p` | Pause stream log |
| `t` | Toggle market ticks in log |
| `c` | Clear log |
| `j` / `k` or arrow keys | Scroll |
| `g` | Jump to latest |
| `q` | Quit |

**Web Dashboard (`cmd/dashboard`)**

```bash
./bin/dashboard
```
Open [http://localhost:8080](http://localhost:8080).

<img width="1524" height="889" alt="Screenshot 2026-12-04 192721" src="https://github.com/user-attachments/assets/087b8ec7-8d6a-45c5-a356-4978ae3e310e" />


Available flags:

| Flag | Default | Description |
|:---|:---|:---|
| `-addr` | `:8080` | HTTP server address |
| `-pos-db` | `data/position.db` | Position database path |
| `-risk-db` | `data/risk.db` | Risk database path |
| `-max-pos` | `0.2` | Maximum position quantity |

## Operations & Verification

### Reconcile State

Cross-check `data/position.db` and `data/risk.db` in read-only mode while services are running or stopped:

```bash
go run ./cmd/reconcile
```

### Reset State

Stop running services before resetting RabbitMQ queues and SQLite state:

```bash
# Purge queues + delete data/*.db*
./reset_script.sh

# Preview reset plan and inspect live queue depths
./reset_script.sh --dry-run

# Delete and recreate queues
./reset_script.sh --recreate
```

> **Important:** Always reset queues and databases together. Deleting `data/` alone leaves buffered RabbitMQ messages that will re-seed state on the next boot.

## Testing

### Run Unit Tests

```bash
go test ./...
```

### Run Chaos Fault-Injection Suite

Requires RabbitMQ to be running and no other service instances competing for queues.

```bash
# List available scenarios
./chaos_script.sh -list

# Fast timings (~2 minutes)
./chaos_script.sh -quick

# Full default suite
./chaos_script.sh

# Run specific scenarios
./chaos_script.sh -scenarios crash-risk,replay
```

The harness verifies five correctness invariants (`I1`–`I5`) after draining the pipeline:

| Invariant | Description |
|:---|:---|
| **I1 – Fill Coverage** | `position.db` and `risk.db` `fills_inbox` tables contain identical `execution_id` sets. |
| **I2 – Settled Positions** | Both services computed identical net quantities per symbol. |
| **I3 – Position Limit** | All settled positions respect `\|qty\| <= MaxPositionQuantity` (`0.2`). |
| **I4 – Reservations Drained** | No `RESERVED` or `SUBMITTED` rows remain in `in_flight_orders` after drain. |
| **I5 – Queues Empty** | No state-bearing RabbitMQ queue has stranded messages. |

## Configuration & Limits

Default limits and broker topology are defined in `constants/constants.go` and `cmd/risk/main.go`.

| Parameter | Default | Description |
|:---|:---|:---|
| `MaxPositionQuantity` | `0.2` | Per-symbol directional position bound |
| `MaxOrderQuantity` | `1.0` | Maximum order quantity |
| `MaxNotionalValue` | `50000.0` | Maximum order notional value |
| Strategy `-window` | `20` | Rolling mean-reversion window |
| Strategy `-band` | `0.005` (0.5%) | Mean-reversion deviation threshold |
| Strategy order clip | `0.01` | Fixed order quantity |

## Design Highlights

### 1. Single-Writer SQLite + WAL

Each stateful service owns its own SQLite database:

- `MaxOpenConns(1)` ensures a single database writer.
- `journal_mode=WAL` enables concurrent read access.
- `synchronous=NORMAL` balances durability and performance.
- `busy_timeout=5000` handles transient database contention.

Inspection tools (`reconcile`, `chaos`, `tui`, and `dashboard`) use `OpenReadOnly` (`mode=ro`).

### 2. Transactional Inbox & Outbox

`PositionStore.ApplyFillTx` and `RiskStore.ApproveAndReserve` / `ApplyFill` commit deduplication markers alongside state mutations in a single SQLite transaction.

Deterministic `OrderID` and `ExecutionID` generation (`uuid.NewSHA1`) enables idempotent replay.

### 3. Worst-Case Same-Side Risk Projection

`projectedPositionTx` sums:

```text
settled quantity
+ same-side in-flight orders
+ candidate order
```

Opposing in-flight orders are never netted because fills are not atomic.

The system applies a directional limit bound, allowing over-limit positions to trade back inside the permitted range.

### 4. Exact Decimal Accounting

All monetary quantities, prices, cost basis, and PnL use [`github.com/shopspring/decimal`](https://github.com/shopspring/decimal).

Values are stored as `TEXT` in SQLite rather than `float64` or SQLite `REAL`, avoiding binary floating-point precision errors in financial calculations.
