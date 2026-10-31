#!/usr/bin/env bash
# start_script.sh — build EVERYTHING first, then start all services at once.
#
# Why: on the first run (or after `go clean -cache` / a Go upgrade / pulling
# new code), services that import internal/storage must compile
# modernc.org/sqlite (~50MB of generated Go) and used to come up tens of
# seconds after market-data/strategy/execution, which were already
# publishing. Fix: pay the whole compile cost in ONE blocking step before
# any service starts. Prebuilt binaries then launch instantly, every time.
#
# No sudo anywhere: binaries go to ./bin, state to ./data.
set -euo pipefail

# Repo root — DB paths are relative ("data/position.db"), so this makes the
# script safe to invoke from any directory.
cd "$(dirname "$0")"

echo "==> [1/3] Compiling all services (blocking; slow only on first run)..."
go build -o bin/ ./cmd/...
echo "    binaries in ./bin/"

echo "==> [2/3] Provisioning RabbitMQ topology (idempotent, run before consumers)..."
./bin/setup

echo "==> [3/3] Starting services..."
PIDS=()

cleanup() {
    echo ""
    echo "==> Stopping ${#PIDS[@]} service(s)..."
    kill "${PIDS[@]}" 2>/dev/null || true
    wait "${PIDS[@]}" 2>/dev/null || true
    echo "==> All stopped."
}
trap cleanup EXIT INT TERM

./bin/market-data & PIDS+=($!)
./bin/strategy     & PIDS+=($!)
./bin/risk         & PIDS+=($!)
./bin/execution    & PIDS+=($!)
./bin/position     & PIDS+=($!)

echo "==> All services running (logs above, Ctrl+C to stop)."
echo "    Persistent state: data/position.db, data/risk.db"
wait
#!/usr/bin/env bash
# start_script.sh — build EVERYTHING first, then start all services at once.
#
# Why: on the first run (or after `go clean -cache` / a Go upgrade / pulling
# new code), services that import internal/storage must compile
# modernc.org/sqlite (~50MB of generated Go) and used to come up tens of
# seconds after market-data/strategy/execution, which were already
# publishing. Fix: pay the whole compile cost in ONE blocking step before
# any service starts. Prebuilt binaries then launch instantly, every time.
#
# No sudo anywhere: binaries go to ./bin, state to ./data.
set -euo pipefail

# Repo root — DB paths are relative ("data/position.db"), so this makes the
# script safe to invoke from any directory.
cd "$(dirname "$0")"

echo "==> [1/3] Compiling all services (blocking; slow only on first run)..."
go build -o bin/ ./cmd/...
echo "    binaries in ./bin/"

echo "==> [2/3] Provisioning RabbitMQ topology (idempotent, run before consumers)..."
./bin/setup

echo "==> [3/3] Starting services..."
PIDS=()

cleanup() {
    echo ""
    echo "==> Stopping ${#PIDS[@]} service(s)..."
    kill "${PIDS[@]}" 2>/dev/null || true
    wait "${PIDS[@]}" 2>/dev/null || true
    echo "==> All stopped."
}
trap cleanup EXIT INT TERM

./bin/market-data & PIDS+=($!)
./bin/strategy     & PIDS+=($!)
./bin/risk         & PIDS+=($!)
./bin/execution    & PIDS+=($!)
./bin/position     & PIDS+=($!)

echo "==> All services running (logs above, Ctrl+C to stop)."
echo "    Persistent state: data/position.db, data/risk.db"
wait
