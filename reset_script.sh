#!/usr/bin/env bash
# reset_script.sh — full wipe for a fresh test-from-zero run:
#
#   1. stop the services. Both kinds of state must be quiesced:
#      - a running service keeps writing to a deleted SQLite file
#        through its still-open file handle
#      - unacked in-flight messages survive a queue purge
#   2. go run ./cmd/reset — purges every durable RabbitMQ queue FIRST,
#      then deletes data/*.db (+ -wal/-shm sidecars)
#
# After this, ./start_script.sh boots a virgin system: setup re-declares
# the topology and the services re-create empty databases.
#
# Flags pass straight through, e.g.:  ./reset_script.sh --dry-run
set -euo pipefail

# Repo root — paths like data/position.db are relative.
cd "$(dirname "$0")"

echo "==> [1/2] Stopping services (if running)..."
stopped=0
for svc in market-data strategy risk execution position; do
    # Two launch styles, both anchored with $ so an editor that happens to
    # have a matching file open (cmd/risk/main.go) is NOT killed:
    #   ./bin/risk          (start_script.sh)
    #   go run ./cmd/risk   (manual)
    if pkill -f "bin/$svc\$" 2>/dev/null || pkill -f "go run \./cmd/$svc\$" 2>/dev/null; then
        echo "    stopped: $svc"
        stopped=$((stopped+1))
    fi
done

if [ "$stopped" -gt 0 ]; then
    echo "    waiting 2s for clean shutdown (databases close, unacked messages return to queues)..."
    sleep 2
else
    echo "    nothing to stop"
fi

echo "==> [2/2] Resetting persistent state..."
exec go run ./cmd/reset "$@"
#!/usr/bin/env bash
# reset_script.sh — full wipe for a fresh test-from-zero run:
#
#   1. stop the services. Both kinds of state must be quiesced:
#      - a running service keeps writing to a deleted SQLite file
#        through its still-open file handle
#      - unacked in-flight messages survive a queue purge
#   2. go run ./cmd/reset — purges every durable RabbitMQ queue FIRST,
#      then deletes data/*.db (+ -wal/-shm sidecars)
#
# After this, ./start_script.sh boots a virgin system: setup re-declares
# the topology and the services re-create empty databases.
#
# Flags pass straight through, e.g.:  ./reset_script.sh --dry-run
set -euo pipefail

# Repo root — paths like data/position.db are relative.
cd "$(dirname "$0")"

echo "==> [1/2] Stopping services (if running)..."
stopped=0
for svc in market-data strategy risk execution position; do
    # Two launch styles, both anchored with $ so an editor that happens to
    # have a matching file open (cmd/risk/main.go) is NOT killed:
    #   ./bin/risk          (start_script.sh)
    #   go run ./cmd/risk   (manual)
    if pkill -f "bin/$svc\$" 2>/dev/null || pkill -f "go run \./cmd/$svc\$" 2>/dev/null; then
        echo "    stopped: $svc"
        stopped=$((stopped+1))
    fi
done

if [ "$stopped" -gt 0 ]; then
    echo "    waiting 2s for clean shutdown (databases close, unacked messages return to queues)..."
    sleep 2
else
    echo "    nothing to stop"
fi

echo "==> [2/2] Resetting persistent state..."
exec go run ./cmd/reset "$@"
