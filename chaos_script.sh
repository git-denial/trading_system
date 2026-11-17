#!/usr/bin/env bash
# chaos_script.sh — run the fault-injection harness.
#
#   ./chaos_script.sh              # default suite (~5-6 min)
#   ./chaos_script.sh -quick       # same faults, short timings (~2 min)
#   ./chaos_script.sh -scenarios crash-risk,replay
#
# Requires RabbitMQ running and nothing else competing for the queues —
# the harness kills leftover service processes itself, resets all state
# (queues + databases) before every scenario, and leaves the system
# stopped. Per-scenario service logs land in chaos-logs/<timestamp>/.
set -euo pipefail

# Repo root — the harness resolves ./bin and ./data relative to it.
cd "$(dirname "$0")"

exec go run ./cmd/chaos "$@"
