#!/usr/bin/env bash

# 1. Provision RabbitMQ exchanges, queues, and bindings
echo "1. Provisioning topology..."
go run ./cmd/setup/main.go

# 2. Start consumers in background
echo "2. Starting consumers..."
go run ./cmd/position/main.go &
PID_POSITION=$!

go run ./cmd/execution/main.go &
PID_EXECUTION=$!

go run ./cmd/risk/main.go &
PID_RISK=$!

go run ./cmd/strategy/main.go &
PID_STRATEGY=$!

# Trap signals to ensure background processes are killed on exit
cleanup() {
    echo "Shutting down services..."
    kill "$PID_POSITION" "$PID_EXECUTION" "$PID_RISK" "$PID_STRATEGY" 2>/dev/null
    exit 0
}
trap cleanup SIGINT SIGTERM EXIT

# 3. Allow consumers to connect and establish channels
echo "Waiting for consumers to bind..."
sleep 2

# 4. Start market data generator (foreground)
echo "3. Starting market data feed..."
go run ./cmd/market-data/main.go
