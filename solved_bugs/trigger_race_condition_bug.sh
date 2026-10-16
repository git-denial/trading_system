#!/usr/bin/env bash
set -e

RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m'

LOG_DIR="/tmp/trading_system_logs"
mkdir -p "$LOG_DIR"
BIN_DIR="./bin"
mkdir -p "$BIN_DIR"

echo -e "${BLUE}=== STEP 1: Building binaries ===${NC}"
go build -o "$BIN_DIR/setup" ./cmd/setup/main.go
go build -o "$BIN_DIR/position" ./cmd/position/main.go
go build -o "$BIN_DIR/execution" ./cmd/execution/main.go
go build -o "$BIN_DIR/risk" ./cmd/risk/main.go
go build -o "$BIN_DIR/strategy" ./cmd/strategy/main.go
go build -o "$BIN_DIR/market-data" ./cmd/market-data/main.go

echo -e "${BLUE}=== STEP 2: Provisioning RabbitMQ topology ===${NC}"
"$BIN_DIR/setup"

cleanup() {
    echo -e "\n${YELLOW}Stopping all services...${NC}"
    kill -9 "$PID_POSITION" "$PID_EXECUTION" "$PID_RISK" "$PID_STRATEGY" "$PID_MARKET" 2>/dev/null || true
    echo -e "${GREEN}All services stopped cleanly.${NC}"
}
trap cleanup SIGINT SIGTERM EXIT

echo -e "${BLUE}=== STEP 3: Starting services ===${NC}"
"$BIN_DIR/position" > "$LOG_DIR/position.log" 2>&1 &
PID_POSITION=$!

"$BIN_DIR/execution" > "$LOG_DIR/execution.log" 2>&1 &
PID_EXECUTION=$!

"$BIN_DIR/risk" > "$LOG_DIR/risk.log" 2>&1 &
PID_RISK=$!

"$BIN_DIR/strategy" > "$LOG_DIR/strategy.log" 2>&1 &
PID_STRATEGY=$!

sleep 2

"$BIN_DIR/market-data" > "$LOG_DIR/market-data.log" 2>&1 &
PID_MARKET=$!

echo -e "${GREEN}All services running!${NC}"
echo "MaxPositionQuantity in Risk: 0.2000 BTC"
echo "Letting normal trading run for 10 seconds..."
sleep 10

echo -e "\n${YELLOW}=== STEP 4: Simulating GC pause / disk fsync lag on Position Engine ===${NC}"
echo "Freezing Position Engine (PID: $PID_POSITION) with SIGSTOP..."
kill -STOP "$PID_POSITION"

echo "Position Engine is FROZEN for 12 seconds while Strategy & Execution keep running..."
sleep 12

echo -e "\n${BLUE}=== STEP 5: Resuming Position Engine (SIGCONT) ===${NC}"
kill -CONT "$PID_POSITION"
echo "Position Engine resumed. Waiting for fills to flush..."
sleep 3

echo -e "\n${BLUE}=== STEP 6: VERIFYING RISK LIMIT BREACH ===${NC}"
echo "------------------------------------------------------------------"
grep -i "Settled inventory" "$LOG_DIR/risk.log" | tail -n 10 || true
echo "------------------------------------------------------------------"

# Extract the maximum settled inventory recorded in risk.log
MAX_SETTLED=$(grep -i "Settled inventory" "$LOG_DIR/risk.log" | awk '{print $NF}' | sort -V | tail -n 1)

echo -e "\nMax settled position recorded: ${MAX_SETTLED} BTC (Hard Limit: 0.2000 BTC)"

IS_BREACH=$(awk -v max="$MAX_SETTLED" 'BEGIN { if (max > 0.2000) print "true"; else print "false"; }')

if [ "$IS_BREACH" = "true" ]; then
    echo -e "${RED}🚨 BUG CONFIRMED: RISK LIMIT BREACHED!${NC}"
    echo -e "${RED}Settled inventory reached ${MAX_SETTLED} BTC, exceeding MaxPositionQuantity (0.2000 BTC)!${NC}"
    echo "Risk approved orders during the under-counting gap while Position was delayed."
else
    echo -e "${GREEN}No breach detected in this run.${NC}"
fi

exit 0
