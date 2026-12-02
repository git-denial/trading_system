#!/usr/bin/env bash
# Verifies a trading-system tree against the tested state shipped in
# this bundle. Usage:  bash verify.sh [tree-root]   (default ~/trading-system)
set -u
HERE="$(cd "$(dirname "$0")" && pwd)"
TREE="${1:-$HOME/trading-system}"

if [ ! -f "$HERE/SHA256SUMS.tree" ]; then
    echo "SHA256SUMS.tree not found next to verify.sh — run it from inside this bundle"; exit 1
fi
if [ ! -d "$TREE/cmd/risk" ]; then
    echo "not a trading-system tree: $TREE"; exit 1
fi

fail=0
cd "$TREE" || exit 1

echo "== 1/4 checksum audit (38 tree files) =="
sha256sum -c "$HERE/SHA256SUMS.tree" || fail=1
echo
echo "== 2/4 go build + go vet =="
go build ./... && go vet ./... || fail=1
echo
echo "== 3/4 go test ./... =="
go test ./... || fail=1
echo
echo "== 4/4 chaos scenario list =="
go run ./cmd/chaos -list || fail=1
echo
if [ "$fail" = 0 ]; then
    echo "ALL CHECKS PASSED — the tree is byte-identical to the tested state and the suite is green"
else
    echo "SOME CHECKS FAILED — see above"
fi
exit $fail
