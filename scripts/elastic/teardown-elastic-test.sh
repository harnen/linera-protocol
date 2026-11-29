#!/usr/bin/env bash
# Stops everything started by setup-elastic-test.sh, including any elastic
# shard workers the manager spawned on its own (those don't have a .pid file,
# so we grep for them by command line).
set -uo pipefail

TEST_DIR="${TEST_DIR:-$HOME/linera-elastic-test}"

echo "Stopping tracked processes..."
for pid_file in "$TEST_DIR"/*.pid; do
    [ -f "$pid_file" ] || continue
    pid="$(cat "$pid_file")"
    if kill -0 "$pid" 2>/dev/null; then
        echo "  killing $(basename "$pid_file" .pid) (pid $pid)"
        kill "$pid" 2>/dev/null || true
    fi
    rm -f "$pid_file"
done

echo "Stopping any elastic shard workers the manager spawned (shards 2/3)..."
pkill -f "linera-server run .*--shard 2" 2>/dev/null || true
pkill -f "linera-server run .*--shard 3" 2>/dev/null || true

sleep 1
echo "Done. Logs are still in $TEST_DIR/logs if you want to inspect them."
echo "To fully reset (fresh genesis next time), remove the test dir:"
echo "  rm -rf $TEST_DIR"
