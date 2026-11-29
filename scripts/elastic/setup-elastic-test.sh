#!/usr/bin/env bash
# Sets up ONE local validator with:
#   - 2 "base" shards (always on, handle default-routed chains)
#   - 2 "elastic" shard slots (started/stopped by the manager on demand)
#   - a manager watching load and rebalancing/spawning/killing workers
#
# Everything runs as plain OS processes on localhost, pinned to specific
# CPU cores with `taskset` (Linux only) so you can watch per-core load with
# e.g. `htop`. Designed for an 8-core laptop:
#   core 0: proxy        core 1: storage-service
#   core 2: shard 0       core 3: shard 1   (base, always on)
#   core 4: shard 2       core 5: shard 3   (elastic, spawned on demand)
#   core 6: manager
#   core 7: free (your shell, `linera` CLI calls, htop, ...)
#
# Usage:
#   ./setup-elastic-test.sh          # build in debug mode (fast) and start everything
#   REPO=/path/to/linera-protocol ./setup-elastic-test.sh
#
# Run ./teardown-elastic-test.sh when you're done.

set -euo pipefail

REPO="${REPO:-$(git rev-parse --show-toplevel 2>/dev/null || echo "$PWD")}"
TEST_DIR="${TEST_DIR:-$HOME/linera-elastic-test}"
LOG_DIR="$TEST_DIR/logs"

STORAGE_PORT=30001
STORAGE_NAMESPACE="linera_elastic_test"
VALIDATOR_STORAGE="service:tcp:127.0.0.1:${STORAGE_PORT}:${STORAGE_NAMESPACE}"

PROXY_PUBLIC_PORT=20100
PROXY_PRIVATE_PORT=20200
PROXY_METRICS_PORT=21100

# 4 shard slots: 0 and 1 are "base" (default routing target), 2 and 3 are elastic.
SHARD_PORTS=(20001 20002 20003 20004)
SHARD_METRICS_PORTS=(20501 20502 20503 20504)
NUM_BASE_SHARDS=2

echo "== Repo:      $REPO"
echo "== Test dir:  $TEST_DIR"
echo

mkdir -p "$TEST_DIR" "$LOG_DIR"
cd "$TEST_DIR"

# Use `taskset` if we're on Linux and it's installed; otherwise run unpinned
# (still works, you just won't get the "1 core per worker" isolation).
if command -v taskset >/dev/null 2>&1; then
    # `exec` here matters: without it, when PIN is called as `PIN ... &`, bash
    # backgrounds this function in a subshell and `$!` captures THAT subshell's
    # PID -- but taskset then forks its own child for the real binary, so `$!`
    # ends up pointing at a process that's already gone, not the server. `exec`
    # replaces the subshell with taskset (and taskset replaces itself with the
    # real binary), so the PID recorded by `$!` matches the actual server the
    # whole way through -- required for the teardown script's `kill "$pid"` to
    # actually work.
    PIN() { exec taskset -c "$1" "${@:2}"; }
else
    echo "!! taskset not found (are you on Linux?) -- running without CPU pinning."
    PIN() { exec "${@:2}"; }
fi

echo "== [1/8] Building linera, linera-server, linera-proxy, linera-storage-server (debug build, first time may take a while)..."
( cd "$REPO" && cargo build -p linera-service -p linera-storage-service --bins )
export PATH="$REPO/target/debug:$PATH"
echo "   binaries: $(command -v linera), $(command -v linera-server), $(command -v linera-proxy), $(command -v linera-storage-server)"
echo

echo "== [2/8] Starting shared storage (linera-storage-server) on core 1, port $STORAGE_PORT..."
PIN 1 linera-storage-server memory --endpoint "127.0.0.1:${STORAGE_PORT}" \
    > "$LOG_DIR/storage-server.log" 2>&1 &
echo $! > "$TEST_DIR/storage-server.pid"
sleep 1

echo "== [3/8] Writing validator config (2 base shards + 2 elastic shard slots)..."
cat > validator_1.toml <<EOF
server_config_path = "server_1.json"
host = "127.0.0.1"
port = ${PROXY_PUBLIC_PORT}
external_protocol = { Grpc = "ClearText" }
internal_protocol = { Grpc = "ClearText" }
num_base_shards = ${NUM_BASE_SHARDS}

[[proxies]]
host = "127.0.0.1"
public_port = ${PROXY_PUBLIC_PORT}
private_port = ${PROXY_PRIVATE_PORT}
metrics_port = ${PROXY_METRICS_PORT}

[[shards]]
host = "127.0.0.1"
port = ${SHARD_PORTS[0]}
metrics_port = ${SHARD_METRICS_PORTS[0]}

[[shards]]
host = "127.0.0.1"
port = ${SHARD_PORTS[1]}
metrics_port = ${SHARD_METRICS_PORTS[1]}

[[shards]]
host = "127.0.0.1"
port = ${SHARD_PORTS[2]}
metrics_port = ${SHARD_METRICS_PORTS[2]}

[[shards]]
host = "127.0.0.1"
port = ${SHARD_PORTS[3]}
metrics_port = ${SHARD_METRICS_PORTS[3]}
EOF

linera-server generate --validators validator_1.toml --committee committee.json \
    --testing-prng-seed 1 > /dev/null
echo "   wrote server_1.json (secret key) and committee.json"
echo

echo "== [4/8] Creating the genesis config and a wallet with 4 chains (1 admin + 3)..."
export LINERA_WALLET="$TEST_DIR/wallet.json"
export LINERA_KEYSTORE="$TEST_DIR/keystore.json"
export LINERA_STORAGE="rocksdb:$TEST_DIR/client.db"   # the CLIENT's own local storage,
                                                        # separate from the validator's
linera create-genesis-config 3 \
    --committee committee.json --genesis genesis.json \
    --policy-config no-fees --initial-funding 1000 \
    --testing-prng-seed 1 > /dev/null
echo "   wrote genesis.json, wallet.json, keystore.json"
echo

echo "== [5/8] Initializing the VALIDATOR's storage from genesis..."
LINERA_STORAGE="$VALIDATOR_STORAGE" linera storage initialize --genesis genesis.json > /dev/null
echo

echo "== [6/8] Starting the proxy (core 0)..."
PIN 0 linera-proxy server_1.json --storage "$VALIDATOR_STORAGE" --id 0 \
    > "$LOG_DIR/proxy.log" 2>&1 &
echo $! > "$TEST_DIR/proxy.pid"
sleep 1

echo "== [7/8] Starting the 2 base shard workers (cores 2 and 3), 1 tokio thread each..."
# NOTE: --tokio-threads/--tokio-blocking-threads are GLOBAL flags on
# `linera-server` itself -- they must come BEFORE the `run` subcommand, not
# after, or clap rejects them and the process exits immediately.
for i in 0 1; do
    core=$((i + 2))
    PIN "$core" linera-server --tokio-threads 1 --tokio-blocking-threads 4 \
        run --storage "$VALIDATOR_STORAGE" --server server_1.json --shard "$i" \
        > "$LOG_DIR/shard-$i.log" 2>&1 &
    echo $! > "$TEST_DIR/shard-$i.pid"
done
sleep 2

echo "== [8/8] Starting the validator manager (core 6)..."
# NOTE: thresholds below are set deliberately LOW (a few requests/sec) so that a
# simple bash loop can trip them for this demo. Real sizing needs real numbers.
SPAWN_CMD="taskset -c {shard} linera-server --tokio-threads 1 --tokio-blocking-threads 4 run --storage $VALIDATOR_STORAGE --server $TEST_DIR/server_1.json --shard {shard}"
PIN 6 linera-server manager --server server_1.json \
    --interval-ms 1000 \
    --high-watermark 2 \
    --low-watermark 0.3 \
    --scale-down-rounds 3 \
    --cooldown-rounds 2 \
    --spawn-command "$SPAWN_CMD" \
    > "$LOG_DIR/manager.log" 2>&1 &
echo $! > "$TEST_DIR/manager.pid"
sleep 1

echo
echo "================================================================"
echo " Setup complete."
echo "================================================================"
echo "Test dir:        $TEST_DIR"
echo "Logs:             $LOG_DIR  (tail -f $LOG_DIR/manager.log is the interesting one)"
echo "Validator storage: $VALIDATOR_STORAGE"
echo
echo "Client wallet is ready. In THIS shell (or a new one), run:"
echo
echo "  export PATH=\"$REPO/target/debug:\$PATH\""
echo "  export LINERA_WALLET=\"$TEST_DIR/wallet.json\""
echo "  export LINERA_KEYSTORE=\"$TEST_DIR/keystore.json\""
echo "  export LINERA_STORAGE=\"rocksdb:$TEST_DIR/client.db\""
echo "  cd \"$TEST_DIR\""
echo "  linera wallet show --short"
echo
echo "Then follow the walkthrough to test migration and elasticity."
echo "When done: $REPO/../teardown-elastic-test.sh (or wherever you saved it)"
