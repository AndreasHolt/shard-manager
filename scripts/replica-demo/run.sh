#!/usr/bin/env bash
# Runs etcd, one shard manager server and four canary processes for the replica-demo namespace
# (8 shards, shardDistributor.replicaCount 3), prints where every replica sits, kills one canary
# process with SIGKILL and prints the placement again once the leader has refilled the replicas.
#
# Usage: scripts/replica-demo/run.sh   (needs etcd on PATH, or ETCD_BIN=/path/to/etcd)
set -euo pipefail

DEMO_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_DIR="$(cd "$DEMO_DIR/../.." && pwd)"
WORK_DIR="$(mktemp -d)"
ETCD_BIN="${ETCD_BIN:-etcd}"
NS=replica-demo
pids=()

cleanup() {
  for pid in "${pids[@]}"; do kill "$pid" 2>/dev/null || true; done
  wait 2>/dev/null || true
}
trap cleanup EXIT

echo "building binaries into $WORK_DIR/bin"
(cd "$REPO_DIR/cmd/server" && go build -o "$WORK_DIR/bin/shard-manager-server" .)
(cd "$REPO_DIR" && go build -o "$WORK_DIR/bin/canary" ./cmd/sharddistributor-canary)
(cd "$REPO_DIR" && go build -o "$WORK_DIR/bin/smctl" ./cmd/smctl)

state() {
  "$WORK_DIR/bin/smctl" -n "$NS" namespace state | python3 -I "$DEMO_DIR/summary.py"
  for shard in 0 1 2 3 4 5 6 7; do
    echo -n "  GetShardOwner($shard) = "
    "$WORK_DIR/bin/smctl" -n "$NS" shard inspect --shard-key "$shard" |
      python3 -I -c 'import json,sys; d=json.load(sys.stdin); print(d["Metadata"]["grpc_address"].rsplit(":",1)[-1] + "/" + d["Owner"].split("@")[-1][:4])'
  done
}

"$ETCD_BIN" --data-dir "$WORK_DIR/etcd" >"$WORK_DIR/etcd.log" 2>&1 &
pids+=($!)
sleep 2

(cd "$DEMO_DIR" && exec "$WORK_DIR/bin/shard-manager-server" --root . start --services shard-distributor) >"$WORK_DIR/server.log" 2>&1 &
pids+=($!)
sleep 5

canaries=()
for port in 7951 7952 7953 7954; do
  "$WORK_DIR/bin/canary" start --fixed-namespace "$NS" --canary-grpc-port "$port" >"$WORK_DIR/canary-$port.log" 2>&1 &
  pids+=($!)
  canaries+=($!)
done
sleep 10

echo; echo "== 4 canary processes, replicaCount 3 =="
state

echo; echo "== SIGKILL the canary on port 7953 =="
kill -9 "${canaries[2]}"
sleep 8
state

echo; echo "logs are in $WORK_DIR"
