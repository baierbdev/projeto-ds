#!/usr/bin/env bash
set -euo pipefail

# End-to-end demonstration script for MiniGrid (useful for recording the demo video).

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

mkdir -p "$ROOT_DIR/bin"
go build -o "$ROOT_DIR/bin/minigrid-client" ./cmd/client

echo "=== [1/6] Starting containerized MiniGrid cluster ==="
docker compose up -d --build
sleep 8

echo "=== [2/6] Checking cluster status, elected leader, and registered container workers ==="
"$ROOT_DIR/bin/minigrid-client" cluster

echo "=== [3/6] Starting non-containerized Process-VM (JVM) worker on host ==="
"$ROOT_DIR/scripts/start-vm-worker.sh" > /tmp/minigrid-vm-worker.log 2>&1 &
VM_PID=$!
trap 'kill $VM_PID 2>/dev/null || true' EXIT
sleep 4

echo "=== [4/6] Verifying dynamic absorption of Process-VM worker in etcd ==="
"$ROOT_DIR/bin/minigrid-client" cluster

echo "=== [5/6] Running heterogeneous tasks (ARM64 container + Legacy gzip + JVM Process-VM) ==="
"$ROOT_DIR/bin/minigrid-client" demo-suite

echo "=== [6/6] Demonstrating live checkpoint migration on worker-amd64 shutdown ==="
"$ROOT_DIR/bin/minigrid-client" submit-portable --name "migration-demo" --steps 10 --delay-ms 700 --hint "amd64" --wait=false
sleep 2
echo "Stopping worker-amd64 mid-execution..."
docker compose stop worker-amd64
sleep 8
echo "Starting worker-amd64 back up (or remaining workers take over from checkpoint)..."
docker compose start worker-amd64
sleep 4

echo "=== Demonstrating Coordinator Leader Election Failover ==="
LEADER_ID="$("$ROOT_DIR/bin/minigrid-client" cluster | awk -F': ' '/Elected Leader:/ {print $2}' | awk '{print $1}')"
echo "Current leader: $LEADER_ID -> stopping it..."
if [ "$LEADER_ID" = "coord-1" ]; then
  docker compose stop coordinator-1
else
  docker compose stop coordinator-2
fi
sleep 8
echo "Cluster status after failover:"
"$ROOT_DIR/bin/minigrid-client" cluster
docker compose start coordinator-1 coordinator-2

echo "=== Demo finished! Logs of Process-VM worker in /tmp/minigrid-vm-worker.log ==="
