#!/usr/bin/env bash
set -euo pipefail

# Starts the non-containerized Process Virtual Machine (JVM + Python3 VM) worker on the host.
# Prerequisite: docker compose up -d (etcd, rabbitmq, coordinator-1, coordinator-2, container workers running).

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

if ! command -v java >/dev/null 2>&1 || ! command -v javac >/dev/null 2>&1; then
  echo "ERROR: java and javac (JDK) are required for the JVM Process-VM worker." >&2
  exit 1
fi

mkdir -p "$ROOT_DIR/bin"
echo "[VM-WORKER] Building MiniGrid worker binary..."
go build -o "$ROOT_DIR/bin/minigrid-worker" ./cmd/worker

WORKER_ID="${WORKER_ID:-worker-vm-host}"
ETCD_ENDPOINTS="${ETCD_ENDPOINTS:-localhost:2379}"
AMQP_URL="${AMQP_URL:-amqp://guest:guest@localhost:5672/}"
HOST_ARCH="$(uname -m)"
if [ "$HOST_ARCH" = "x86_64" ]; then
  HOST_ARCH="amd64"
elif [ "$HOST_ARCH" = "aarch64" ]; then
  HOST_ARCH="arm64"
fi

echo "[VM-WORKER] Starting Process-VM worker:"
echo "  ID:           $WORKER_ID"
echo "  Arch:         $HOST_ARCH"
echo "  VirtType:     process-vm"
echo "  VMRuntime:    jvm+python3-vm"
echo "  Capabilities: portable,jvm,legacy_cli"
echo "  etcd:         $ETCD_ENDPOINTS"
echo "  RabbitMQ:     $AMQP_URL"

exec "$ROOT_DIR/bin/minigrid-worker" \
  --id "$WORKER_ID" \
  --arch "$HOST_ARCH" \
  --virt-type "process-vm" \
  --vm-runtime "jvm+python3-vm" \
  --caps "portable,jvm,legacy_cli" \
  --etcd "$ETCD_ENDPOINTS" \
  --amqp "$AMQP_URL"
