#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

mkdir -p gen/minigridpb
PATH="$(go env GOPATH)/bin:$PATH" protoc \
  --go_out=gen/minigridpb --go_opt=paths=source_relative \
  --go-grpc_out=gen/minigridpb --go-grpc_opt=paths=source_relative \
  -I proto proto/minigrid.proto

echo "Generated protobuf and gRPC files in gen/minigridpb/"
