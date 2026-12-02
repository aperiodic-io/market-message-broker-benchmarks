#!/usr/bin/env bash
# Build bin/mdbench (static, linux/amd64), with the local Go toolchain or in a Go container.
set -euo pipefail
root=$(cd "$(dirname "$0")/.." && pwd)
mkdir -p "$root/bin"
if command -v go >/dev/null; then
  (cd "$root" && CGO_ENABLED=0 go build -trimpath -o bin/mdbench ./cmd/mdbench)
else
  docker run --rm -v "$root:/src" -w /src golang:1.26 sh -c 'CGO_ENABLED=0 go build -trimpath -o bin/mdbench ./cmd/mdbench'
fi
