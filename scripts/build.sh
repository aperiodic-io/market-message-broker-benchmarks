#!/usr/bin/env bash
# Build bin/mdbench (static, linux/amd64) and bin/mdbench-solace (CGo: Solace's Go API wraps its
# C library; run in an image with glibc 2.39+, see systems/solace/env), with the local Go
# toolchain or in a Go container.
set -euo pipefail
root=$(cd "$(dirname "$0")/.." && pwd)
mkdir -p "$root/bin"
if command -v go >/dev/null; then
  (cd "$root" && CGO_ENABLED=0 go build -trimpath -o bin/mdbench ./cmd/mdbench)
  if command -v gcc >/dev/null; then
    (cd "$root" && CGO_ENABLED=1 go build -tags solace -trimpath -o bin/mdbench-solace ./cmd/mdbench)
  fi
else
  docker run --rm -v "$root:/src" -w /src golang:1.26 sh -c \
    'CGO_ENABLED=0 go build -trimpath -o bin/mdbench ./cmd/mdbench && CGO_ENABLED=1 go build -tags solace -trimpath -o bin/mdbench-solace ./cmd/mdbench'
fi
