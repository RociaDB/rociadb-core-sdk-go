#!/usr/bin/env bash
# Regenerates internal/pb from proto/rocia/v1/rocia.proto with pinned tools.
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
bin="$(mktemp -d)"
trap 'rm -rf "$bin"' EXIT

export GOBIN="$bin"
go install github.com/bufbuild/buf/cmd/buf@v1.50.0
go install google.golang.org/protobuf/cmd/protoc-gen-go@v1.36.10
go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@v1.5.1

cd "$root"
PATH="$bin:$PATH" buf generate proto
