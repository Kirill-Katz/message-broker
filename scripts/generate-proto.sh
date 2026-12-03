#!/usr/bin/env sh
set -eu
cd "$(dirname "$0")/.."
command -v protoc >/dev/null 2>&1 || {
  echo 'protoc is required (tested with 36.2). macOS: brew install protobuf; Debian/Ubuntu: apt install protobuf-compiler' >&2
  exit 1
}
mkdir -p .tools/bin gen/broker/v1
export GOBIN="$(pwd)/.tools/bin"
# Pin both plugins; never depend on an arbitrary global installation.
go install google.golang.org/protobuf/cmd/protoc-gen-go@v1.36.6
go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@v1.5.1
export PATH="$GOBIN:$PATH"
protoc -I api/proto \
  --go_out=gen/broker/v1 --go_opt=paths=source_relative \
  --go-grpc_out=gen/broker/v1 --go-grpc_opt=paths=source_relative \
  api/proto/broker.proto
