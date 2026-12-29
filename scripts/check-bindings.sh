#!/bin/sh
set -eu
cd "$(dirname "$0")/.."
cmp proto/takt/v1/takt.proto crates/takt-proto/proto/takt/v1/takt.proto
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
make generate generate-python GO_OUT="$tmp" PYTHON_OUT="$tmp"
for file in takt.pb.go takt_grpc.pb.go; do
    cmp "sdks/go/gen/takt/v1/$file" "$tmp/gen/takt/v1/$file"
done
for file in takt_pb2.py takt_pb2.pyi takt_pb2_grpc.py; do
    cmp "sdks/python/src/takt/v1/$file" "$tmp/takt/v1/$file"
done
