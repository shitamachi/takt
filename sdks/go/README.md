# Takt Go SDK

Official Go SDK for [Takt](../../README.md) (`github.com/shitamachi/takt/sdks/go`).

## Install

```sh
go get github.com/shitamachi/takt/sdks/go@v0.1.0
```

Requires Go 1.25+.

## Features

- **Topology-aware Control & Governor client**: XXH3-64 consistent shard routing, per-shard and per-pool redirect epoch tracking, automatic leader failover, and safe retry boundaries.
- **Credit-paced bidirectional Worker**: Single shared `WatchTopology` stream across all shards, decoupled outbound flow control so `Cancel` frames are never blocked by backpressure, bounded bidirectional drain timeouts, and exact per-invocation `context.Context` cancellation.
- **Zero-leak logging**: `String()`, `GoString()`, and `slog.LogValuer` redact tokens, payloads, and checkpoints across all SDK types.

## Quick Example

See [docs/go-sdk.md](../../docs/go-sdk.md) for a complete runnable client + worker + governor example and operating rules.

## Verification

```sh
cd sdks/go
go vet ./...
go test -race -count=1 ./...
```
