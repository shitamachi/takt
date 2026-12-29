# Takt Go SDK

Official Go SDK for [Takt](../../README.md) (`github.com/shitamachi/takt/sdks/go`).

## Install

```sh
go get github.com/shitamachi/takt/sdks/go@v0.1.1
```

Requires Go 1.25+.

## Features

- **Routing.** The client uses XXH3-64 shard routing, tracks redirect epochs per shard and pool, and selects the newest valid topology from reachable seeds.
- **Workers.** One `WatchTopology` stream observes leader changes for all shards. Each data shard gets a session with its own credit limit. Workers keep processing cancellations and acknowledgements during outbound backpressure.
- **Cancellation.** Cancelling a worker interrupts setup immediately and drains registered sessions. Three heartbeat intervals without an inbound frame or with a blocked send end the session. `RunWithDrainTimeout` can also bound shutdown while heartbeats continue.
- **Failure handling.** A superseded worker returns `ErrSuperseded`. Handler panics consume the retry budget and oversized completions fail only their own invocation.
- **Logging.** The SDK wrappers implement `String()`, `GoString()` and `slog.LogValuer` to redact tokens, payloads and checkpoints. Keep raw protobuf messages out of logs.

## Quick Example

See [docs/go-sdk.md](../../docs/go-sdk.md) for a complete runnable client + worker + governor example and operating rules.

## Verification

```sh
cd sdks/go
go vet ./...
go test -race -count=1 ./...
```
