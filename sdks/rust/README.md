# Takt Rust SDK (`takt-sdk`)

Lightweight remote Rust client and worker SDK for [Takt](../../README.md) with zero server, Raft, Axum, or storage dependencies.

> Need an in-process embedded engine without opening any TCP socket? Use the [`takt`](../../crates/takt) crate, which re-exports `takt-sdk` alongside `EmbeddedEngine`.

## Install

```toml
[dependencies]
takt-sdk = "0.1"
tokio = { version = "1", features = ["rt-multi-thread", "macros", "signal"] }
```

## Features

- **Zero server dependencies**: Depends only on `takt-proto`, `tonic`, `tokio`, and core wire types — no `openraft`, `axum`, `zstd`, or `takt-storage`.
- **Topology-aware routing**: Consistent XXH3-64 shard hashing, per-shard and per-pool redirect epoch tracking, automatic leader failover, and safe retry rules.
- **Credit-paced bidirectional Worker**: Shared single `WatchTopology` stream across all shards, backpressure-safe cancellation via `tx.reserve()`, independent bidirectional drain timeouts, and redacted diagnostics.
- **Strict Rust hygiene**: `#![forbid(unsafe_code)]`, `#![warn(missing_docs, missing_debug_implementations)]`, `#[non_exhaustive]` public errors/handles.

## Quick Example

Run against a local `taktd` instance:

```sh
cargo run --locked -p takt-sdk --example remote
```

See [examples/remote.rs](examples/remote.rs) and [docs/embedded-rust.md](../../docs/embedded-rust.md).
