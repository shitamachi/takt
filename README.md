# Takt

**High-density durable Rust scheduler and resource-governed distributed dispatch engine.**

Takt is a pure-Rust scheduling engine built for workloads that combine:

- **High-density stateful periodic monitors** (100k–10M+ targets with phase-aligned cadences, completion-driven loops, and declarative outcome-driven state machines — without generating tombstone runs on every tick),
- **Transactional one-off and fan-out jobs** (atomic page expansion, idempotent request receipts, windowed hierarchical quotas, exclusive admission keys, and bounded checkpoints),
- **Leader-local resource governance** (event-driven concurrency pools, token-bucket rate limiters, circuit breakers, and atomic multi-resource invocation grants),
- **Single-shard high availability** with a segmented binary WAL, streaming Zstd snapshots and three OpenRaft voters on independent disks.

## Engine surfaces

- **Embedded Rust API** (`crates/takt`): Run Takt directly inside any Tokio Rust service with zero network overhead.
- **Standalone & Distributed Daemon** (`apps/taktd` + `apps/takt-cli`): Run standalone or with a static Raft voter set.
- **Official Go SDK** (`sdks/go`): Topology-aware control client, governor client, and credit-based bidirectional gRPC stream worker.
- **Observability** exposes readiness and OpenMetrics. The operator console and dashboards are planned for Phase 3.

## Engineering RFC Suite

All implementation phases strictly follow the engineering specifications in [`docs/rfc/`](docs/rfc/):

| Document | Scope |
| --- | --- |
| [RFC-0001](docs/rfc/0001-takt-architecture.md) | Master architecture, 10 iron invariants, crate dependency DAG, ADRs (Tokio vs compio, WAL vs RocksDB, Multi-Raft, Governor) |
| [RFC-0002](docs/rfc/0002-core-state-machine.md) | Core domain model (`Monitor`, `Job`, `PolicyTable`, `QuotaLedger`, `AdmissionBudget`), arena memory layout, `TxOverlay` + infallible `Delta` |
| [RFC-0003](docs/rfc/0003-storage-wal-snapshot.md) | Pure-Rust segmented binary WAL, CRC32C framing, adaptive pipelined group commit, async Zstd snapshots, `openraft` storage adapter |
| [RFC-0004](docs/rfc/0004-distributed-consensus-and-governor.md) | Multi-Raft topology (Shard 0 metadata + Data Shards `1..N`), fencing tokens, off-WAL distributed `ResourceGovernor`, K8s StatefulSet operations |
| [RFC-0005](docs/rfc/0005-protocol-sdks-ui-observability.md) | Strongly-typed gRPC v1 wire protocol, bi-di Worker Stream, embedded Rust API, Go SDK, Web Console UI, Prometheus & Grafana |
| [RFC-0006](docs/rfc/0006-dst-verification-and-migration.md) | Deterministic Simulation Testing (DST), strict Rust review rubric, phased milestones & quantitative acceptance gates |

Authoritative wire contract: [`proto/takt/v1/takt.proto`](proto/takt/v1/takt.proto).

## Status

**Phase 2a is ready for review.** The [HA report](docs/phase2a.md) covers static membership, direct Worker sessions, automatic failover and reproduction. See the [Phase 1 report](docs/phase1.md) for standalone and embedded operation and the [Phase 0 report](docs/phase0.md) for core and storage. Horizontal sharding and distributed pool ownership remain in Phase 2b.

Run the embedded example with `cargo run --locked -p takt --example embedded`. Start a standalone loopback daemon with `cargo run --locked -p taktd` and inspect it from another terminal with `cargo run --locked -p takt-cli -- inspect`.

## License

Dual-licensed under either [Apache License, Version 2.0](LICENSE-APACHE) or [MIT License](LICENSE-MIT), at your option.
