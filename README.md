# Takt

[简体中文](README.zh-CN.md) · [Quickstart](docs/quickstart.md) · [Architecture](docs/architecture.md) · [Benchmarks](docs/benchmarks.md) · [v0.1.1 release checks](docs/v0.1.1.md)

Takt is a pure-Rust, high-density durable scheduler and resource-governed distributed dispatch engine. Run it embedded inside a Tokio application, as a single daemon, or as a Multi-Raft replicated cluster. Workers advertise execution kinds and credits over a bidirectional gRPC stream; the engine commits a fenced lease before dispatch and rejects stale completions after leadership changes.

## Try it

```sh
cargo run --locked -p takt --example embedded
make release
cargo build --release --locked -p takt-cli
target/release/taktd
```

Open [the local console](http://127.0.0.1:7234) and run `target/release/takt-cli inspect` in another terminal. The UI build uses Node 24 and pnpm 12; the release binary embeds the compiled assets for fully offline use. For a headless daemon use `cargo run --locked -p taktd`. The Rust toolchain is pinned in [rust-toolchain.toml](rust-toolchain.toml).

## Official SDKs

| Language | Package / Location | Highlights | Guide |
| --- | --- | --- | --- |
| Rust (Remote) | [`takt-sdk`](sdks/rust) | Lightweight remote client + worker with zero Raft/Axum/storage dependencies | [Rust SDK](sdks/rust/README.md) |
| Rust (Embedded + Remote) | [`takt`](crates/takt) | In-process `EmbeddedEngine` sharing the exact `Handler` ABI + re-exported `takt-sdk` | [Embedded Rust](docs/embedded-rust.md) |
| Go | [`github.com/shitamachi/takt/sdks/go`](sdks/go) | Topology-aware client, concurrent governor reporting, shared-watch stream worker | [Go SDK](docs/go-sdk.md) |
| Python | [`takt-sdk`](sdks/python) (`import takt`) | Pure-Python `asyncio` + `grpcio` client, governor, and credit-paced worker | [Python SDK](docs/python-sdk.md) |

## Choose a deployment

| Mode | State and routing | Start here |
| --- | --- | --- |
| Embedded Rust | In-process channels, one local directory, explicit shutdown | [Rust guide](docs/embedded-rust.md) |
| Standalone | Segmented binary WAL, CRC32C, group commit and streaming Zstd snapshots | [Quickstart](docs/quickstart.md) |
| Three-voter HA | One OpenRaft data group, independent disks, active-lease recovery | [HA evidence](docs/phase2a.md) |
| Multi-Raft | Metadata group 0, data groups 1 through N, distributed pool ownership | [Deployment](deploy/kubernetes/README.md) and [scaling](docs/phase2b.md) |

- Monitors support fixed intervals, completion-driven loops, and declarative outcome policies. Checkpoints, class transitions, and retry state travel with each monitor without generating tombstone rows.
- Jobs support idempotency, exclusive admission, retained receipts, failure acknowledgement, windowed quotas, and atomic same-shard fan-out.
- Rust, Go, and Python clients share byte-for-byte consistent XXH3-64 shard routing, follow leader changes automatically, and protect against stale redirects.
- The embedded console covers placement, replication, monitors, jobs, receipts, governor pools, and live workers. Operator writes are disabled by default and require a configured control token. [Prometheus rules and Grafana dashboards](observability/README.md) use the same static OpenMetrics exporter.

## Measurements

On a local Apple silicon host, 333,673 policy-driven monitors used 117.95 MiB live RSS in the storage benchmark, with 1.11 GiB/day logical WAL at 120 QPS and 0.22 s cold recovery (with 10,000 tail frames). In the three-process, 16-data-shard console test, a 200-row monitor page took 0.57 ms and aggregate admission scaled 4.23× from 1 to 16 shards. See [benchmarks](docs/benchmarks.md), [Rust review](docs/rust-review.md), and the [Phase 3 report](docs/phase3.md).

The [RFCs](docs/rfc) describe the invariants, [Protobuf](crates/takt-proto/proto/takt/v1/takt.proto) defines the wire contract, and [AGENTS.md](AGENTS.md) lists the engineering gates. Dual-licensed under [Apache-2.0](LICENSE-APACHE) or [MIT](LICENSE-MIT).
