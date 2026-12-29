# Takt

[简体中文](README.zh-CN.md) · [Quickstart](docs/quickstart.md) · [Architecture](docs/architecture.md) · [Benchmarks](docs/benchmarks.md) · [Rust API migration](docs/embedded-rust.md#migrating-an-existing-rust-client)

Takt is a durable Rust scheduler for large sets of recurring monitors and transactional jobs. Run it inside a Tokio application, as one daemon, or as a replicated cluster. Workers advertise execution kinds and credits over a bidirectional stream. The scheduler commits a lease before dispatch and fences late completions after leadership changes.

## Try it

```sh
cargo run --locked -p takt --example embedded
make release
cargo build --release --locked -p takt-cli
target/release/taktd
```

Open [the local console](http://127.0.0.1:7234) and run `target/release/takt-cli inspect` in another terminal. The UI build uses Node 24 and pnpm 12. The release binary includes the compiled assets. For a headless daemon use `cargo run --locked -p taktd`. The Rust toolchain is pinned in [rust-toolchain.toml](rust-toolchain.toml).

## Choose a deployment

| Mode | State and routing | Start here |
| --- | --- | --- |
| Embedded Rust | In-process channels, one local directory, explicit shutdown | [Rust guide](docs/embedded-rust.md) |
| Standalone | Segmented binary WAL, CRC32C, group commit and streaming Zstd snapshots | [Quickstart](docs/quickstart.md) |
| Three-voter HA | One OpenRaft data group, independent disks, active-lease recovery | [HA evidence](docs/phase2a.md) |
| Multi-Raft | Metadata group 0, data groups 1 through N, distributed pool ownership | [Deployment](deploy/kubernetes/README.md) and [scaling](docs/phase2b.md) |

- Monitors support fixed intervals, completion-driven loops and outcome policies. Checkpoints, class transitions and retry state travel with each monitor.
- Jobs support idempotency, exclusive admission, retained receipts, failure acknowledgement, quotas and atomic same-shard fan-out.
- [Rust](crates/takt) and [Go](docs/go-sdk.md) clients follow routing changes. Resource grants combine concurrency, rate and circuit constraints under a common owner.
- The console presents placement, replication, schedules, jobs, receipts, pools and workers. Operator writes require a configured control credential. Restrict access to the HTTP port. [Prometheus rules and Grafana dashboards](observability/README.md) use the same exporter.

## Measurements

On a local Apple silicon host, 333,673 policy-driven monitors used 117.98 MiB live RSS in the storage benchmark. Recovery with 10,000 tail frames took 0.204 s. The three-process, 16-data-shard console test measured 0.652 ms for a 200-row monitor page. These are measurements for specific fixtures. See [method and limits](docs/benchmarks.md), the [Phase 3 review report](docs/phase3.md) and the [Rust refactor results](docs/rust-review.md).

The [RFCs](docs/rfc) describe the invariants, [Protobuf](proto/takt/v1/takt.proto) defines the wire contract, and [AGENTS.md](AGENTS.md) lists the contribution gates. Dual-licensed under [Apache-2.0](LICENSE-APACHE) or [MIT](LICENSE-MIT).
