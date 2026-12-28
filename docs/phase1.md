# Phase 1 verification

Single-node review candidate on 2026-12-28. The [acceptance checklist](rfc/0006-dst-verification-and-migration.md#3-phased-delivery-plan--quantitative-acceptance-gates) stops here pending sign-off. One local shard serves selector 1 and the default selector 0. Cluster membership, Raft, leader redirects and automatic failover remain in Phase 2.

## Reproduction

Run from the Takt repository root. Run the timing benchmarks separately from compilation and the simulation suite. The verification host was an Apple M4 running macOS 27.3.1, Rust 1.100.0 and Go 1.27.4. Go race tests require a working cgo toolchain. Storage uses Rust WAL, CRC32C and zstd-native. The TLS backend uses ring. No C++ storage library, C++ protobuf compiler or libclang is needed to build the Rust workspace.

```sh
cargo fmt --all --check
cargo clippy --workspace --all-targets --all-features --locked -- -D warnings
cargo test --workspace --all-features --locked
PROPTEST_CASES=1024 cargo test --workspace --all-features --locked
cargo build --workspace --release --all-features --locked
cargo run --locked -p takt --example embedded
TMPDIR="$PWD/target" cargo run --release --locked -p takt-cluster --example phase1
(cd sdks/go && go test -race ./... && go vet ./...)
(cd sdks/go && TAKTD_BIN="$PWD/../../target/release/taktd" go test -race -count=1 -v ./...)
```

The [Rust build script](../crates/takt-proto/build.rs) compiles the [wire contract](../proto/takt/v1/takt.proto) with locked protox and tonic-prost-build. Go bindings are checked in. To reproduce the bindings, install protoc 31.1, protoc-gen-go v1.36.12 and protoc-gen-go-grpc v1.6.2. The Makefile adds `$HOME/go/bin` to PATH.

```sh
make generate
git diff --exit-code -- sdks/go/gen
```

Both Rust test runs passed 52 tests each, including the seed suite. Formatting, Clippy with warnings denied, the locked release build, the embedded example, Go race tests and vet passed. Regenerating both Go bindings produced no diff.

## Implementation boundaries

- [LocalConsensus](../crates/takt-cluster/src/runtime.rs) owns the shard on a dedicated OS thread. A transaction stages once, waits for WAL durability and applies the committed delta. Recovery fences old terms and requeues interrupted leases. A fenced writer fails readiness. Both consistency modes observe applied local state.
- [WorkerSessionHub](../crates/takt-cluster/src/hub.rs) indexes sessions by kind, leases by owner and entity, and timers by deadline. Credits are capped by the remaining active slots. Dispatch and completion batches contain at most 64 entries. Retirement leaves the slot occupied until the exact stream replies or disconnects. An ACK without a position returns credit for a retired attempt. The outcome has no effect.
- The [governor](../crates/takt-governor/src/lib.rs) validates the whole compound demand under one short lock. A blocked call subscribes to one pool. Capacity release, token refill, circuit probes, cancellation and lease expiry drive progress. The timer wheel is shared with Tokio. Neither the WAL nor the snapshot contains live permits.
- [Queries](../crates/takt-cluster/src/control.rs) expose the control protocol. ID lookups, dispatch, cancel, reclaim, readiness and metrics use indexes or counters. Administrative list requests filter and sort on the owner. Large enumerations can add latency to other requests. Readiness stays independent of that mailbox.
- [The Rust facade](../crates/takt/src/lib.rs) shares the same handler, outcomes and worker loop for embedded channels and remote tonic streams. The embedded example uses a temporary directory and no listeners. It acquires and reports a resource, cancels a running job, drains and verifies cancellation after reopening. The remote test exercises role separation, dispatch, cancellation and drain over TCP.
- The Go module is `github.com/shitamachi/takt/sdks/go`. Its [worker](../sdks/go/worker.go) serializes stream sends, starts a cancellable context per lease and sends Drain when Run's context ends. SDK wrappers redact fmt and slog output. Generated wire objects are raw transport data and should stay out of logs.

## Acceptance evidence

| Check | Observation |
| --- | --- |
| [Go conformance](../sdks/go/conformance_test.go) | Real daemon and race-instrumented Go workers. Three PolicyDriven rounds, class transition and parking, EmitBatch fan-out, failed owner takeover, duplicate receipt, quota exhaustion, exclusive rejection and receipt after reclamation passed. |
| Atomic acquisition | 32 handlers contended for two pools with capacities 2 and 1. At peak, 31 waited on the second pool while the first still had one slot free. All grants returned. A separate deadline test removed a waiter while the same lease still held its previous grant. |
| Exact cancellation | Three independent worker processes with one slot each, four rounds. All 12 incoming Cancel frames and handler context cancellations matched the process and lease recorded at dispatch. No extra frames. The subprocess helper runs only in the children. |
| [Session tests](../crates/takt-cluster/tests/session.rs) | Zero-credit pause, excessive GrantCredits, batched reverse completions, drain, restart, same-name replacement, foreign completion rejection, timeout and late ACK passed. |
| [Governor tests](../crates/takt-governor/tests/governor.rs) | The blocked future was polled once to subscribe. 10,000 acquisitions and reports on an unrelated pool caused zero additional polls. The first related release granted both demands. Timed rate refill, half-open neutral cleanup, early release and lease expiry passed. |
| [Single-node simulation](../crates/takt-sim/tests/seeds.rs) | 1,000 consecutive independent seeds from 0 through 999 passed. |
| [Readiness benchmark](../crates/takt-cluster/examples/phase1.rs) | See the request and allocation measurements below. |

The simulator uses a seeded event queue, independent wall and monotonic clocks, paused Tokio time, scripted disk latencies, power cuts, short writes, ENOSPC and failed syncs. Worker events include a timeout, interruption, duplicate and out-of-order results, protected progress and fan-out. For each checked transition it opens an independent durable SimDisk image and compares the acknowledged prefix and canonical SHA-256 of the sorted snapshot records and header. It also checks unique attempt commits, stale fencing, quota totals and lanes, exclusive ownership, admission occupancy, phase and hold counts, due counts, oldest due time and permit conservation. The healed workload must finish both remaining jobs and advance its enabled monitor within 100 simulated milliseconds. The simulation drives the deterministic state machine, storage and governor directly. Transport behavior is covered separately by the session and process tests.

```sh
cargo test -p takt-sim --locked --test seeds
TAKT_SEED=42 cargo test -p takt-sim --locked --test seeds
cargo test -p takt-governor --locked unrelated_traffic_never_repolls
cargo test -p takt-cluster --locked --test session
```

### Readiness

The release benchmark persists 333,673 PolicyDriven monitors and 10,000 jobs in a fresh directory and reopens that directory using the production Engine. It verifies the fixture and measures the actual Axum route against an empty shard and the loaded shard. The allocation-counter development dependency measures only the request thread. The predicate is measured separately from request construction, routing and response disposal. The route must complete on its first poll. Process-wide instrumentation was replaced after three unrelated allocations appeared in an empty-shard run. A persistent HTTP/1.1 connection measures the additional loopback cost. These timing samples are local measurements.

| Path | Samples | p99 | Maximum | Allocations per request |
| --- | ---: | ---: | ---: | ---: |
| Empty shard, Axum | 10,000 | 1.500 µs | 57.084 µs | 12 / 1,443 B |
| Loaded shard, Axum | 10,000 | 0.625 µs | 10.834 µs | 12 / 1,443 B |
| Loaded shard, loopback HTTP | 1,000 | 83.000 µs | 209.167 µs | Measured separately above |

The predicate made zero allocations in both runs. Total route allocations were exactly 120,000 and 14,430,000 bytes per 10,000 requests at each size. The final program fails if **any** route or loopback sample reaches 1 ms, if the route yields, if the predicate allocates, or if allocation totals differ. A preliminary loopback run overlapping other tests had p99 229.625 µs and a 1.518 ms maximum. The isolated run above passed the stricter maximum check. Host scheduling can affect end-to-end latency even with constant handler work.

### Additional Phase 0 regression measurement

Run the unchanged Phase 0 program on the workspace volume with the following command. It creates and removes its own disposable data directory.

```sh
TMPDIR="$PWD/target" cargo run --release --locked --bin phase0
```

| Measurement | Workspace volume |
| --- | ---: |
| Live RSS after touching all 333,673 monitors | 102.14 MiB |
| 120 QPS WAL | 115 B/round, 1.1104 GiB/day |
| 2,007.21 QPS concurrent snapshot commit p99 | 3.781 ms |
| 5,011.36 QPS concurrent snapshot commit p99 | 3.729 ms |
| Late starts, stalled turns, dropped rounds | 0, 0, 0 |
| Cold process recovery with 10,000 WAL frames | 0.2205 s |

**Storage sensitivity.** The system temporary volume did not consistently meet the separate Phase 0 latency gate. The initial concurrent p99 values were 20.048 and 23.213 ms. Isolating the run and removing redundant deadline accounting still produced 21.468 and 20.411 ms. A further run gave 21.663 and 8.565 ms. The signed baseline at 4970c25 on that volume measured 9.741 and 8.033 ms with one 3.348 ms capture turn. The figures above use the project volume on the same host. No sync barrier, load or timing threshold was relaxed. These observations do not establish a single cause for the variability. Repeat the benchmark on the intended deployment volume.

## Operating the single node

```toml
data_dir = ".data"
grpc_addr = "127.0.0.1:7233"
http_addr = "127.0.0.1:7234"
wal_max_bytes = 1073741824
job_capacity = 100000
dispatch = true

[pools.shared]
concurrency = 8
per_second = 100
burst = 10
acquire_on_charge = true

[pools.shared.circuit]
failure_threshold = 3
initial_delay_ms = 100
max_delay_ms = 10000
```

Save the example as a local TOML file or omit the config argument for loopback defaults. In separate terminals run the daemon and the CLI.

```sh
target/release/taktd --config /path/to/local.toml
target/release/takt-cli inspect
target/release/takt-cli snapshot
curl -fsS http://127.0.0.1:7234/healthz
curl -fsS http://127.0.0.1:7234/readyz
curl -fsS http://127.0.0.1:7234/metrics
```

Top-level scalar settings accept uppercase `TAKT_` environment overrides. `TAKT_CONFIG` selects the file and `TAKT_ENDPOINT` selects the CLI endpoint. For mTLS set `TAKT_TLS_CA`, `TAKT_TLS_CERT` and `TAKT_TLS_KEY` to file paths on each side and use an HTTPS endpoint. Configure separate `TAKT_CONTROL_TOKEN` and `TAKT_WORKER_TOKEN` values for bearer authorization. Plaintext defaults to loopback. External plaintext binds, including HTTP probes, require explicit `--allow-insecure-bind`. Use a protected network for probes. An ephemeral local CA and leaf certificate were used to exercise CLI inspect and snapshot over mTLS. A three-second idle process sample reported 0.0% CPU. The governor has no periodic polling loop.

The CLI waits for publication of a snapshot cut. An empty or already snapshotted shard returns its existing position. SIGINT and SIGTERM stop new dispatches and allow up to 15 seconds for active leases to finish before interruption. Graceful worker drain also works independently of daemon shutdown.
