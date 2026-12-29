# Rust runtime and SDK review

## What changed

Wave A (`fb5a016`) moves shard ownership onto the shared Tokio runtime. Each actor awaits durability while replicated actors continue to process state machine events. Role changes follow Raft metrics. The governor orders lease deadlines in a single queue. The Raft writer reuses its active segment and acknowledges adjacent appends after sync. A node owns its tasks and disk thread joins. See [runtime ownership](architecture.md#runtime-ownership) for shutdown and expiration semantics.

Wave B adds typed session commands, explicit shard routing and an opaque RPC transport. It splits transaction planning, state application, dispatch, streaming and metrics by responsibility. The SDK checks documentation and Debug coverage at compile time. Handler failure events record type information and the discriminant. Formatting an arbitrary application error could expose caller data. Only the daemon installs a tracing subscriber. The CLI uses typed subcommands and validates arguments before connecting.

**Rust source compatibility changed.** Follow the [migration guide](embedded-rust.md#migrating-an-existing-rust-client) for config constructors, exhaustive matches, raw RPC clients, consensus adapters and routing. The wire schema and existing on-disk formats are unchanged.

## Regression evidence

- The Rust workspace passed 104 tests with `PROPTEST_CASES=1024`, including 1,000 single-node and 2,000 HA simulation seeds. The default run skips two large fixtures. The snapshot test and Go console harness exercise them separately below.
- Parallel membership testing exposed a race between leader election and the commit of the new leader's blank entry. The metadata leader waits for application in the same term before reconfiguration. The join, promote, transfer, drain and remove scenario passed 15 runs across five groups of three concurrent tests after the fix.
- Go race tests matched 12 of 12 cancellations across three worker processes. A three-voter SIGKILL test observed a new-term dispatch after 803.829 ms and verified stale completion rejection.
- The lagging voter installed snapshot index 5,563 in 397.088 ms. All three stores with 333,673 monitors produced SHA-256 `5558768c920bf9a273a3d47575e589285f6cda7e5597f15a0094c1382d4e0939`. The digest establishes agreement within this run.
- Strict Clippy, formatting, rustdoc, Go vet, UI type checking, lint, the production build and six UI tests passed. A standalone smoke test exercised CLI inspection, snapshot, readiness, metrics and SIGTERM with trace logging enabled and checked for credential leakage.

## Measurements

Local Apple M4 on macOS. The simulation suite overlapped the HA recovery checks. The following benchmarks ran sequentially after the build and simulation jobs finished. See [method and limits](benchmarks.md) for filesystem cache effects and workload definitions.

| Workload | Result |
| --- | --- |
| 333,673 policy-driven monitors | 117.92 MiB live RSS, 122.45 MiB highest load sample. Fresh process recovery with 10,000 tail frames took 0.2083 s. |
| 120 QPS | 115 logical WAL bytes per round, or 1.1104 GiB/day at the target rate. |
| 2,007.78 and 5,013.91 achieved QPS | Concurrent snapshot commit p99 of 2.805 and 3.746 ms respectively. Zero drops and zero capture turns lasting at least 1 ms. |
| Readiness with a populated shard | Zero predicate allocations. Loopback p99 was 81.666 µs and maximum was 151.375 µs over 1,000 samples. |
| 1 to 16 data shards | 103.22 to 473.72 admissions/s, a 4.589× increase. The daemon reported one slow WAL sync of 94 ms during the scaling test. |
| 16-shard console with 333,673 monitors | A 200-row page took 0.489 ms. The slowest sampled management request was drain at 5.886 ms. Three scrapes verified 3 dashboards, 28 targets and 29 panel metrics. |

The first console run sent drain to node 1 using the metadata leader recorded during startup. It received HTTP 409. All three scrapes showed node 3 leading shard 0 in term 5. The harness now reads topology before each group of leader-specific requests, including after an optional interactive wait. The full rerun required a single drain request to return HTTP 204 within 100 ms. A leadership change between discovery and a write can still produce a conflict.

## Reproduce

Use the repository toolchain and put `promtool` on PATH. Run the commands from the repository root. Keep builds and the simulation suite separate from latency measurements.

```sh
set -eu
make ui-check
cargo fmt --all --check
cargo clippy --workspace --all-targets --all-features --locked -- -D warnings
RUSTDOCFLAGS="-D warnings" cargo doc --workspace --all-features --locked --no-deps
PROPTEST_CASES=1024 TAKT_HA_SEEDS=2000 cargo test --workspace --all-features --locked
cargo build --release --locked --all-features -p taktd -p takt-cli
export TMPDIR="$PWD/target" TAKTD_BIN="$PWD/target/release/taktd"
(cd sdks/go && go vet ./... && go test -race -count=1 -v ./...)
cargo test --release --locked -p takt-cluster --lib phase2a_snapshot -- --ignored --nocapture
cargo run --release --locked --bin phase0
cargo run --release --locked -p takt-cluster --example phase1
(cd sdks/go && TAKT_SCALE=1 go test -race -count=1 -run '^TestShardScaling$' -v)
scrapes=$(mktemp -d "$TMPDIR/scrapes.XXXXXX")
(cd sdks/go && TAKT_CONSOLE="$scrapes" go test -race -timeout 10m -count=1 -run '^TestConsole$' -v)
python3 observability/verify.py "$scrapes"/*.prom
```

## Follow-up review of fb5a016 and caa3f9c

The review traced task ownership and cancellation across the actor, storage and SDK boundaries. Eight new regression tests reproduced failures on the original paths. The fixes cover the following cases.

- A compound [governor](../crates/takt-governor/tests/governor.rs) request could consume a wakeup while waiting for another pool. The first pool now hands capacity to the next waiter. A failed half-open probe rearms existing waiters even when the blocking reason stays the same.
- A completed wait could resume a replacement subscription. The actor matches Tokio task IDs and consumes cancelled joins. The [session pump](../crates/takt-cluster/src/hub/stream.rs) owns registration through disconnect so losing the registration reply cannot strand credits.
- Rolling restarts exposed two server drain timeouts. Node drain now stops new registrations and topology watches, queues final completion acknowledgements and closes idle streams. The [session tests](../crates/takt-cluster/tests/session.rs) check the order of the last acknowledgement and EOF.
- Cancelling embedded shutdown could detach a worker. The SDK keeps the join handle until completion. Remote stop interrupts discovery, route changes interrupt registration and stale discovery responses cannot undo newer redirects. The [worker tests](../crates/takt/src/worker/tests.rs) cover stalled reads and writes during drain. See [shutdown semantics](embedded-rust.md) before retrying unacknowledged work.
- The [Raft writer](../crates/takt-storage/src/raft/log.rs) reserves queue space before collecting entries. The bound is 64 requests per writer and individual sizes vary. Cancellation before admission fails the callback. The writer owns an admitted callback until completion. A blocking snapshot publisher retains the volume lock even if its caller is cancelled.

The [Go deployment fixture](../sdks/go/multi_test.go) registered process cleanup before creating temporary directories. Go runs cleanups in reverse order, so tests could pass while a live writer lost its directory. Cleanup now waits for every child process before the directory is removed.

### Follow-up checks

The commands under [Reproduce](#reproduce) ran on the same local machine. The Rust workspace passed 116 tests including 12 new regressions, with 1,024 proptest cases, 1,000 standalone seeds and 2,000 HA seeds. The rolling restart rerun logged no drain deadline warnings. Formatting, strict Clippy, rustdoc, Go vet and race tests, the CLI smoke test and all six UI tests passed.

- After SIGKILL the next term dispatched in 917.54 ms and in 1,000.10 ms on the final Go rerun. The lagging voter installed snapshot index 5,563 in 397.67 ms. All three replicas agreed on SHA-256 `25c8648c17b06aa2f46b27b0986fb3d8875e64ba01b6d7a5d315bf23b0ef26bc` for 333,673 monitors in this run.
- The standalone benchmark used 117.95 MiB live RSS and sampled up to 122.48 MiB under load. The 120 QPS estimate was 1.1104 GiB/day. Fresh process recovery with 10,000 tail frames took 0.2205 s. Snapshot commit p99 was 2.766 ms at 2,007 QPS and 4.124 ms at 5,014 QPS with zero drops and zero capture turns of 1 ms or more.
- The readiness predicate allocated zero times. Loopback p99 was 75.834 µs over 1,000 requests.
- The final 1-to-16 shard run went from 100.84 to 426.33 admissions/s (4.228×). The console returned 200 monitors in 0.568 ms. The slowest sampled management call took 6.825 ms. Three scrapes verified 3 dashboards, 28 targets and 29 panel metrics. The final Go, console and scaling logs contained no storage writer failures or server drain timeouts.
