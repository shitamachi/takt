# Phase 2b verification

Review candidate for [RFC-0006 §3](rfc/0006-dst-verification-and-migration.md#phase-2b-multi-raft-horizontal-sharding--distributed-governor), based on the accepted Phase 2a revision `120de80`. Phase 3 awaits separate approval.

## Rolling restart fix after `16ac2c6`

An independent review saw `Rpc(Unknown)` during an in-flight Rust `SubmitJob` when a voter stopped. The [routed unary path](../crates/takt/src/routing.rs) now treats `Unavailable` and `Unknown` with an underlying error source as transport failures. Reads and idempotent submissions use the existing jittered backoff, rediscover topology and recompute the shard before replay. The 32-retry limit is unchanged. Other writes refresh the route and return the original failure for reconciliation. A server-supplied `Unknown` without a source returns immediately. Explicit pre-execution redirects retain their previous behavior.

[The daemon](../apps/taktd/src/main.rs) keeps both public servers running during leadership transfer and the existing 15-second engine drain. SIGTERM and SIGINT share this path. A cancellation token then starts graceful shutdown on Tonic and Axum. Both servers have a shared two-second window to complete outstanding responses before the engine closes. A long-lived stream can reach that deadline. A real-socket check against the release daemon observed HTTP/2 GOAWAY with error code 0 on the gRPC port for each signal.

The SDK tests inject a Tonic status backed by `BrokenPipe` into the retry loop and use a loopback discovery service to distinguish refresh from replay. The read and submit cases each make two attempts. An ambiguous upsert refreshes topology and returns after one attempt. A plain `Status::unknown` results in one attempt and no refresh. The daemon regression holds a unary response until the gRPC and HTTP listeners have both stopped accepting connections, then releases it and verifies delivery before shutdown completes.

### Results for this revision

The unchanged [Rust process test](../apps/taktd/tests/multi.rs) passed **10 consecutive runs** across 30 individual voter restarts with 546 successful submit/read pairs and no failed requests. Each run also required a completed compound job after the last restart. Counts below exclude the additional run in the workspace suite.

| Runs | Temporary storage | Successful submit/read pairs per run | Failures |
| --- | --- | --- | ---: |
| 1–5 | Workspace target directory | 59, 58, 53, 55, 59 | 0 |
| 6–10 | Host default | 51, 53, 55, 52, 51 | 0 |

- Formatting, strict workspace Clippy and the locked release build passed. The locked all-feature workspace run passed 89 tests with `PROPTEST_CASES=1024`. The packet trace, 1,000 single-node seeds and 2,000 multi-node joint-fault seeds passed in 124.80 s.
- The separately selected three-store snapshot test replicated 333,673 Monitors in 42.144 s. InstallSnapshot reached index 5,563 in 328.905 ms. All replicas and the reopened store matched SHA-256 `a2aeced434d057e2270206f0ef09582730a156b65046c0d2bb0a52bd4c9aec4d`.
- Go vet and the full Go race suite passed. The 16-shard roll completed 284 submissions and 284 strong reads with zero failures and retained all 16 Monitors. The single-shard SIGKILL test observed dispatch in 845.726 ms. The Governor test completed all 64 jobs with peak concurrency 2 and rejected 128 invalid combinations.
- The separately enabled Go race scaling test ran against three release daemons on the same host. Leader counts were 6 / 5 / 5. Single-shard throughput was 99.51 jobs/s and 16-shard throughput was 419.51 jobs/s, a 4.216× increase.

### Rolling restart reproduction

Run from the repository root. The first loop overrides the temporary directory for each invocation. The second inherits the normal environment.

```sh
set -e
cargo fmt --all --check
cargo clippy --workspace --all-targets --all-features --locked -- -D warnings
cargo test --locked -p takt --lib routing::tests
cargo test --locked -p taktd --bin taktd shutdown_stops_accepting
for i in 1 2 3 4 5; do
  TMPDIR="$PWD/target" cargo test --locked -p taktd --test multi -- --nocapture
done
for i in 6 7 8 9 10; do
  cargo test --locked -p taktd --test multi -- --nocapture
done
cargo build --workspace --release --all-features --locked
export TMPDIR="$PWD/target" TAKTD_BIN="$PWD/target/release/taktd"
PROPTEST_CASES=1024 cargo test --workspace --all-features --locked
cargo test --release --locked -p takt-cluster --lib phase2a_snapshot -- --ignored --nocapture
(cd sdks/go && go vet ./... && go test -race -count=1 -v ./...)
(cd sdks/go && TAKT_SCALE=1 go test -race -count=1 -run '^TestShardScaling$' -v)
```

## Review fixes after `7602aa1`

The original measurements follow this section for comparison. Use the [reproduction commands](#reproduction) below for the complete suite.

| Finding | Change and verification |
| --- | --- |
| P0-1, OpenMetrics | [The exporter](../crates/takt-cluster/src/metrics.rs) stores HELP, TYPE and samples separately for each family. Only the node registry exports build and pool gauges. It also records Worker and Governor ingress and acquisition latency. In Multi-Raft, RPC counters and durations use numeric shard labels on Control, including shard 1, and `shard="node"` on node-wide ingress. The single-shard label set stays unchanged. The [HTTP regression](../crates/takt-cluster/src/metrics/tests.rs) checks order, unique headers, unique series, EOF, shard 0 and service samples. |
| P0-2, redirects | The [Rust SDK](../crates/takt/src/routing.rs) records a redirect under the advertised shard ID. A guess of 1 followed by a hint for 13 preserves the original route for 1 and forces rediscovery before the next routed attempt. Worker streams only accept hints for their registration. Rust callers destructuring `Error::NotLeader` must include `shard_id` or use `..`. |
| P0-2, affinity | [Placement and validation](../crates/takt-cluster/src/ha/pools.rs) share the effective HRW key. Different pools require one explicit nonempty affinity group and one owner. Tests cover two ungrouped pools on the same owner, a pool name equal to another pool's group, and valid shared affinity. |
| P1-3, remote reservations | The [dispatch path](../crates/takt-cluster/src/hub.rs) freezes the delta before waiting. It pumps apply and snapshot events on the shard thread, then checks the base term and index, leadership and deadline. A delayed reply in the regression depends on completing a real state-machine apply and snapshot. Both finish, and the superseded plan is discarded. Only remote declared and acquire-on-charge owners receive Reserve. CloseLease uses the same peers. With an unused remote pool, 64 due Monitors on shard 1 shared Raft index 66 in the Go race run. |
| P1-4, voter removal | [Membership preflight](../crates/takt-cluster/src/ha/directory.rs) requires a strict majority of healthy remaining voters in every group before issuing any edit. It repeats the check after probing peers. Missing descriptors and learners cannot contribute to quorum. In a separate three-process run, node 2 drained and node 3 went offline. Removing 2 was rejected, all four groups kept voters 1, 2 and 3, and strong inspection succeeded on all three data shards. The check cannot prevent subsequent failures. |
| P2, counters and CLI | Owner validation runs inside the measured RPC. [TestMultiOwner](../sdks/go/multi_test.go) checks the actual scrapes for a redirect, 128 InvalidArgument responses, Worker registration and 64 successful observations for one pool. [CLI administration](../apps/takt-cli/src/main.rs) follows one matching, allow-listed redirect for transfer, join, drain or removal. SDK tests cover the one-hop limit on both metadata and data groups and reject mismatched hints. Ambiguous failures are returned to the caller. |

A separate 16-shard CLI run exercised inspect, snapshot, transfer and a fourth node joining, draining and leaving. Prometheus v0.303.0's `model/textparse.NewOpenMetricsParser` consumed live scrapes from all three remaining replicas through EOF, with 1,063 / 1,089 / 1,089 series. The parser ran outside the repository and adds no product dependency.

### Verification after fixes

The two isolated release trials used the same three-process, 1,600-job [workload](#original-phase-2b-throughput) as the original submission. The 16 data leaders split 6 / 5 / 5 both times.

| Trial | 1 shard, jobs/s | 16 shards, jobs/s | Speedup |
| --- | ---: | ---: | ---: |
| 1 | 96.88 | 410.84 | 4.241× |
| 2 | 98.38 | 423.63 | 4.306× |

- Formatting, strict Clippy, the locked release build and the embedded example passed. With `PROPTEST_CASES=1024`, 86 Rust tests passed, including the Rust rolling restart. The DST suite ran the packet trace, 1,000 single-node seeds and 2,000 joint-fault seeds in 132.74 s.
- The only ignored Rust test passed separately. It replicated 333,673 Monitors in 42.381 s, observed InstallSnapshot through index 5,563 in 339.001 ms and verified the same SHA-256 on all replicas and after reopening the installed store. The digest was `e956bb865726d32717bb69cc29325a8978c0f190b6dea87a778691844e8fc410`.
- Go vet and the full Go race suite passed. The live 16-shard roll completed 256 submissions and 256 strong reads with zero failures. All 16 Monitors survived, with 64 callbacks. All 64 compound jobs completed with peak occupancy 2 of 2, full final capacity and zero waiters. The single-shard SIGKILL test resumed dispatch in 899.265 ms.
- Phase 1 had zero readiness predicate allocations. The loaded and empty route allocation counts were identical. Loopback HTTP p99 was 75.667 µs and maximum latency was 197.208 µs over 1,000 requests.

The extra Phase 0 check failed the zero-stall gate on the first two runs and passed on the third. Each failure involved one turn over 1 ms at 2,000 QPS. All three recorded zero drops. The timing measures elapsed time for a snapshot start or pump and does not isolate the cause. All three runs used the same release binary, workspace volume and unchanged thresholds. This revision does not modify `takt-core`, `takt-storage` or the benchmark.

| Phase 0 run | Live RSS, MiB | Logical GiB/day | Cold restart, s | Snapshot p99, ms at 2k / 5k | Longest turn, ms at 2k / 5k | Result |
| --- | ---: | ---: | ---: | --- | --- | --- |
| 1 | 102.31 | 1.1104 | 0.2102 | 7.811 / 3.720 | 1.563 / 0.129 | Failed |
| 2 | 117.92 | 1.1104 | 0.2040 | 3.748 / 3.624 | 4.291 / 0.068 | Failed |
| 3 | 94.20 | 1.1104 | 0.2080 | 2.938 / 3.565 | 0.130 / 0.092 | Passed |

### Focused reproduction

Use the release build and environment variables in [Reproduction](#reproduction).

```sh
cargo test --locked -p takt --lib routing::tests
cargo test --locked -p takt-cluster --lib multi_scrape
cargo test --locked -p takt-cluster --lib ha::pools::tests
cargo test --locked -p takt-cluster --lib ha::directory::tests
(cd sdks/go && go test -race -count=1 -v -run '^Test(MultiOwner|UnusedRemotePoolKeepsMonitorBatch)$')
```

## Original Phase 2b throughput

The [release benchmark](../sdks/go/multi_test.go) starts three real `taktd` processes for each configuration. Every group has three voting replicas. The nodes use separate directories on the same physical workspace volume on an Apple M4 running macOS arm64, Rust 1.100.0 and Go 1.27.4. Peer traffic uses mTLS on loopback. Public traffic uses local plaintext. The measurements characterize this host, disk and workload. They do not predict scaling across physical hosts.

Each run uses the same seeded Go client, 16 concurrent submitters, 100 distinct jobs per submitter, durable acknowledgement, forwarding disabled and no executing Worker. Timing starts after discovery and successful strong reads on each data group and ends after the last response. The test rejects duplicates, wrong returned shard IDs, any failed submission, a leader count outside 5–6 per node for 16 shards, and a speedup at or below 2.5×. Shard 0 is excluded from the leader counts. This measures aggregate SubmitJob throughput. Execution and Governor contention are tested separately.

| Run | 1 shard, jobs/s | 16 shards, jobs/s | Ratio | Initial data leaders |
| --- | ---: | ---: | ---: | --- |
| 1 | 98.53 | 438.35 | 4.449× | 6 / 5 / 5 |
| 2 | 99.10 | 437.63 | 4.416× | 6 / 5 / 5 |

Early measurements of 1.43× and 1.34× missed the gate. Replacing and syncing each replica's metadata file on every commit serialized too much I/O on the shared device. Multi-Raft now batches commit-position syncs within each node. Two isolated development runs measured 101.31 → 413.19 and 100.11 → 408.59 jobs/s. The table uses the final binary and harness. A 4.84× run overlapped another test and was excluded.

## Original live verification

- **Go, 16 data shards.** [TestMultiOwner](../sdks/go/multi_test.go) independently calculates seeded XXH3 scores and verifies both co-located pools resolve to node 1. An RPC to node 2 returns a binary redirect for shard 13. The 64 concurrent jobs release a declared resource on node 3, acquire both scoped pools on node 1 and report both tickets. Peak concurrent holders reached 2 against a limit of 2, all 64 jobs succeeded, and all replicas finished with full capacity and zero waiters. All 128 invalid batches were rejected, covering a different owner and a different explicit affinity on the same owner.
- **Go rolling restart.** The same Client and Worker stayed active while each voter received SIGTERM, exited, reopened its relative data directory and caught up before the next restart. The race run completed 231 submissions and 231 strong reads with zero application failures. All submitted jobs reached success. The test observed 64 Monitor callbacks, checked all 16 Monitors locally on each restarted replica and read all 16 again through the routed Client. No Monitor was lost.
- **Startup condition.** An early race run issued an owner probe and a non-idempotent upsert before all voters had applied the first topology. Both returned Unavailable. The harness now waits for matching published epochs and a strong read from each data group before starting load. It retains the failure assertions during the roll. Two further rolling trials completed 285 and 275 submit/read pairs. Each retained all 16 Monitors.
- **Isolation.** TestCrossShardEmit sends a valid local child followed by a remote child over a live Worker stream. The server returns `INVALID_ARGUMENT` with `cross-shard mutation rejected`. Both strong reads return NotFound.
- **Rust, three data shards.** The [process test](../apps/taktd/tests/multi.rs) checks twelve submissions spanning all three shards, rejects a cross-affinity acquisition, reports compound grants, and submits and reads continuously through all three restarts. A focused rerun completed 59 submit/read pairs during the roll. A final compound job checks the original Worker after the roll. The test uses local loopback and forces frequent snapshots.
- **Membership.** The [four-node integration test](../crates/takt-cluster/src/ha/tests.rs) adds a learner, promotes it across all four Raft groups, transfers leadership to it, drains and removes it. A separate CLI smoke run inspected shard 3, snapshotted shard 2, moved shard 3 from node 3 to node 2, and added, drained and removed node 4. The HTTP probe returned 200 and one metrics family for Raft term contained shard labels 0 through 3.

## Implementation and boundaries

[Shard 0](../crates/takt-cluster/src/ha/directory.rs) commits topology through the same overlay, WAL and snapshot machinery as other groups. Its leader publishes a monotonically increasing epoch, node health and placement. Per-group leader and term hints can lag elections. ReadIndex protects strong reads and duplicate submission confirmation. Eventual reads use the local replica. Non-leaders redirect streams and support a single optional forwarding hop for unary Control calls. A background task combines per-shard metrics. The readiness predicate reads atomics and requires an applied topology, local eligibility and joined groups.

[Every shard](../crates/takt-storage/src/raft/log.rs) has a distinct storage identity, WAL, vote and purge metadata, snapshot directory and state machine. For example, shard 0 uses `shards/shard-00000000/`. The [node-local position journal](../crates/takt-storage/src/raft/positions.rs) holds 52-byte identity, term, index and CRC32C records. WAL entries are synced first. Commit-position requests wait for the writer's sync. It compacts at 8,192 records via atomic replacement. Recovery truncates an incomplete final record, fails closed on a full bad checksum and merges positions before WAL validation. SimDisk tests exercise all 51 partial record lengths, failed sync and corruption. Keep the entire node directory together during recovery. Both sides of InstallSnapshot now resolve an absolute shard snapshot directory. A relative-path regression verifies the published inode.

The [server and Rust SDK](../crates/takt-proto/src/route.rs) and [Go SDK](../sdks/go/sharding.go) use `XXH3_64(UTF8(shard_key or original ID)) % total_shards + 1`. Supply the same key for associated entities, reads, cancellation, quotas and exclusivity. Numeric selectors on data operations default to 1. Bulk IDs without keys refer to the selected shard. There is no cross-shard transaction. Shard count is fixed at bootstrap. Use a fresh cluster and an explicit migration to change it.

Configure all advertised client endpoints as seeds. The SDKs restrict redirects to these addresses. Use Rust `RemoteClient::connect_seeds`, `RemoteWorker::seeds` or configured TLS endpoints, and Go `Config.Seeds`. Rust `control()` remains a raw stub. Use `routed()` for typed routing. Workers open one direct stream per data shard, each with its own credits, cancellation state, topology watch and reconnect backoff. Reads and idempotent submissions can retry ambiguous transport failures. Other mutations require reconciliation. Explicit pre-execution redirects permit retry.

[Governor placement](../crates/takt-cluster/src/ha/pools.rs) uses the largest seeded XXH3-64 score on the affinity group or pool name among healthy, non-draining nodes. The node ID is the seed and the smaller ID wins a tie. The leader registers the complete fencing token and lease ID with relevant owners before dispatch. Compound checks and debits run on one owner. Tickets and limits are volatile. Closing a lease signals peers and local deadlines bound cleanup after a lost notification. Owner changes can reset buckets and interrupt outstanding grants. The contention result applies to stable placement. It does not establish a globally durable rate ceiling across simultaneous partitions or owner loss.

## Configuration and CLI

Omitting `[cluster]` selects standalone. An omitted shard count or `total_shards=1` retains static HA and its existing disk identity. Rust struct literals for `ClusterConfig` need the new `total_shards` and `join_only` fields and `Member` needs `zone`. Existing TOML files can omit all three. Multi-Raft accepts 2–128 data shards with 3–15 bootstrap members. Use the same cluster ID, count, budgets, member list and pool definitions on all founders. Initial leadership rotates through sorted voter IDs from the bootstrap node. Elections and transfers can subsequently change the balance.

Example for voter 1 in a local test. For voters 2 and 3 change the node ID, data directory, listen address and public ports to match the member list. Give each process a distinct HTTP port.

```toml
grpc_addr = "127.0.0.1:7233"
http_addr = "127.0.0.1:8081"
data_dir = "./replica-1"

[cluster]
cluster_id = "local"
node_id = 1
bootstrap_node = 1
total_shards = 16
listen = "127.0.0.1:7420"
forwarding = false
members = [
  { id = 1, client_addr = "127.0.0.1:7233", raft_addr = "127.0.0.1:7420", zone = "a" },
  { id = 2, client_addr = "127.0.0.1:7234", raft_addr = "127.0.0.1:7421", zone = "b" },
  { id = 3, client_addr = "127.0.0.1:7235", raft_addr = "127.0.0.1:7422", zone = "c" }
]

[pools.left]
affinity_group = "joint"
concurrency = 2
acquire_on_charge = true

[pools.right]
affinity_group = "joint"
concurrency = 2
acquire_on_charge = true
```

Each node multiplexes all Raft groups on one internal listener, default port 7420. Use separate peer and public trust roots, TLS and local volumes as in the [Phase 2a deployment notes](phase2a.md). Configure `cluster.tls_ca`, `cluster.tls_cert` and `cluster.tls_key` for peer mTLS. For HTTPS clients the CLI reads `TAKT_TLS_CA`, `TAKT_TLS_CERT`, `TAKT_TLS_KEY` and the optional `TAKT_CONTROL_TOKEN` from the environment. Keep HTTP probes private.

```sh
target/release/taktd --config node.toml
# In another terminal after all voters are up
export TAKT_ENDPOINT=http://127.0.0.1:7233,http://127.0.0.1:7234,http://127.0.0.1:7235
target/release/takt-cli topology
target/release/takt-cli shard status --shard 0
target/release/takt-cli inspect --shard 3
target/release/takt-cli snapshot --shard 2
target/release/takt-cli transfer-leadership --shard 3 --node 2
# Start node 4 with join_only=true and all four endpoints in its member list
export TAKT_ENDPOINT="$TAKT_ENDPOINT,http://127.0.0.1:7236"
target/release/takt-cli node join --node 4 --client 127.0.0.1:7236 --raft 127.0.0.1:7423 --zone d --voter
target/release/takt-cli node drain --node 4
target/release/takt-cli shard status
# Wait until node 4 leads no group
target/release/takt-cli node remove --node 4
```

Omit `--voter` to add a learner. Repeat the join with `--voter` to promote it. Keep the original bootstrap configuration on founders. Use `join_only=true` for additional nodes so they never initialize independent groups. Keep stable node IDs and addresses. Update SDK seed lists before routing work to new members. Membership edits commit one group at a time with metadata last. Inspect the topology and retry the same operation after partial failure. Stop a removed node and retire its data directory. For normal rolling restarts, SIGTERM transfers leadership and drains streams. Preserve the node directory and wait for catch-up before advancing to the next voter.

## Original regression evidence

- `make generate` reproduced both Go bindings byte for byte. Formatting, strict workspace Clippy, the locked release build, Go vet and the Go race suite passed. The locked all-feature run with `PROPTEST_CASES=1024` passed 79 Rust tests. The only ignored test passed separately at release scale. The embedded dispatch, Governor, exact cancellation, drain and restart example passed.
- The seed suite passed 1,000 single-node seeds, 2,000 three-node joint-fault seeds and the packet trace in 132.74 s. These are the Phase 1 and Phase 2a simulations. The new multi-shard scenarios run in real processes.
- **Phase 2a.** The Go race test observed the first higher-term dispatch 919.420 ms after SIGKILL. All four late completions were fenced. The large three-store test replicated 333,673 Monitors in 46.265 s and observed InstallSnapshot through index 5,563 in 337.180 ms. All replicas and the reopened store matched SHA-256 `37476e9ebbe94d58f219ac89b49374469d1f9a287f7a27eb1062929a5d3992e6`. This run overlapped the regression suite.
- **Phase 0.** With 333,673 Monitors, live RSS was 117.98 MiB and the highest load sample was 122.48 MiB. At 120 QPS the WAL used 115 logical bytes per round or 1.1104 GiB/day. Cold recovery including 10,000 tail frames took 0.1981 s. At 2,006.12 and 5,015.58 QPS the concurrent snapshot commit p99 was 3.191 and 3.674 ms respectively. Both runs recorded zero dropped work and zero capture turns of at least 1 ms.
- **Phase 1.** The readiness predicate allocated nothing. The empty and loaded routes both allocated 120,000 times across 10,000 calls. Loaded Axum maximum latency was 9.833 µs. Loopback HTTP p99 was 90.375 µs and the maximum was 180.625 µs over 1,000 requests.

## Reproduction

Run in the repository root. Use the release daemon for the Go tests. Run timed workloads separately. The workspace suite includes the seed tests. The large snapshot and scaling tests require explicit selection.

```sh
make generate
git diff --exit-code -- sdks/go/gen
cargo fmt --all --check
cargo clippy --workspace --all-targets --all-features --locked -- -D warnings
cargo build --workspace --release --all-features --locked
export TMPDIR="$PWD/target" TAKTD_BIN="$PWD/target/release/taktd"
PROPTEST_CASES=1024 cargo test --workspace --all-features --locked
cargo run --locked -p takt --example embedded
cargo test --locked -p taktd --test multi -- --nocapture
cargo test --release --locked -p takt-cluster --lib phase2a_snapshot -- --ignored --nocapture
(cd sdks/go && go vet ./... && go test -race -count=1 -v ./...)
(cd sdks/go && TAKT_SCALE=1 go test -count=2 -run '^TestShardScaling$' -v)
cargo run --release --locked --bin phase0
cargo run --release --locked -p takt-cluster --example phase1
```
