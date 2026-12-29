# Phase 2a verification

Review candidate for [RFC-0006 §3](rfc/0006-dst-verification-and-migration.md#phase-2a-native-distributed-ha--single-shard-3-node-raft-cluster). One data shard, ID 1, runs on one or three static voters. The Governor is local to the serving leader. Metadata Raft, dynamic membership, additional shards and distributed pool ownership remain out of scope.

## Results

The test host was an Apple M4 on macOS 27.3.1 with Rust 1.100.0 and Go 1.27.4. The timing results apply to this host and its workspace volume.

| Gate | Evidence |
| --- | --- |
| SIGKILL under load | 10 consecutive trials with three release `taktd` processes, internal mTLS and the Go race detector. First new-term dispatch took 833.307–987.574 ms, below 3 s in every trial. |
| Committed prefix and fencing | Each trial completed all 12 acknowledged jobs plus a 13th submitted during failover. All 40 late completions across the ten trials returned `FAILED_PRECONDITION`. |
| Lagging replica | 333,673 monitors in 5,562 batches, replicated in 40.606 s. InstallSnapshot through index 5,563 took 430.314 ms including third-node startup and metrics observation. Three digests matched and the installed store survived restart. |
| Joint faults | 2,000 seeds, 0 through 1,999. Every seed runs three OpenRaft instances, crashes a Worker, isolates and crashes the leader, tears an append, repairs a divergent log or installs a snapshot, then rolls another voter. |
| SDKs | The original Go Client and Worker remain running throughout SIGKILL. The Rust remote integration test transfers leadership with an active handler, observes re-dispatch, cancels and drains. |

### Process test

[The Go harness](../sdks/go/ha_test.go) generates a temporary peer CA and a dual-use leaf certificate, creates three directories and binds distinct loopback listeners. It exercises discovery, epoch headers, Worker and Governor redirects, follower-local reads, one-hop Control forwarding and refusal of a second hop. Four handlers block under the first term while eight jobs wait. The timer starts immediately before sending SIGKILL and ends inside the first callback under a higher term. New sessions replay all four stale completions. The harness also waits for every job to succeed and the worker to drain. Fencing protects committed outcomes. External handler effects still require idempotency.

During repeated live tests an earlier build stalled with commit index 39 and applied index 38. The shard owner was waiting for its own apply callback after exhausting its outer Tokio task's cooperative polling budget. The synchronous wait on this dedicated OS thread now polls only the acknowledgement, role changes, shutdown and ordered machine events outside that budget. A [160-write regression](../crates/takt-cluster/src/ha/tests.rs) exercises one uninterrupted turn and restarts from its WAL. A separate preliminary trial took 4.385 s to dispatch. The final configuration uses a 60 ms heartbeat, randomized 220–450 ms election timeout, pre-vote and capped jittered SDK retry delays. The ten trials above use this configuration.

### Snapshot and replay

[The scale test](../crates/takt-cluster/src/ha/tests.rs) runs three independent engines in one process using production loopback gRPC, local WAL files and separate snapshot directories. Only voters 1 and 2 start initially. The leader commits 333,673 PolicyDriven monitors in batches of up to 60 via the shard owner, takes a snapshot and waits for purge. The empty third voter starts only after the prefix is gone. The test requires an observed InstallSnapshot, matching index and monitor count, and equal SHA-256 digests on all three replicas. It reopens the installed store, repeats the digest check and transfers leadership.

The digest covers the serialized cut header using the last committed clock, followed by sorted single-record postcard chunks with little-endian 64-bit length prefixes. Compare digests within one run because the replicated clock changes between runs. The hash for the recorded run was `13766563a69f91336a9c891649d17626ea8a9f1a2a4ee876e6e598d47fb2a92c`. Full scans and sorting here run only in tests.

### Deterministic fault suite

[The simulator](../crates/takt-sim/tests/seeds/ha.rs) uses one paused Tokio runtime per independent range, manual elections and heartbeats, per-link seeded random streams, and [SimDisk](../crates/takt-storage/src/sim.rs) for Raft journals. The seed determines the fault schedule, candidate, entities, timing inputs, torn byte count and link behavior. The runtime drives virtual timers while the actual WAL owners run on OS threads. Wall-clock execution duration and OS thread scheduling are outside the replay contract. Snapshot files use disposable local storage. A separate packet trace asserts reproducible loss, duplication and arrival reordering.

1. Each applied prefix is compared with a shared canonical hash history for shard 1. Fresh WAL replays check every prefix through the acknowledged boundaries. Every 50th seed forces a snapshot install and replays the installed snapshot plus two subsequent entries.
2. An isolated leader cannot complete ReadIndex or acknowledge its minority suffix. A torn subsequent frame survives the power cut. The replacement leader commits a blank and resolves the inherited attempts. Both surviving replicas replay the committed prefix.
3. Stale and duplicate completions are rejected. Accepted attempts are unique per entity.
4. Each state transition checks quota totals and lane limits, exclusive ownership, admission occupancy, due counts, phases and monitor conditions against scans. A Worker loses a live Governor permit and usage returns to zero.
5. After healing, the restarted replicas catch up and another monitor period commits. All jobs must succeed, active leases must drain and every replica must agree within ten simulated seconds.

## Reproduction

Run from the repository root. Use separate runs for timing measurements. The workspace test includes all 2,000 HA seeds by default. The scale test is explicitly selected below.

```sh
make generate
git diff --exit-code -- sdks/go/gen
cargo fmt --all --check
cargo clippy --workspace --all-targets --all-features --locked -- -D warnings
TMPDIR="$PWD/target" PROPTEST_CASES=1024 cargo test --workspace --all-features --locked
cargo build --workspace --release --all-features --locked
cargo run --locked -p takt --example embedded
TMPDIR="$PWD/target" cargo test --release --locked -p takt-cluster --lib phase2a_snapshot -- --ignored --nocapture
TMPDIR="$PWD/target" cargo test --release --locked -p takt-sim --test seeds multi_node_faults -- --nocapture
TAKT_HA_START=50 TAKT_HA_SEEDS=1 cargo test --locked -p takt-sim --test seeds multi_node_faults -- --nocapture
(cd sdks/go && go vet ./... && TAKTD_BIN="$PWD/../../target/release/taktd" go test -race -count=1 -v ./...)
(cd sdks/go && TAKTD_BIN="$PWD/../../target/release/taktd" go test -race -count=10 -run '^TestLeaderKill$' -v)
TMPDIR="$PWD/target" cargo run --release --locked --bin phase0
TMPDIR="$PWD/target" cargo run --release --locked -p takt-cluster --example phase1
```

The locked all-feature run passed 66 tests with 1,024 proptest cases configured. Its one ignored scale test passed separately. Formatting, Clippy with warnings denied, release build, embedded dispatch and restart, Go vet and the complete Go race suite passed. The full Go suite observed 942.652 ms from kill to re-dispatch in addition to the ten targeted trials.

## Single-node regression

The Phase 0 and Phase 1 programs ran separately after the simulation suite. The 333,673-monitor fixture used 117.91 MiB RSS after touching the entire index. The highest reported load sample was 122.34 MiB. The logical WAL cost at 120 QPS was 115 bytes per round or 1.1104 GiB/day. A fresh process restored the snapshot and 10,000 tail frames in 0.1999 s.

| Target QPS | Actual QPS | Commit p99 | Concurrent snapshot p99 | Late starts / stalled turns / dropped rounds |
| ---: | ---: | ---: | ---: | ---: |
| 120 | 120.48 | 2.115 ms | No concurrent snapshot | 0 / — / — |
| 2,000 | 2,006.24 | 2.654 ms | 2.719 ms | 0 / 0 / 0 |
| 5,000 | 5,014.47 | 3.002 ms | 3.030 ms | 0 / 0 / 0 |

The readiness predicate made zero allocations. Both empty and loaded Axum routes allocated 14,430,000 bytes in 120,000 allocations over 10,000 requests. The loaded fixture contains 333,673 monitors and 10,000 jobs. All samples met the 1 ms maximum.

| Phase 1 probe | Samples | p99 | Maximum |
| --- | ---: | ---: | ---: |
| Empty Axum | 10,000 | 1.166 µs | 15.000 µs |
| Loaded Axum | 10,000 | 0.583 µs | 4.917 µs |
| Loaded loopback HTTP | 1,000 | 85.666 µs | 153.458 µs |

These are standalone regression measurements. The replicated path waits for a majority and has separate storage and latency costs. The Phase 1 suite also runs its original 1,000 single-node fault seeds.

## Running a static cluster

Omit `[cluster]` to keep standalone storage and LocalConsensus. EmbeddedEngine continues to use this mode. For one Raft voter use just the first member below. Give every node a fresh private data directory. Keep cluster ID, sorted membership, bootstrap choice, admission settings and pool policies consistent. The persisted identity binds the cluster, member map, bootstrap choice, local ID and admission configuration. Never reuse standalone storage or reinitialize a lost bootstrap volume as a fresh cluster while other voters survive.

```toml
data_dir = "./replica-1"
grpc_addr = "127.0.0.1:7233"
http_addr = "127.0.0.1:7234"

[cluster]
cluster_id = "example"
node_id = 1
bootstrap_node = 1
listen = "127.0.0.1:7420"
forwarding = true
snapshot_logs = 10000
members = [
  { id = 1, client_addr = "127.0.0.1:7233", raft_addr = "127.0.0.1:7420" },
  { id = 2, client_addr = "127.0.0.1:7243", raft_addr = "127.0.0.1:7421" },
  { id = 3, client_addr = "127.0.0.1:7253", raft_addr = "127.0.0.1:7422" },
]
```

Start each process with `target/release/taktd --config node-N.toml`. On nodes 2 and 3 change the data directory, node ID, public gRPC address, HTTP port and Raft listener to match the table. For example use HTTP ports 7244 and 7254. Only the designated fresh voter calls initialize. One node alone in a three-voter cluster cannot serve writes.

- The internal default is loopback port 7420. Off loopback, set `cluster.tls_cert`, `cluster.tls_key` and `cluster.tls_ca` to PEM file paths. Peer certificates need server and client usage and a SAN matching the advertised host. Use a separate trust root for the public listener, with top-level `tls_cert`, `tls_key` and `tls_ca`. Keep HTTP local or explicitly isolate it behind a trusted proxy. Keep credentials out of configs checked into source control.
- For Kubernetes use three StatefulSet replicas with parallel pod management, stable per-pod DNS through a headless Service with `publishNotReadyAddresses`, and one local SSD claim per ordinal via `volumeClaimTemplates`. Place voters on separate nodes. Never mount one writable PVC on multiple pods. Use a separate client Service for discovery and allow direct connections to each advertised endpoint. Mount individual credentials and settings per ordinal. Roll one pod at a time and wait for catch-up before continuing. SIGTERM requests a transfer before the bounded drain and shutdown. The verification used local processes, with no Kubernetes deployment.
- Rust accepts URI seeds through `RemoteClient::connect_seeds` and `RemoteWorker::seeds`. Use `with_endpoints` for configured tonic TLS endpoints. High-level calls and `routed()` follow redirects. `control()` retains the original raw stub for explicit routing. Go accepts `Config.Seeds` as host and port pairs. Configure all advertised client endpoints since SDKs restrict credential forwarding to known seeds. Both workers watch topology and re-register directly. An ambiguous transport failure permits replay of reads and idempotent submissions only. Other writes require caller reconciliation.
- `GetTopology` and `WatchTopology` expose the static map and term-based epoch. The public response header is `x-takt-topology-epoch`. Followers use `FAILED_PRECONDITION` and `takt-redirect-bin`. Control forwarding accepts one hop. Linearizable reads require ReadIndex. Eventual reads use the local applied state.
- Each leader waits for its current-term blank to apply, then submits recovery commands in batches of up to 64 from the active index before serving. No resource ticket migrates. The sole owner keeps processing ordered apply and snapshot events during quorum waits. The WAL thread persists votes and purge markers atomically. Snapshot transport streams 256 KiB chunks and checks offsets, compressed bytes and decoded contents before publishing.
- `/readyz` reads atomic state. In HA mode `/metrics` uses a pre-rendered local snapshot refreshed every 100 ms. Check `takt_shard_role`, `takt_raft_term`, `takt_raft_commit_index`, `takt_raft_applied_index`, `takt_raft_purged_index`, `takt_raft_snapshot_index` and `takt_raft_snapshot_installs`. Readiness and metrics make no consensus request.

## Review follow-up to `cb21ae7`

This revision covers the seven findings on the single-shard candidate. The earlier measurements above describe the original submission. Use the same reproduction commands for the current revision.

### Changes and focused regressions

- **P0-1** — The [snapshot builder tests](../crates/takt-storage/src/raft/machine/tests.rs) cover early drop, competing builders, file creation failure, a lost chunk and cancellation during blocking compression. Each cut has an owner generation. A late capture or abort cannot touch a newer generation. Rebuilding at the same log position produces distinct nonempty IDs. A legacy manifest also reopens under its original integrity binding.
- **P0-2** — Both workers start watching after successful registration and reset their reconnect delay. The Session RPC reports invalid credentials. Watch errors leave a healthy session running. Temporary disconnects retry with jitter. Only an accepted route to a different leader initiates a switch. The [Rust tests](../crates/takt/tests/remote.rs) and [Go tests](../sdks/go/ha_test.go) exercise wrong tokens, completion and cancellation against standalone services with seeds. The [scripted Go stream](../sdks/go/routes_test.go) injects Unavailable, EOF, same-leader and stale updates, three terminal watch errors and a genuine change of leader.
- **P1-3** — The [Control test](../crates/takt-cluster/src/ha/tests.rs) counts zero ReadIndex calls for fresh submission, cancellation, dispatch control, snapshot triggering and eventual reads. A strong read and a duplicate submission each use one. A duplicate also requires stable leadership across the lookup and confirmation. Forwarding enforces the public input and output limits, supplies a default gRPC timeout and bounds the local wait to five seconds. A listener that accepts no HTTP/2 traffic exercises this deadline. The test checks ingress RPC counters for both that timeout and a refused second hop.
- **P1-4** — HA readiness starts closed even when the actor has started. Tests require 503 before election and 200 after joining. Standalone readiness retains the actor-only check.
- **P1-5** — The follower streams into a named `.pending` file in its own shard snapshot directory, verifies it and publishes it by rename. A Unix regression compares the pending and published inode numbers.
- **P2** — The WAL owner tracks segment sizes incrementally across recovery, rotation, conflicting suffix truncation and purge. HA publishes `takt_wal_bytes_used` including segment headers, `takt_wal_written_bytes_total` for synced frames and `takt_wal_fsync_duration_seconds` for append syncs. Tests check all three metrics and zero usage after a full purge. Endpoint tests allow Pod DNS with TLS configured and require both listener and peer to use loopback for plaintext. The process suite exercises real peer mTLS.

### Snapshot compatibility

OpenRaft 0.10.2 removed the public `SnapshotMeta.snapshot_id` field. Its reserved serde slot always encodes an empty string. [Takt ImageMeta](../crates/takt-storage/src/raft/machine.rs) owns the build ID, combining term, index and a random suffix. It participates in the integrity check, filename, durable manifest and private InstallSnapshot header. This build can recover the previous on-disk format. Use matching versions on the three voters for snapshot transfers because the private header changed. Public protobuf contracts are unchanged.

### Focused reproduction

The Go command uses the release binary built in the reproduction section above.

```sh
cargo test --locked -p takt-storage --lib raft::
cargo test --locked -p takt-cluster --lib
cargo test --locked -p takt --test remote
(cd sdks/go && TAKTD_BIN="$PWD/../../target/release/taktd" go test -race -count=1 -v -run '^Test(SeededStandaloneSession|WatchRequiresNewLeader)$')
```

### Verification after fixes

The full Go race suite observed 959.936 ms from SIGKILL to dispatch. In ten additional three-process mTLS runs, the first higher-term dispatch took 855.106–1,005.842 ms. Each run completed the twelve acknowledged jobs and the thirteenth submitted during failover. All 40 stale completions were fenced. The same seeded Go Client and Worker stayed running throughout each trial. The release simulator passed 2,000 consecutive joint-fault seeds from 0 through 1,999 in 60.54 s. The simulation and live tests overlapped with other verification processes on the host.

The scale run replicated 333,673 monitors in 41.755 s. Voter 3 installed index 5,563 in 432.415 ms including startup and observation. All three canonical SHA-256 digests and the digest after reopening voter 3 matched `43eefe6a43118c151a3be4881615ba94e34785c4321ea24db316bb23e925df8b`. Leadership transfer also succeeded.

Formatting, strict workspace Clippy, the locked release build, the embedded example, Go vet and the Go race suite passed. The locked all-feature workspace run passed 75 tests with `PROPTEST_CASES=1024`, including 1,000 single-node and 2,000 multi-node seeds. The one ignored Rust scale test passed separately as recorded above. Go runs the Worker subprocess helper through its conformance harness.

The standalone benchmarks ran separately after the suites. Phase 0 measured 117.88 MiB live RSS after touching 333,673 monitors and 122.33 MiB at the highest load sample. The 120 QPS run used 115 logical WAL bytes per round or 1.1104 GiB/day. Cold recovery with 10,000 tail frames took 0.1951 s. The two stress runs achieved 2,006.96 and 5,010.65 QPS with concurrent snapshot commit p99 of 2.783 and 3.633 ms respectively. Neither dropped work or recorded a capture turn of 1 ms or longer.

Phase 1 measured zero readiness predicate allocations and identical allocation counts for empty and loaded Axum routes. Under load the Axum maximum was 9.833 µs. Loopback HTTP p99 was 85.209 µs and the maximum was 141.542 µs over 1,000 samples.
