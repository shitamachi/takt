# RFC-0006: Deterministic Simulation Testing (DST), Implementation Roadmap, Acceptance Gates & Migration Blueprint

- **Status**: Draft-Authoritative
- **Crate**: `crates/takt-sim`

---

## 1. Deterministic Simulation Testing (`crates/takt-sim`)

Takt adopts **FoundationDB / TigerBeetle-style Deterministic Simulation Testing** as a mandatory release gate.

### 1.1 Simulated Environment

All non-deterministic edges sit behind clean traits:
- `Clock` -> `SimClock` (advances strictly by simulator event queue, supports intentional clock jump / backward wall-clock drift tests!).
- `Rng` -> `StdRng::seed_from_u64(seed)` (single 64-bit seed reproduces every failure 100%).
- `WalIo` -> `SimDisk` (in-memory block/file simulator supporting:
  - Configurable write/fsync latency distributions,
  - **Torn writes** (partial frame written before simulated power cut),
  - **Unsynced data loss** (bytes written without `sync_data()` vanish on crash!),
  - **Directory entry loss** (renames without `sync_dir()` vanish on crash!),
  - **`ENOSPC` injection** at arbitrary byte watermarks).
- `ClusterTransport` -> `SimNetwork` (packet delay, jitter, drop, duplication, reordering, symmetric & asymmetric network partitions, isolated minority leader).
- `SimWorker` -> Configurable simulated workers that randomly succeed, defer, yield checkpoints, emit batches, hang past deadline, acquire governor calls, or crash mid-flight.

### 1.2 Global Property Invariants Asserted Every Tick

Every simulation run verifies ALL of the following continuously and after full cluster heal:
1. **Linearizability & State-Machine Equivalence**: Every node's applied `ShardState` at `(shard, log_index)` produces the **exact same canonical SHA-256 digest** across all replicas AND matches a fresh replay from snapshot + WAL.
2. **Durability Prefix Preservation**: Every acknowledged `log_index` survives arbitrary node crashes and minority partitions; zero acknowledged commits are ever lost or overwritten.
3. **Single-Active Fencing**: No two workers ever commit conflicting outcomes for the same `AttemptId`; stale-term completions are ALWAYS rejected.
4. **Conservation Invariants**:
   - `QuotaLedger` spent units never exceed `pool_limit` or `lane_limit` and never silently drop after restart.
   - `ExclusiveGuard` never permits two concurrent non-terminal `Job`s with the same `exclusive_key`.
   - `AdmissionBudget` counts ALWAYS equal the exact ground-truth count recomputed from live entities.
   - `ShardMetricsSnapshot` O(1) counters ALWAYS equal ground-truth full scans (checked in DST/test assertions!).
   - `Governor` concurrency permits never leak (`used <= limit` and returns to `0` once all sessions close).
5. **Liveness After Partition Heal**: Once faults stop and the network heals, every enabled non-parked `Monitor` advances and every non-blocked `Job` reaches a terminal state within bounded simulated time.

---

## 2. Strict Reviewer Audit Checklist (Anti-Pattern Ban List)

Before accepting ANY phase PR, the reviewer verifies ZERO violations of:

- [ ] `#![forbid(unsafe_code)]` active in workspace `Cargo.toml`
- [ ] Zero `.unwrap()`, `.expect()`, `panic!()`, `todo!()` in non-test code (only `const { ... }` allowed)
- [ ] Zero `Shard::clone()`, zero `imbl`, zero double validation of `Command`
- [ ] Zero `std::sync::Mutex` / `RwLock` acquired on Tokio worker threads around disk I/O or `.await`
- [ ] Zero O(N) scans over monitors/jobs in `dispatch`, `cancel`, `reclaim`, `/readyz`, `/metrics`
- [ ] Zero RocksDB / C++ / `libclang` dependencies anywhere in `Cargo.lock`
- [ ] Zero stringly-typed enums in `proto/takt/v1/takt.proto`
- [ ] Zero business-specific identifiers (no downstream domain terms, no hardcoded private hostnames/domains)
- [ ] Zero payload/checkpoint/token leakage in errors, logs, UI summaries, or metric labels
- [ ] `cargo fmt --all --check`, `cargo clippy --workspace --all-targets --all-features --locked -- -D warnings`, `cargo test --workspace --all-features --locked` all green

---

## 3. Phased Delivery Plan & Quantitative Acceptance Gates

Implementation proceeds strictly milestone by milestone. Each milestone must pass its acceptance gate before starting the next.

### Phase 0: Workspace Scaffold + Core & Storage Engine + 333k-Monitor Proof
- **Scope**:
  - Workspace `Cargo.toml` with strict lints.
  - `crates/takt-core`: full `Monitor`, `Job`, `PolicyTable`, `QuotaLedger`, `ExclusiveGuard`, `AdmissionBudget`, `TxOverlay`, `CommittedDelta`, `TimingWheel`, `MonitorIndex`, `FairQueue`, `ReclaimQueue`, O(1) `ShardMetricsSnapshot`.
  - `crates/takt-storage`: pure-Rust segmented binary WAL + CRC32C + `WalIo` + dedicated writer thread with adaptive pipelined group commit + `SnapshotCut` async streaming Zstd snapshot + crash recovery.
  - Benchmark binary / Criterion suite simulating **333,673 `PolicyDriven` monitors at 120 QPS & 5,000 QPS**.
- **Hard Acceptance Gates**:
  1. **Memory**: 333,673 live monitors + indexes RSS **<= 140 MiB** (target ~95–120 MiB).
  2. **Write footprint**: 120 QPS steady-state monitor dispatch+complete logical WAL rate **<= 3 GiB/day** (<= ~36 KiB/s, i.e. <= ~300 B/round total!).
  3. **Recovery speed**: Cold restart from Zstd snapshot of 333,673 monitors + 10,000 WAL tail frames **< 1.0 second**.
  4. **Zero-stall snapshot**: Triggering snapshot under 2,000 QPS continuous load causes **p99 commit latency < 15 ms** and **0 dropped/stalled turns**.
  5. **Crash & ENOSPC tests**: `SimDisk` torn-tail, unsynced-drop, partial-snapshot, and full-disk tests pass 100%; `proptest` verifies O(1) metrics == full scan across random command sequences.
  6. **Build time**: Clean release build compiles with zero C++ dependencies.

### Phase 1: Single-Node Complete Engine + Governor + Bi-di Stream + Rust & Go SDKs + Single-Node DST
- **Scope**:
  - `crates/takt-governor`: event-driven off-WAL concurrency/rate/circuit governor with atomic `AcquireBatch`, lease cleanup, and 0% idle CPU.
  - `crates/takt-proto`: generate code from `proto/takt/v1/takt.proto` + lossless strongly-typed codecs.
  - `crates/takt-cluster`: `ConsensusPort` + `LocalConsensus` single-node runtime + `WorkerSessionHub` (bi-di stream, credit pacing, exact cancellation, graceful drain).
  - `crates/takt`: ergonomic Embedded Rust API (`EmbeddedEngine`) + Remote Rust SDK (`RemoteClient`, `RemoteWorker`).
  - `apps/taktd` & `apps/takt-cli`: TOML/Env config, gRPC server, `/healthz`, `/readyz`, static pre-registered `/metrics`, snapshot/inspect CLI.
  - `sdks/go`: Go `Client`, `Worker`, `GovernorClient`, cross-language conformance test suite against real `taktd`.
  - `crates/takt-sim`: single-node crash/restart/clock-drift/worker-timeout DST suite.
- **Hard Acceptance Gates**:
  1. Real Go Worker (`sdks/go`) <-> Rust `taktd` round-trip tests pass for: Monitor PolicyDriven rounds, EmitBatch fan-out + failure resolution, Job Request receipt + Quota + ExclusiveKey, `AcquireBatch` under contention, exact cancellation across 3 concurrent worker processes (verifying cancel ALWAYS hits the exact worker executing the lease!).
  2. Embedded Rust example runs end-to-end without opening any TCP socket.
  3. `/readyz` latency under 333k monitors + 10k jobs is **< 1 ms** with zero allocations proportional to shard size.
  4. `takt-governor` unit/bench test proves 10,000 unrelated RPCs cause **0** redundant polls on waiting requests.
  5. **>= 1,000 DST seeds** green on single-node fault scenarios.

### Phase 2a: Native Distributed HA — Single-Shard 3-Node Raft Cluster
- **Scope**:
  - Implement `RaftConsensus` via `openraft` backed by `takt-storage`'s `TaktLogStore` and `TaktStateMachine`.
  - Multiplexed mTLS `RaftInternalService`, `ClusterService::GetTopology` & `WatchTopology`, `NotLeader` redirect + optional unary forwarding.
  - Automatic Worker stream failover to new Leader + leader in-flight lease recovery at new term.
  - Multi-node `takt-sim` DST scenarios (leader kill, minority partition, asymmetric split, snapshot install to lagging follower, rolling restart).
- **Hard Acceptance Gates**:
  1. 3-node cluster survives `SIGKILL` of Leader and resumes dispatch on new Leader in **< 3 seconds** with zero lost committed transitions and zero duplicate accepted side-effect tokens (fencing verified).
  2. Lagging follower catching up via `InstallSnapshot` (333k monitors) joins cluster cleanly with identical state SHA-256.
  3. **>= 2,000 multi-node DST seeds** green under combined network partition + disk torn-write + worker crash faults.
  4. Go SDK `Client` and `Worker` seamlessly follow Leader failover during live load without manual intervention.

### Phase 2b: Multi-Raft Horizontal Sharding & Distributed Governor
- **Scope**:
  - Shard 0 Metadata Raft group managing `ClusterTopology` (`1..N` Data Shards).
  - Consistent-hash shard routing in Rust SDK, Go SDK, and server router.
  - Rendezvous-hashed Pool Owner routing in `takt-governor` with `affinity_group` co-location for atomic `AcquireBatch`.
  - `takt-cli` cluster administration commands (node join/drain, shard status, leadership transfer).
- **Hard Acceptance Gates**:
  1. 3-node / 16-shard cluster distributes leaders across all 3 nodes and scales aggregate throughput linearly (> 2.5× single shard).
  2. Compound `AcquireBatch` across co-located `affinity_group` pools succeeds atomically across multi-shard workers.
  3. Rolling restart of all 3 nodes sequentially completes with **zero** failed client requests (with SDK redirect retry) and **zero** dropped monitors.

### Phase 3: Rewritten Web Console UI + Grafana Dashboards + Open-Source Release Polish
- **Scope**:
  - `ui/`: Modern React + TypeScript + Tailwind SPA implementing the 5 screens in RFC-0005, compiled cleanly and embedded into `taktd` behind `--features ui` (enabled in release builds).
  - `observability/`: Production Grafana dashboards (`cluster-overview`, `scheduling-dispatch`, `governor`) + Prometheus recording & alerting rules + rule unit tests (`promtool`).
  - Complete open-source documentation (English + Chinese Quickstart, Architecture Guide, Embedded Rust Guide, Go SDK Guide, Kubernetes StatefulSet deployment manifests, Benchmarks report).
- **Hard Acceptance Gates**:
  1. UI loads completely offline from single `taktd` binary, displays live 3-node Multi-Raft cluster + 333k monitors smoothly (< 100ms API latency), and enforces strict read-only default + session-only token auth for mutations.
  2. All Prometheus rules pass `promtool test rules`, and Grafana dashboards render cleanly against real scraped metrics.
  3. Zero references to private infrastructure, legacy formats, or external business systems anywhere in the repo.

---

## 4. Downstream Migration Blueprint (Reference Only — Implemented Outside Takt)

> Note: Any legacy-to-Takt offline snapshot converter lives in the downstream application repository, NOT inside `takt`, keeping `takt` 100% business-agnostic.

### 4.1 Complete Feature Equivalence Checklist

| Legacy Single-Shard Scheduler Concept | Takt v1 Generic Primitive |
| --- | --- |
| `SourcePolicy` + `SourceRoundResult` | `SchedulePolicy` (5 caller-defined `OutcomeRule`s) |
| `TargetDefinition` (`completion_driven`, `source_schedule`) | `MonitorSpec` + `Cadence::PolicyDriven` / `CompletionDriven` / `FixedInterval` |
| `PutIdlePeriodicTarget` | `UpsertMonitor { update_mode: UpdateMode::ApplyWhenIdle }` |
| `AdvancePage` / `ResolveFailures` | `Outcome::EmitBatch { next_due, checkpoint, children, ack_failures }` |
| `AcceptRequest` + `RequestView` | `SubmitJob` with `RequestReceiptSpec` + `ListRequests` |
| `QuotaCharge` + `exclusive_key` | `QuotaGuard` + `ExclusiveGuard` on `SubmitJob` / `EmitBatch` |
| `LifecycleLimit` (`max_unfinished`, `reserved_slots`) | `AdmissionBudget` |
| `BeginResourceCalls` / `ReportResourceCall` | `GovernorService::AcquireBatch` / `ReportCall` (off-WAL) |
| Same-volume active/standby file lock + shared network PVC | 3-node StatefulSet (`replicas: 3`, local NVMe) running Takt Raft HA |

### 4.2 Planned-Downtime Cutover Sequence

1. Pause dispatch on the legacy scheduler and drain in-flight worker invocations to zero.
2. Export stopped RocksDB v2 state via offline converter script into Takt's canonical initial snapshot format (`takt-cli snapshot import` verifying counts, policies, monitors, active jobs, quotas, and receipts).
3. Bootstrap 3-node Takt cluster (starting with Phase 2a single-shard HA or Phase 2b Multi-Raft) from the imported snapshot on local disks.
4. Deploy updated Controller & Workers linked against `github.com/shitamachi/takt/sdks/go` (using outbound `WorkerService::Session` streams).
5. Unpause dispatch, verify Grafana dashboards, dispatch throughput, WAL write rate (~1–3 GiB/day), memory (~100 MiB), and downstream data lake reconciliation.
6. Archive and retire the legacy scheduler binary, old SDK, and shared-volume WAL PVC.
