# RFC-0001: Takt Architecture, Invariants, and Architecture Decision Records

- **Status**: Draft-Authoritative (Implementation Baseline for v0.1)
- **Authors**: Takt Architecture Team
- **Target**: Rust Edition 2024, MSRV 1.99+ (Toolchain 1.100.0)

---

## 1. Problem Statement & Positioning

Existing scheduling systems leave a clear gap for **high-density stateful scheduling combined with fine-grained resource governance**:

| System Class | Examples | Strength | Gap for Takt's Target Workload |
| --- | --- | --- | --- |
| Workflow engines | Temporal, Restate | Complex long-running sagas & deterministic workflow code | Heavy per-entity overhead for 300k–10M lightweight periodic targets; weak native multi-dimensional rate/concurrency governance |
| Job queues | River, Sidekiq, Asynq, Faktory | Ephemeral push/pull jobs on PG/Redis | No native dense stateful periodic target engine, phase alignment, or atomic page-fanout + quota ledgers |
| Distributed cron | DKron, Quartz | Simple coarse cron firing | No per-target adaptive outcome state machines, checkpoints, or invocation-scoped resource grants |

**Takt** fills this exact niche: a **pure-Rust, high-density durable scheduling and resource-governed distributed dispatch engine** that runs seamlessly in three modes from a single architecture:

1. **Embedded Library Mode (`takt` crate)**: In-process scheduler inside any Tokio Rust service with zero network overhead.
2. **Standalone Daemon Mode (`taktd --mode=standalone`)**: Single binary, single node, 1..N local shards, segmented WAL on local NVMe/SSD.
3. **Native Distributed Cluster Mode (`taktd --mode=cluster`)**: 3/5-node Multi-Raft cluster using local disks (no shared PVC, no external DB, no external coordinator), automatic leader failover, horizontal sharding, and Rendezvous-hashed distributed resource governance.

### 1.1 Explicit Non-Goals

- **Not a general DAG/Saga workflow engine** (no durable code replay, no arbitrary child-workflow graphs).
- **Not a business data store or message broker**: payloads (`<= 64 KiB`) and checkpoints (`<= 4 KiB`) are strictly opaque bounded bytes; large outputs belong in object storage / brokers / business DBs.
- **No business-specific types in the engine**: zero domain-specific enums, schemas, credentials, or external cluster names anywhere in Takt.
- **No distributed 2PC across shards**: atomicity is strictly single-shard; related entities that need atomic commits (e.g., a `Monitor` emitting child `Job`s and charging a `QuotaLedger`) co-locate in the same shard via an explicit `shard_key`.

---

## 2. The Ten Iron Invariants

Every crate, API, and test in Takt MUST preserve these invariants:

1. **Plan-Commit-Apply Linearity**: State transitions are validated once into an immutable `CommittedDelta`, persisted (and replicated in cluster mode) BEFORE applying to live in-memory state. `apply_delta` is strictly infallible.
2. **Fail-Closed Ambiguity**: Any ambiguous write failure (disk I/O error, lost Raft commit confirmation) halts writes on that shard (or triggers Raft step-down/recovery). A timeout NEVER implies rollback; callers reconcile using stable idempotency identities.
3. **Zero-IO Deterministic Core**: `takt-core` performs zero filesystem I/O, zero network I/O, zero wall-clock reads, and zero OS randomness. Time (`Timestamp`) and identities are explicit inputs.
4. **Monotonic Fencing Tokens**: Every dispatched execution lease carries `(shard_id, term, log_index, attempt)`. Stale results from partitioned leaders or previous attempts are deterministically rejected.
5. **No Tombstone Explosion for Periodic Monitors**: Steady-state periodic `Monitor` rounds execute via an in-flight lease on the `Monitor` itself and advance `next_due` in place — zero synthetic `Job` records, zero dead-run retention accumulation, zero periodic GC scans.
6. **Off-WAL Resource Governance**: Ephemeral rate limiters, concurrency pools, and circuit breakers NEVER enter the WAL or Raft log, and NEVER execute on the WAL actor thread.
7. **Zero-Stall Compaction & Reads**: Snapshotting, WAL segment reclamation, `/readyz`, and `/metrics` NEVER stall active dispatch or RPC processing and NEVER clone the full shard state on the actor thread.
8. **Pure-Rust, Zero-`unsafe` Workspace**: Zero C/C++ storage engines (no RocksDB, no `libclang`), `#![forbid(unsafe_code)]` across all workspace crates, zero production `unwrap`/`expect`/`panic!`.
9. **Exact-Stream Cancellation**: Worker execution runs over worker-initiated bidirectional gRPC streams; cancellation is pushed directly onto the exact stream holding that lease.
10. **First-Class Parity & Redaction**: Embedded Rust API, Go SDK, Web Console UI, and Prometheus/Grafana are first-class deliverables. Payloads, checkpoints, tokens, and caller secrets NEVER appear in logs, error strings, UI summaries, or metric labels.

---

## 3. Workspace Layout & Dependency DAG

```text
takt/
├── Cargo.toml                  # Workspace manifest, edition 2024, strict lints
├── proto/
│   └── takt/v1/takt.proto      # Authoritative Protobuf v3 wire contract
├── crates/
│   ├── takt-core/              # Zero-IO deterministic state machine, indexes, PolicyTable, Delta
│   ├── takt-storage/           # Pure-Rust segmented WAL, CRC32C, async Zstd snapshot, OpenRaft store
│   ├── takt-governor/          # Off-WAL event-driven concurrency/rate/circuit governor + distributed router
│   ├── takt-proto/             # Generated tonic/prost bindings + strongly-typed domain <-> wire codec
│   ├── takt-cluster/           # ConsensusPort, SingleNode engine, Multi-Raft (openraft), Shard 0 metadata
│   ├── takt/                   # First-class Embedded Rust API + Remote Rust Client/Worker SDK facade
│   └── takt-sim/               # Deterministic Simulation Testing (DST) harness & chaos scenarios
├── apps/
│   ├── taktd/                  # Production daemon (gRPC, Web Console HTTP, OpenMetrics, config, signals)
│   └── takt-cli/               # Admin & offline ops CLI (cluster status, inspect, snapshot verify/import)
├── sdks/
│   └── go/                     # First-class Go SDK (github.com/shitamachi/takt/sdks/go)
├── ui/                         # Rewritten Web Console SPA (Vite + React + TypeScript, embedded into taktd)
├── observability/              # Grafana dashboards + Prometheus recording & alerting rules
└── docs/
    └── rfc/                    # Engineering specifications (RFC-0001..0006)
```

### Strict Acyclic Dependency Graph

```mermaid
flowchart BT
    core[takt-core]
    storage[takt-storage]
    governor[takt-governor]
    proto[takt-proto]
    cluster[takt-cluster]
    sdk[takt]
    sim[takt-sim]
    taktd[taktd]
    cli[takt-cli]

    storage --> core
    governor --> core
    proto --> core
    proto --> governor
    cluster --> core
    cluster --> storage
    cluster --> governor
    cluster --> proto
    sdk --> core
    sdk --> storage
    sdk --> governor
    sdk --> cluster
    sdk --> proto
    sim --> core
    sim --> storage
    sim --> governor
    sim --> cluster
    taktd --> sdk
    taktd --> cluster
    taktd --> proto
    cli --> proto
    cli --> storage
    cli --> core
```

**Forbidden edges**:
- `takt-core` MUST NOT depend on `tokio`, `tonic`, `axum`, `openraft`, `reqwest`, `rocksdb`, `imbl`, or `std::time::Instant`/`SystemTime` (only `uuid`, `bytes`, `serde`, `thiserror`, `slotmap`, `rustc-hash`/`ahash`, `smallvec`).
- `takt-governor` MUST NOT depend on `takt-storage` or `takt-cluster`.
- `takt-storage` MUST NOT depend on `tonic`, `axum`, or `takt-governor`.

---

## 4. Architecture Decision Records (ADRs)

### ADR-001: Primary Async Runtime — Tokio + Dedicated WAL Writer Thread (Not `compio`)

- **Decision**: Use **Tokio** as the primary workspace runtime, combined with strict single-owner shard actors and a **dedicated synchronous OS thread for WAL I/O** abstracted behind a `WalIo` trait.
- **Why not `compio` as primary runtime**:
  1. `openraft`, `tonic` (gRPC HTTP/2 + mTLS), `axum`, and `tower` are all Tokio-native (`Send + 'static`). Using `compio` (`!Send`, thread-per-core) would force running two runtimes simultaneously with cross-thread channels, negating thread-per-core benefits.
  2. Takt provides a first-class **Embedded Rust API**; requiring embedded callers to adopt `compio` instead of Tokio would severely limit open-source adoption.
  3. Takt's persistence workload is sequential append + `fdatasync` group commit on a small number of WAL segments, not high-queue-depth random 4 KiB reads. A dedicated OS thread calling `write_vectored` + `fdatasync` (or `F_FULLFSYNC` on macOS) achieves identical hardware-bound throughput with zero `io_uring` container seccomp issues.
- **Extensibility**: Because disk I/O sits behind `WalIo`, an optional Linux `io_uring` backend can be added behind a Cargo feature flag later with zero changes to `takt-core`, `takt-cluster`, or callers.

### ADR-002: Storage Engine — Pure-Rust Segmented Binary WAL + Async Zstd Snapshot (Not RocksDB)

- **Decision**: Replace RocksDB (and vendored C++/`libclang`) with a **pure-Rust segmented binary WAL (`postcard` / compact custom framing + `CRC32C`) + asynchronous streaming Zstd snapshot store**.
- **Why**:
  1. Using RocksDB as an event log creates double-WAL + LSM compaction write amplification (measured at ~90 GiB/day container / ~232 GiB/day replicated volume at just 120 QPS in the predecessor).
  2. OpenRaft natively consumes two storage primitives: an ordered log (`RaftLogStorage`) and state-machine snapshots (`RaftStateMachine`). A segmented binary WAL + streaming snapshot serves **both standalone mode and Multi-Raft with one unified engine**.
  3. Eliminates C++ toolchains, vendored RocksDB maintenance, non-atomic `ack-floor` double-fsyncs, and 25–143s synchronous JSON snapshot freezes.
- **Future Cold Spill**: If a deployment exceeds RAM with multi-million large payloads, immutable payload blobs can be spilled behind a `PayloadStore` trait (content-addressed files or `redb`) while keeping the compact ~72–96 byte hot scheduling entry per monitor in RAM.

### ADR-003: Dual-Entity Core Model (`Monitor` + `Job`) & Generic `PolicyTable`

- **Decision**: Separate long-lived periodic `Monitor`s from one-off/fan-out `Job`s, and replace domain-hardcoded completion rules with a declarative `PolicyTable`.
- **Why**: Eliminates 4-record-per-round tombstone churn (`Tick -> Start -> Finish -> Reclaim`) for steady-state polling targets, cuts per-round WAL bytes from ~1,522 B to ~64–120 B, shrinks memory by ~7–10×, and makes the engine genuinely business-agnostic.

### ADR-004: Native Distributed Consensus — Multi-Raft via `openraft` + Shard 0 Metadata

- **Decision**: Build native HA and horizontal scaling on `openraft` (pure Rust) using a **Shard 0 metadata Raft group** + **N independent Data Shard Raft groups** (`N = 1` for compact HA; `N = 16/64/...` for horizontal scale).
- **Why**: Eliminates shared-volume storage (Longhorn/NFS), file-lock contention, and bespoke Kubernetes `EndpointSlice` hacks. Each node uses fast local NVMe/SSD; leader failover is automatic, Raft-fenced, and completes in ~1–2 seconds.

### ADR-005: Off-WAL Distributed `ResourceGovernor`

- **Decision**: Keep concurrency pools, token-bucket rate limiters, and circuit breakers completely outside the WAL/Raft critical path, running in an independent event-driven `takt-governor` component.
- **Why**: Rate-limit and concurrency decisions occur at 10×–100× the frequency of durable transitions and are inherently ephemeral. Putting them in Raft or the WAL actor stalls workers behind disk fsync and wastes CPU. In multi-node clusters, pools map deterministically to Pool Owner nodes via Rendezvous Hashing, with optional micro-lease batching for hot QPS pools.

### ADR-006: Worker-Initiated Bidirectional gRPC Streams

- **Decision**: Workers connect outbound to shard Leaders via `WorkerService::Session(stream WorkerFrame) returns (stream EngineFrame)` instead of the engine polling headless DNS and making reverse unary callbacks.
- **Why**: Instant HPA scale-up/scale-down awareness, zero DNS polling/TLS teardown churn, natural credit-based backpressure, and 100% exact-stream cancellation delivery.

### ADR-007: First-Class Embedded Rust API, Go SDK, Rewritten Console UI, and Grafana

- **Decision**: Maintain `crates/takt` (Rust embedded + remote SDK), `sdks/go` (Go client + worker SDK), `ui/` (modern embedded SPA console), and `observability/` (Grafana dashboards + Prometheus rules) in-repo with synchronized CI gates.
- **Why**: Makes Takt immediately adoptable by Rust services, Go workers/controllers, and SRE/platform teams without third-party glue.

### ADR-008: Deterministic Simulation Testing (`takt-sim`) as a Release Gate

- **Decision**: Abstract `Clock`, `Rng`, `WalIo`, and `ClusterTransport` so multi-node Raft + storage + workers run inside a deterministic single-threaded simulator seeded by a `u64`.
- **Why**: Distributed race conditions, torn WAL writes, leader elections, and partition recoveries cannot be reliably caught by ad-hoc shell scripts. A 10-second seeded DST run tests thousands of fault combinations with 100% reproducibility.

---

## 5. End-to-End Request & Execution Flows

### 5.1 Steady-State `Monitor` Round (Zero Tombstones)

1. `MonitorIndex` / `TimingWheel` signals `MonitorIdx` is due and its `(kind, class)` passes `AdmissionBudget`.
2. `WorkerSessionHub` confirms a connected Worker advertising `kind` has `free_credits > 0` and pre-reserves declared initial `ResourceDemand`s in `Governor`.
3. Shard batches up to `max_batch` due transitions into a single `Command::DispatchBatch`, validates once via `TxOverlay`, and commits ONE `CommittedDelta` through Raft/WAL (~64–96 bytes per monitor).
4. `apply_delta` marks the `Monitor`'s `in_flight = Some(MonitorLease { attempt, started_at, worker_session })` in place.
5. `WorkerSessionHub` pushes `EngineFrame::Dispatch` down the chosen Worker's stream with fencing token `(shard_id, term, log_index, attempt)`.
6. During execution, Worker optionally calls `GovernorService::AcquireBatch` (off-WAL, event-driven) and `GovernorService::ReportCall`.
7. Worker sends `WorkerFrame::Complete { lease_id, outcome }` on the same stream.
8. Shard batches completions into `CommittedDelta`, updates `Monitor` state + next `due_at` in place via `PolicyTable` (clearing `in_flight = None`), releases `Governor` reservations, and returns credit to the Worker stream.
   - **Total durable records**: 2 tiny compact delta entries (dispatch + complete), **0 Jobs created, 0 Reclaim records**.

### 5.2 Fan-Out Source Page (`Monitor` -> `EmitBatch`)

1. A source scanner `Monitor` executes and returns `Outcome::EmitBatch { next_due, checkpoint, children, ack_failures }`.
2. All `children` share the same shard (co-located by `shard_key`).
3. `TxOverlay` atomically validates:
   - Monitor fencing token + checkpoint size (`<= 4 KiB`),
   - Every child `Job` submission, `QuotaGuard` charge (atomic rollback on any pool/lane exhaustion), `ExclusiveGuard` (skipping occupied keys in page mode or consuming unacked failures), and `AdmissionBudget`,
   - Every `ack_failures` target exists and is in `Failed` state.
4. One `CommittedDelta` atomically persists the parent's new checkpoint, all accepted child `Job`s, all quota debits, and all failure acknowledgments.

### 5.3 Controlled Leader Failover (Cluster Mode)

1. Leader node crashes or loses quorum; `openraft` elects a new Leader within `election_timeout` (~500–1500 ms).
2. New Leader advances `term`, inspects all `in_flight` `Monitor`s and `Running`/`Cancelling` `Job`s recovered from the committed state machine, and commits a single batched `Command::RecoverInFlight { retry_at }` entry at the new `term`.
3. Workers detect stream EOF (or `NotLeader` redirect), fetch updated leader address from `ClusterService::GetTopology` (or follow redirect hint), reconnect their `WorkerSession` streams to the new Leader, and immediately resume dispatch.
4. Any late `Complete` arriving from an old-term attempt is rejected with `StaleLease` because `lease.term < shard.current_term`.

### Phase 0 implementation clarification

The core dependency allowlist includes `arc-swap` solely for the immutable metrics
publisher mandated by RFC-0002 §4. It adds no runtime, entropy or clock. Test-only
property generators are outside the production DAG.

### Standalone batching

The Phase 1 actor represents a batch as up to 64 staged commands in one
overlay, as specified in RFC-0002. A monitor group can consume up to the
selected stream's remaining credit in one durable dispatch. Each declared
resource reservation has its own dispatch boundary so waiting never pins
an unrelated batch. The session reader coalesces already buffered small
completions without a timer. Fan-out has its own transaction to keep
admission errors and the child write budget local to one page.
