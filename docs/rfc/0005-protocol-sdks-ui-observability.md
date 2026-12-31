# RFC-0005: Wire Protocol (gRPC v1), First-Class Rust & Go SDKs, Web Console UI, and Observability

- **Status**: Draft-Authoritative
- **Authoritative Proto**: [`crates/takt-proto/proto/takt/v1/takt.proto`](../../crates/takt-proto/proto/takt/v1/takt.proto)
- **Surfaces**: `crates/takt-proto`, `crates/takt`, `sdks/go`, `ui/`, `observability/`

---

## 1. Wire Protocol Principles (`takt.v1`)

1. **Zero stringly-typed enums**: Every state, policy mode, outcome, error cause, and consistency level is a proper Protobuf `enum` or `oneof`.
2. **Bounded messages enforced at transport layer**:
   - `ControlService` / `GovernorService`: `max_decoding = 512 KiB`, `max_encoding = 8 MiB`.
   - `WorkerService`: `max_decoding = 512 KiB`, `max_encoding = 512 KiB`.
3. **Authentication & Transport Security**:
   - Production: Mutual TLS (mTLS) + optional constant-time `Bearer` token (`subtle::ConstantTimeEq`) separating `control_token` and `worker_token` roles.
   - Loopback dev mode: plaintext allowed ONLY on loopback unless explicitly overridden by `--allow-insecure-bind`.
4. **Structured Routing Metadata**:
   - Every non-leader response returns `Code::FAILED_PRECONDITION` (or `UNAVAILABLE`) with binary trailer `takt-redirect-bin` containing serialized `LeaderRedirect { shard_id, leader_node_id, leader_addr, topology_epoch }`.
   - Resource deferral returns `Code::RESOURCE_EXHAUSTED` with trailer `takt-wait-hint-bin` containing `ResourceWaitHint { cause, retry_after_ms }`.

---

## 2. Bidirectional Worker Stream Protocol (`WorkerService.Session`)

Replaces reverse unary callbacks, headless DNS polling, and round-robin cancel routing.

```mermaid
sequenceDiagram
    participant W as Worker (Rust / Go SDK)
    participant E as Takt Shard Leader

    W->>E: WorkerFrame::Register(worker_id, shard_id, kinds[], max_credits, labels)
    E-->>W: EngineFrame::Registered(session_id, shard_id, term, heartbeat_interval_ms)

    loop Steady State (credit-paced)
        E-->>W: EngineFrame::Dispatch(lease_id, fencing_token, entity_ref, kind, payload, checkpoint, deadline_ms)
        Note over W: Local credits -= 1; executes handler
        opt Mid-execution resource call (off-WAL)
            W->>E: GovernorService.AcquireBatch(lease_id, demands[])
            E-->>W: AcquireBatchResponse(grants[])
        end
        opt Cooperative cancel triggered
            E-->>W: EngineFrame::Cancel(lease_id, reason)
            Note over W: Cancels exact local context/token!
        end
        W->>E: WorkerFrame::Complete(lease_id, fencing_token, outcome, credit_replenish=1)
        E-->>W: EngineFrame::CompleteAck(lease_id, log_index)
    end

    Note over W: Graceful Shutdown (SIGTERM)
    W->>E: WorkerFrame::Drain(reason="shutdown")
    Note over E: Stops dispatching new leases to this session
    Note over W: Finishes in-flight leases, sends Completes, closes stream
```

### Exact Session Safety Rules

1. **Credit Accounting**: The Leader tracks `available_credits` per stream (initialized from `Register.max_credits`, decremented on `Dispatch`, incremented ONLY when `Complete` commits or `GrantCredits` is sent by the worker). The Leader NEVER over-subscribes a worker's capacity.
2. **Heartbeats & Liveness**: Worker sends `WorkerFrame::Heartbeat { inflight_lease_ids }` every `heartbeat_interval_ms` (default 5s). If a stream disconnects or misses 3 heartbeats (`15s`), the Leader immediately releases its `Governor` reservations and marks its in-flight leases as `Interrupted -> Scheduled` (charging ZERO failure budget!).
3. **Exact Cancellation**: `EngineFrame::Cancel { lease_id }` is sent strictly down the stream currently owning `lease_id`.
4. **Multi-Shard Workers**: In a cluster with `N` shards, a Worker SDK runs a lightweight `SessionPool` that subscribes to `ClusterService::WatchTopology` and maintains one lightweight HTTP/2 stream to each shard Leader owning `kinds` this worker serves.

---

## 3. First-Class Embedded Rust API (`crates/takt`)

`crates/takt` is the ergonomic public Rust facade usable in **two modes** with the same `Handler` and `Outcome` types:

### 3.1 Embedded Usage Sketch

```rust
use takt::{
    EmbeddedEngine, EmbeddedConfig, Handler, ExecutionContext, Outcome,
    MonitorSpec, Cadence, ExecutionSpec, ResourcePoolPolicy,
};

struct PriceFetcher;

impl Handler for PriceFetcher {
    type Error = MyError;

    async fn execute(&self, ctx: ExecutionContext, payload: Bytes) -> Result<Outcome, Self::Error> {
        // Optional invocation-scoped compound resource call (off-WAL, event-driven)
        let grants = ctx.governor().acquire_batch(&[
            ResourceCallDemand::declared("api_global", 1),
            ResourceCallDemand::scoped("api_key_03", 1),
        ]).await?;

        let result = fetch_price(&payload, ctx.cancellation()).await;
        ctx.governor().report_all(&grants, result.as_call_outcome()).await?;

        Ok(Outcome::policy_result(OUTCOME_SAMPLE, 0))
    }
}

#[tokio::main]
async fn main() -> Result<(), takt::Error> {
    let engine = EmbeddedEngine::builder()
        .data_dir("./.takt-data")
        .wal_max_bytes(512 * 1024 * 1024)
        .resource_pool("api_global", ResourcePoolPolicy::rate_limited(128, 120, 6))
        .handler("price.fetch", PriceFetcher)
        .build()
        .await?;

    engine.put_policy(my_schedule_policy()).await?;
    engine.upsert_monitor(MonitorSpec { /* ... */ }).await?;

    // Clean cooperative drain + final flush on shutdown
    engine.shutdown().await?;
    Ok(())
}
```

### 3.2 Remote Rust Client & Worker SDK

The exact same `Handler`, `ExecutionContext`, `Outcome`, `MonitorSpec`, and `JobSpec` types plug into `takt::RemoteClient::connect(endpoints)` and `takt::RemoteWorker::builder(endpoints)` — zero model translation between embedded and distributed deployments!

---

## 4. First-Class Official Go SDK (`sdks/go`)

Module path: `github.com/shitamachi/takt/sdks/go`

### Package Structure

```text
sdks/go/
├── go.mod
├── gen/takt/v1/          # Generated protoc-gen-go + protoc-gen-go-grpc bindings
├── client.go             # Topology-aware ControlClient (auto shard routing + NotLeader retry)
├── worker.go             # Multi-shard Bi-di Stream Worker (credit pacing, exact cancel, Drain)
├── governor.go           # GovernorClient (AcquireBatch with context deadline cancellation + Report)
├── types.go              # Idiomatic Go types (Monitor, Job, Policy, QuotaGuard, Outcome builders)
├── errors.go             # Typed sentinel/structured errors (ErrConflict, ErrQuotaExhausted, ErrOccupied, ...)
└── conformance_test.go   # Cross-language integration tests running against real `taktd` binary
```

### Idiomatic Go Design Requirements

- **Zero magic strings**: Go types wrap Protobuf enums with compile-time constants (`takt.UpdateApplyWhenIdle`, `takt.HoldUntilFailureAck`, `takt.CallHealthy`).
- **Context-native cancellation**:
  - `Handler func(ctx context.Context, inv takt.Invocation) (takt.Outcome, error)`
  - Receiving `EngineFrame::Cancel` cancels the exact `ctx` of that invocation.
  - `inv.Governor.AcquireBatch(ctx, demands)` waits server-side and immediately cancels the server-side waiter if `ctx` times out or cancels (zero leaked permits!).
- **Automatic Leader Failover**:
  - `Client` caches `ClusterTopology`, routes each RPC to the right shard Leader, automatically refreshes topology and retries idempotent reads/safe redirects on `NotLeader`.
  - `Worker` watches `ClusterTopology` and automatically migrates shard streams to new Leaders with exponential jittered backoff.
- **Redacted `String()` / `GoString()`**: Payloads, checkpoints, and auth tokens NEVER leak into `fmt`/`slog` output.

---

## 5. Rewritten Web Console UI (`ui/`)

A modern, purpose-built, fast operations console embedded directly into `taktd` (via `rust-embed` when built with `--features ui`, served on the HTTP admin port):

### Tech Stack & Security Posture
- **Stack**: Vite + React 19 + TypeScript + Tailwind CSS (minimal dependencies, zero runtime CDN calls, fully offline/air-gapped compatible).
- **Security**:
  - Strictly **read-only by default** (exposes zero payloads, zero checkpoints, zero tokens).
  - Operator actions (Pause/Resume Dispatch, Pause/Resume Monitor, Cancel Job, Trigger Manual Snapshot, Drain Node) require explicit `Authorization: Bearer <control_token>` held only in browser session memory (never `localStorage`).
- **HTTP BFF API (`/api/v1/*`)**:
  - `GET /healthz` — process alive (zero state access).
  - `GET /readyz` — checks `ArcSwap` shard readiness (zero cloning, < 50 µs!).
  - `GET /api/v1/cluster` — `ClusterTopology`, node roles (Leader/Follower/Learner), Raft terms, commit/applied lag, WAL bytes, snapshot status.
  - `GET /api/v1/shards/{id}/summary` — O(1) `ShardMetricsSnapshot` (monitor counts by condition, job counts by phase, due/overdue stats, admission budgets, quota pools).
  - `GET /api/v1/shards/{id}/monitors?kind=&condition=&after=&limit=` — cursor-paginated metadata-only monitor explorer.
  - `GET /api/v1/shards/{id}/jobs?kind=&phase=&after=&limit=` — cursor-paginated job explorer + request receipt history.
  - `GET /api/v1/governor/pools` — live concurrency utilization, token refill rates, active waiters, and circuit breaker states (Closed/Open/HalfOpen).
  - `GET /api/v1/workers` — active connected worker sessions, advertised kinds, live credit utilization (`active / max_credits`), heartbeat age.
  - Token-gated mutations: `POST /api/v1/shards/{id}/dispatch`, `POST /api/v1/shards/{id}/snapshot`, `POST /api/v1/shards/{id}/jobs/{job_id}/cancel`.

#### Admin read and routing semantics

The console shows local applied shard state. Worker sessions and pool use live on different owners, so an internal read-only `Observe` RPC returns only projected metadata over the existing peer transport. Bound fan-out time and mark missing nodes explicitly. Never relay browser credentials. Multiplexed clusters drain through the metadata leader. Static clusters drain the addressed process locally. Shard mutations require the serving leader and return HTTP 409 with routing information on followers.

Use exclusive slot cursors over the existing snapshot catalog, scoped to the selected replica and filter. This is live traversal, so restart after replica changes or reclamation to see newly reused slots. Return a continuation even on empty pages when the scan budget is exhausted. Keep the bounded kind buckets used for metrics and distinguish paused and deleted monitors from enabled policy conditions.

### Console Views (5 Focused Screens)
1. **Cluster Overview**: Node health, Raft leader distribution across shards, replication lag, WAL/snapshot budget bars, total throughput.
2. **Monitors & Cadences**: High-density monitor breakdown by `kind` × `condition` (`Active/Cooling/Backoff/Parked/Paused`), due backlog, oldest overdue age, searchable table.
3. **Jobs & Requests**: Active/scheduled/failed jobs, unacknowledged failures/terminals, idempotent request receipt audit log.
4. **Resource Governor**: Real-time pool concurrency gauges, rate-wait queue depth, circuit breaker state timeline.
5. **Connected Workers**: Live bidirectional stream roster, per-Pod slot utilization, draining indicators.

---

## 6. Observability & Grafana (`observability/`)

### 6.1 Static Pre-Registered OpenMetrics (`prometheus-client`)

**Hard Rule**: Register all metric families ONCE at startup; update atomic counters/gauges in O(1). **NEVER construct a temporary `Registry` or scan 333k monitors during `/metrics` scrape.**

Strict low-cardinality label set (never put `monitor_id`, `job_id`, `exclusive_key`, or `error_text` in labels!):

| Metric | Type | Labels | Description |
| --- | --- | --- | --- |
| `takt_build_info` | Gauge | `version`, `mode` | Build & runtime mode info |
| `takt_shard_role` | Gauge | `shard`, `role` | `1` for current role (`leader`/`follower`/`learner`/`standalone`) |
| `takt_raft_term` | Gauge | `shard` | Current Raft term |
| `takt_raft_commit_index` | Gauge | `shard` | Latest committed log index |
| `takt_raft_applied_index` | Gauge | `shard` | Latest applied state-machine index |
| `takt_wal_bytes_used` | Gauge | `shard` | Retained uncompacted WAL bytes |
| `takt_wal_fsync_duration_seconds` | Histogram | `shard` | Dedicated writer `fdatasync` latency |
| `takt_wal_batch_entries` | Histogram | `shard` | Adaptive group commit batch size |
| `takt_wal_written_bytes_total` | Counter | `shard` | Cumulative WAL bytes written |
| `takt_snapshot_duration_seconds` | Histogram | `shard`, `stage` | Async snapshot capture / compress / publish duration |
| `takt_monitors_total` | Gauge | `shard`, `kind`, `condition` | O(1) incremental monitor counts |
| `takt_monitors_due` | Gauge | `shard`, `kind` | Armed monitors currently overdue |
| `takt_monitors_oldest_overdue_seconds` | Gauge | `shard`, `kind` | Age of oldest nonzero due timestamp, or zero if none |
| `takt_monitors_immediate` | Gauge | `shard`, `kind` | Zero-time immediate deadlines included in due but excluded from ages |
| `takt_monitors_overdue` | Gauge | `shard`, `kind`, `min_seconds` | Nonzero deadlines overdue by at least 60, 300, 900 or 1800 seconds (cumulative) |
| `takt_jobs_total` | Gauge | `shard`, `phase` | O(1) job counts by phase |
| `takt_jobs_held_total` | Gauge | `shard`, `hold` | Unacknowledged failure/terminal holds |
| `takt_admission_budget_unfinished` | Gauge | `shard`, `budget` | Current occupancy vs `takt_admission_budget_limit` |
| `takt_worker_sessions_active` | Gauge | `shard` | Connected live worker streams |
| `takt_worker_credits_used` / `_total` | Gauge | `shard`, `kind` | In-flight dispatched slots vs worker capacity |
| `takt_dispatch_outcomes_total` | Counter | `shard`, `kind`, `outcome` | Dispatched completion breakdown |
| `takt_governor_pool_used` / `_limit` | Gauge | `pool` | Concurrency utilization |
| `takt_governor_waiters` | Gauge | `pool`, `cause` | Current queued waiters (`capacity`/`rate`/`circuit`) |
| `takt_governor_circuit_state` | Gauge | `pool`, `state` | `1` for active state (`closed`/`open`/`half_open`) |
| `takt_governor_acquire_duration_seconds` | Histogram | `pool`, `outcome` | End-to-end acquire wait latency |
| `takt_rpc_requests_total` / `_duration_seconds` | Counter / Histogram | `service`, `method`, `code` | gRPC server telemetry |

### 6.2 `observability/` Deliverables

- `observability/grafana/takt-cluster-overview.json` — Cluster Raft health, replication lag, WAL I/O, snapshot health, allocator RSS.
- `observability/grafana/takt-scheduling-dispatch.json` — Monitor conditions, due backlog, oldest overdue, dispatch throughput, worker credit utilization, admission budgets.
- `observability/grafana/takt-governor.json` — Pool concurrency, rate-wait latency p95/p99, circuit breaker trips.
- `observability/prometheus/recording-rules.yaml` & `alerting-rules.yaml` — Alerts for Raft no-leader, WAL > 75% admission reserve, overdue backlog growth, worker session loss, circuit breaker stuck open.

### Phase 1 protocol clarifications

- One local shard accepts selectors 0 (default) and 1. Routing keys remain opaque. The monitor detail preserves the supplied routing key, initial due time and reset instruction independently of the advancing cursor. Snapshot records carry those inputs and original admission terms because current state cannot reconstruct them.
- Dispatch reserves declared pools. A declared call charges tokens against that reservation, a scoped call obtains its own units on an acquire-on-charge pool. Report releases scoped units. Early release requires the execution declaration to opt in. Disconnection and deadline cleanup are neutral.
- A drained stream ends after the final completion acknowledgment. A timed-out or superseded attempt receives Cancel and stays charged against stream credit until the worker returns Complete or disconnects. A late completion cannot mutate the entity. Invalid live completions terminate the stream and interrupt outstanding work.
- Distinct gRPC codes distinguish conflict (AlreadyExists), CAS (Aborted), occupied (FailedPrecondition) and quota (ResourceExhausted with typed admission detail). This avoids parsing server error text. An absent retry deadline selects the execution backoff, while explicit zero is a timestamp.
- A request page may contain several receipts at one log position after fan-out. A UUID tie-breaker accompanies the descending log cursor to avoid skipping them.

The standalone exporter bounds kind labels to the first 64 interned kinds and
a shared overflow series. Worker credits are shared by all kinds served by a
stream. The aggregate counts a stream once, while the per-kind capacity is the
number of slots accessible to that kind. No raw labels from worker registration
are exported. Snapshot stage timings overlap because capture and compression
run concurrently.

### Phase 2a transport binding

RaftInternalService uses distinct methods for Vote, PreVote, AppendEntries,
TransferLeader and client-streamed InstallSnapshot. Each envelope carries
the cluster and shard selectors and a private postcard-encoded OpenRaft
message. Snapshot chunks use a typed offset and a bounded byte field.
Public topology and redirect messages carry advertised client addresses.
Clients retry explicit pre-execution redirects. Ambiguous transport failures
are retryable only for reads and idempotent submissions. Worker streams
re-register directly with the elected leader. Resource tickets never migrate.

### Phase 2a review clarifications

WatchTopology is advisory. End a healthy Worker session only after a
confirmed change to another leader. The Session RPC is authoritative for
worker authentication. A transient watch failure retries independently.

Committed writes already cross a quorum. ReadIndex protects strong reads
and a duplicate submission that returns without writing. One-hop forwarding
has a bounded request deadline, the same wire size limits as local requests
and records the ingress RPC outcome including redirects.

### Phase 2b routing

Shard 0 is reserved for topology and membership. Data RPCs with a numeric
selector use 1 as the default. Keyed RPCs use the original string ID when
the key is empty. Use the same key for later reads and cancellation.
Workers register one stream per data shard. Credits are per stream.
A cross-shard EmitBatch fails before staging any child. Pool routes are
part of the versioned topology. Private reservation traffic shares the
internal Raft listener and its authentication policy.

In Multi-Raft the RPC counter and duration families always carry a shard
label. Control uses the numeric shard ID, including 1. Node-wide Worker
and Governor ingress use `shard="node"` because registration and rejected
requests can precede a trustworthy shard selection. Single-shard series
retain their existing labels. Only the node registry exports pool usage.
An SDK redirect identifies its own shard. A mismatch with a guessed shard
requires rediscovery. Administrative commands follow at most one matching
redirect to an explicitly configured endpoint.

### Rust SDK routing and session ownership

The client shares one topology subscription across shard sessions. A job lookup
or cancellation must use the submission key in a multi-shard cluster. Helpers
without routing information fail closed when the topology has multiple shards.
Policy writes use an explicit shard number. Handler diagnostics record safe
error classifications only. Raw application errors can contain request data.

During Rust worker shutdown the session continues to receive acknowledgements
and cancellations while a pending send waits for capacity. A peer that stops
making progress for three negotiated heartbeat intervals during drain is
treated as disconnected. This bounds a stalled transport without imposing a
fixed deadline on handlers whose stream remains responsive. The outcome of
an unacknowledged completion remains ambiguous.

### v0.1.1 session and distribution clarifications

A topology watch is advisory. A confirmed route change cancels the old
stream, including setup. Before registration, caller cancellation aborts
setup immediately. After registration, shutdown requests a graceful drain.
Each Rust, Go and Python session checks inbound progress and pending
outbound writes independently during both normal operation and drain.
Three negotiated heartbeat periods without inbound frames or with a
stalled pending write end the session. This also detects a half-open
connection when the topology remains unchanged.

Cancelling business work must leave delivery of its completion to the
session until acknowledgement or explicit disconnection. A non-blocking
Governor acquisition can still wait on transport and must observe
invocation cancellation. A confirmed leader move interrupts the session
even if neither I/O pump reports an error. Worker identity is stable
across reconnects and distinct by default for separate remote workers.
Credits apply to each shard stream independently.

Topology reads may query any configured seed. Prefer the freshest valid
response within the discovery deadline. A failed seed must not mask a
successful response. Embedded engine startup and shutdown retain typed
local errors so operators can distinguish lock contention from recovery
or identity failures. The published protocol crate must contain its own
schema. All bindings derive from the same contract. The authoritative file lives
inside `crates/takt-proto/proto` for reproducible Cargo packaging. The
repository's original path links to it for existing consumers.

### Session termination and retry boundaries

A successful replacement of a connected session with the same worker ID
and shard ends the old Session RPC with ALREADY_EXISTS and a
`takt-superseded-bin` trailer carrying a serialized `Empty` marker.
An unmarked ALREADY_EXISTS may indicate an EmitBatch child conflict,
including on a 0.1.0 peer. The server reserves
outbound capacity for that terminal status. A worker receiving it stops
reconnecting. EOF alone cannot prove replacement, so workers should use
distinct IDs when they can overlap across network failures. Fencing still
applies to every attempt.

Registration must match the requested shard and negotiate a positive
heartbeat interval. Each live lease holds one credit from dispatch until
the corresponding completion acknowledgement. Reject a token for another
shard or an acknowledgement before the completion has been handed to the
stream. Retire cancellation handles on acknowledgement or disconnection.
A handler panic in an unwinding Rust task consumes the normal failure
budget. An oversized encoded completion becomes a small permanent failure
for that lease. Reconnecting for deterministic handler or encoding failures
would bypass the failure budget. A caller may limit graceful drain time.
An expired drain budget leaves unacknowledged outcomes unknown.

Worker discovery uses the worker credential. A valid topology outranks seed
errors. In the absence of a successful response, authentication failure
must never imply a single shard. Only UNIMPLEMENTED indicates a standalone
candidate. Keep the responding address and avoid replaying writes against
unrelated standalone servers. A timed routed operation spends a single
budget on requests, discovery and backoff. Neither deadline expiry nor
transport failure proves rollback.

### Named admission groups

Numeric kind and class IDs are local to a shard. An operator cannot predict
their first-use order. Both the daemon and offline importer therefore accept
the same optional TOML declarations, e.g.

```toml
job_capacity = 128
[admission.priority]
kinds = ["copy"]
classes = ["interactive"]
max_unfinished = 16
reserved_slots = 4
```

Group names are unique symbols other than the aggregate label `all`.
Omit classes for any class, or use `[""]` for the default class alone.
Each of at most 64 groups counts every matching unfinished job and active
monitor lease, including matches shared with other groups. Limits and
reservations are per data shard. The control RPC, summary and gauges use
the group names, even before the first admission.

The deployment compiles selectors in lexical order into immutable dictionary
prefixes before the first command or seed record. It binds the canonical
declarations and capacity to the volume identity and peer protocol to prevent
log replay under conflicting symbol assignments. Changing them requires a
fresh import. Empty declarations preserve the existing identity bytes,
numeric API, snapshot encoding and first-use allocation.

### Sparse batch lookup

A controller reconciling a mix of existing and new definitions needs one
read position for the whole batch. With `GetMonitorsRequest.allow_missing`
the server omits absent IDs, keeps the requested order and multiplicity for
existing IDs, and always returns a position, including an all-missing batch.
Malformed IDs remain errors. The default still fails the entire request on
a missing ID. Clients requiring the sparse semantics must treat NOT_FOUND
from older servers as an unsupported read, never as an empty batch.

`GetAdmissionBudgetsResponse.unfinished` reports the same active occupancy as
the aggregate gauge. It includes active monitor leases and excludes completed
jobs retained for lookup. The field is optional so an old server can be
distinguished from an empty shard. `job_retained` retains its existing meaning.
Two named groups that reserve slots cannot share a matching kind/class pair,
as one item must never satisfy two independent reservations.
