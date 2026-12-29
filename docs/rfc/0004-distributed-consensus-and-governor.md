# RFC-0004: Native Distributed Architecture (`takt-cluster` Multi-Raft & `takt-governor`)

- **Status**: Draft-Authoritative
- **Crates**: `crates/takt-cluster`, `crates/takt-governor`

---

## 1. Unified Execution Topology: Standalone -> HA Single-Shard -> Multi-Raft

`takt-cluster` exposes a unified `ConsensusPort` abstraction so higher layers (`WorkerSessionHub`, gRPC control handlers, embedded Rust SDK) work identically across all three deployment modes:

| Mode | Raft Groups | Nodes | Storage | Failover | Best For |
| --- | --- | --- | --- | --- | --- |
| **Embedded** | 0 (`LocalConsensus`) | 1 (in-process) | Local WAL or Ephemeral Memory | Process restart | Rust apps embedding Takt directly |
| **Standalone** | 0 (`LocalConsensus`, 1..N shards) | 1 | Local WAL | Pod/process restart | Local dev, single-box deployments |
| **HA Single-Shard** | 1 Meta (or static) + 1 Data Shard | 3 or 5 | Local NVMe/PVC per node (NO shared PVC!) | Automatic ~1–2s leader failover | Up to ~1M monitors / ~10k QPS with zero SPOF |
| **Multi-Raft Cluster** | Shard 0 (Metadata) + `N` Data Shards | 3..15+ | Local NVMe/PVC per node | Per-shard automatic failover + horizontal scale | 1M–10M+ monitors, multi-tenant isolation |

---

## 2. Multi-Raft Design (`crates/takt-cluster`)

### 2.1 Shard 0 — Cluster Metadata Raft Group

Shard 0 is a lightweight, low-churn `openraft` group replicated across all voting nodes (3 or 5 voters) storing the authoritative cluster topology:

```rust
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusterTopology {
    pub epoch: u64,                             // Monotonic topology version
    pub cluster_id: uuid::Uuid,
    pub total_shards: u32,                      // Fixed virtual shard count (e.g. 1, 16, 64)
    pub nodes: BTreeMap<NodeId, NodeDescriptor>,
    pub shards: BTreeMap<ShardId, ShardDescriptor>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeDescriptor {
    pub id: NodeId,
    pub client_addr: String,    // Public/in-cluster gRPC endpoint for Control/Worker/Governor
    pub raft_addr: String,      // Internal mTLS Raft RPC endpoint
    pub zone: String,           // Failure domain hint (rack / AZ / k8s node)
    pub draining: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShardDescriptor {
    pub shard_id: ShardId,
    pub voters: Vec<NodeId>,        // e.g. 3 nodes across failure domains
    pub learners: Vec<NodeId>,      // Used during safe shard migration/rebalancing
    pub leader_hint: Option<NodeId>,
    pub term_hint: u64,
}
```

**Design discipline**:
- `total_shards` is chosen at cluster bootstrap (`1` for compact HA; `16` or `64` for horizontal clusters).
- Every client/worker key maps deterministically via `xxhash3_64(shard_key) % total_shards + 1` (Data Shards are `1..=total_shards`; `ShardId(0)` is reserved for metadata).
- If the caller omits `shard_key`, default `shard_key = monitor_id` / `job_id`. Callers requiring atomic cross-entity operations (`Monitor -> EmitBatch`, `Job + QuotaPool`, `Job + ExclusiveKey`) MUST pass a common `shard_key` (e.g., tenant or quota pool ID) so all affected entities live in the same Data Shard.
- **No cross-shard 2PC**: If a batch references entities routed to a different shard, the shard immediately rejects it with `InvalidArgument("cross-shard mutation rejected")`.

### 2.2 Data Shards (`ShardId(1..=N)`) & Raft Network Multiplexing

All Raft groups on a node share ONE multiplexed `tonic` mTLS HTTP/2 server (`RaftInternalService`), carrying `shard_id` in each `AppendEntries`, `Vote`, and `InstallSnapshot` RPC:
- **Zero port explosion**: One internal Raft port (default `7420`) serves Shard 0 and all `N` Data Shards.
- **Per-shard Actor Isolation**: Each Data Shard owns:
  - Its own `openraft::Raft<TaktTypeConfig>`,
  - Its own `ShardState` (single-owner, zero cross-thread lock contention),
  - Its own WAL directory (`shards/shard-<id>/`) and dedicated/pooled WAL writer channel,
  - Its own `ArcSwap<ShardMetricsSnapshot>` read projection.
- **Leader Election & In-Flight Recovery**:
  - When a node becomes Leader for `ShardId(s)` at new `term`:
    1. Waits for `openraft` to apply up to the leader's initial blank/noop log entry (guaranteeing full committed state visibility).
    2. Scans only the small active in-flight set (`in_flight_monitors` + `running_jobs` — O(active), NOT O(total_monitors)!) and commits ONE batched `Command::RecoverInFlight { term, retry_at }` resolving unknown prior-term attempts (`Running -> Scheduled`, `Cancelling -> Cancelled`).
    3. Opens dispatch for `ShardId(s)` and updates `leader_hint` in Shard 0 (best-effort async notification).

### 2.3 Linearizable Reads vs Fast Telemetry Reads

- **Control Plane Strong Reads (`GetMonitor`, `GetJob`, `GetRequest`, `GetQuotaUsage`, `ListMonitors`)**:
  - Default `Consistency::Linearizable`: calls `raft.ensure_linearizable()` (OpenRaft `ReadIndex` / leader lease) before reading `ShardState`, guaranteeing zero stale reads after failover.
  - Optional `Consistency::Eventual`: reads local applied state on any node without a quorum round-trip.
- **Health & Metrics (`/readyz`, `/metrics`, `Observe`)**:
  - Always lock-free local `ArcSwap<ShardMetricsSnapshot>::load()` — zero Raft round-trip, zero actor hop!

### 2.4 Smart Routing & Transparent Forwarding

- Every gRPC response header/error carries `x-takt-topology-epoch`.
- When a Control request reaches a non-Leader node:
  - By default (`forwarding = true` for unary control RPCs), the node transparently forwards the request over an internal connection pool to the known Leader (with hop limit = 1) OR returns a structured `NotLeader { shard_id, leader_node_id, leader_addr, topology_epoch }` status so smart SDKs immediately update their routing cache and retry directly!
- For `WorkerSession` bidirectional streams, non-Leaders ALWAYS return `NotLeader { leader_addr }` immediately so Workers maintain direct 1-hop streams to each shard Leader.

---

## 3. Off-WAL Distributed Resource Governance (`crates/takt-governor`)

Resource pools (concurrency limits, token-bucket rate limiters, circuit breakers) are **100% volatile in-memory state** and NEVER enter WAL or Raft.

### 3.1 Local Event-Driven Engine (Zero Polling CPU)

Eliminates every flaw of the predecessor's `CallQueue`:

- **Interned Pool Array**: Up to 256 configured pools stored in a flat `Vec<PoolState>` indexed by `PoolIdx(u16)` (O(1) lookup, zero `BTreeMap<String, _>` lookup on the hot path).
- **Single-Mutex Short Critical Section (or Dedicated Event Loop)**:
  - `Governor` runs as an independent Tokio task (or sharded by pool group) — completely isolated from WAL/Raft I/O.
  - NO nested mutexes (`held` -> `pools` lock ordering completely eliminated because leases live inside the single Governor actor!).
  - **Event-driven wakeup**:
    - Each `PoolState` holds a `VecDeque<WaiterId>` of waiting compound requests blocked on that pool.
    - When concurrency is released (`Release` / `ReportCall` / lease drop) OR a circuit half-open / token refill timer fires in a **min-heap `BinaryHeap<Reverse<(Instant, PoolIdx)>>`**, ONLY the waiters subscribed to that specific `PoolIdx` are re-evaluated!
    - **Zero unrelated-traffic polling** (`0%` idle CPU even with 10,000 unrelated RPCs/sec!).

### 3.2 Atomic Compound Acquisition (`AcquireBatch`)

Supports acquiring 1..=16 pools simultaneously (e.g. `[global_api_pool, per_identity_pool_3]`):

```rust
pub struct AcquireDemand {
    pub pool: String,
    pub tokens: u32,       // Rate tokens (> 0)
    pub units: u32,        // Concurrency units (typically 1 for scoped call)
    pub scoped: bool,      // Late-bound invocation-scoped pool (acquire_on_charge)
}

pub struct AcquireGrant {
    pub pool: String,
    pub ticket: CallTicket, // Monotonic per-lease ticket for idempotent ReportCall
}
```

- **Two-phase dry-run + commit** inside the Governor actor:
  1. Check ALL demanded pools (concurrency, refilled token count, circuit gate availability).
  2. If ANY pool cannot satisfy: **zero mutations occur**; compute exact blocking `(pool_idx, wait_cause, earliest_ready_instant)` and register the waiter on ONLY that blocking pool (or return `ResourceDeferred { cause, retry_after_ms }` if `wait_mode == NonBlocking`).
  3. If ALL pools satisfy: atomically deduct units/tokens, allocate `CallTicket`s, bind to `(lease_id, fencing_token)`, and complete the caller's `oneshot`.
- **Automatic Leak Protection**:
  - Every `GovernorLease` is tied to an active `WorkerSession` + `LeaseId` + `deadline`.
  - If the Worker stream disconnects or the invocation deadline expires, `Governor` automatically releases all held concurrency units and completes pending circuit probes as `CallOutcome::Neutral` (never poisoning circuit health on cancellations!).

### 3.3 Distributed Routing for `ResourceGovernor`

How `Governor` scales seamlessly from 1 node to a Multi-Raft cluster:

1. **Single-Shard HA (3 nodes, 1 Data Shard)**:
   - The active Data Shard Leader is also the sole active `Governor` owner.
   - Workers send `GovernorService` RPCs directly to the Leader (same TCP/HTTP2 connection as `WorkerSession`).
   - On Leader failover, volatile buckets/leases start fresh on the new Leader and reconnecting workers re-register cleanly within ~1s.
2. **Multi-Shard Horizontal Cluster (`N > 1`)**:
   - Every configured `ResourcePool` deterministically maps to a single **Pool Owner Node** via **Rendezvous Hashing (HRW)** over the sorted non-draining nodes in `ClusterTopology`:
     `owner(pool_name) = argmax_{node in healthy_nodes} xxhash3_64(pool_name, node.id)`
   - **Routing**:
     - Smart Workers / SDKs look up `owner(pool)` from cached `ClusterTopology` and send `AcquireBatch` directly.
     - What about compound `AcquireBatch([pool_A, pool_B])` where `pool_A` and `pool_B` hash to different owners?
       - Support an explicit **`affinity_group`** field on `ResourcePoolPolicy` (e.g. `global_cm` and `cm_identity_*` share `affinity_group = "cm"`).
       - Rendezvous hashing hashes `affinity_group.unwrap_or(pool_name)` — guaranteeing all co-acquired pools land on the **exact same Pool Owner node** for single-hop, lock-free atomic acquisition!
   - **Optional Micro-Lease Token Batching (Phase 2b optimization)**:
     - For high-QPS pure rate-limit pools (`per_second >= 200`, `concurrency == unlimited`), Workers may optionally lease 50ms micro-batches of tokens from the Pool Owner to eliminate per-call network RTT.

---

## 4. Kubernetes & Production Deployment Model (Zero PVC Hacks)

Because Takt has native Raft consensus:
- Deploy as a standard Kubernetes **`StatefulSet`** (`replicas: 3`, `podManagementPolicy: Parallel`) with **`volumeClaimTemplates` backed by node-local NVMe/SSD (`local-path` / `openebs-local`)** — NO Longhorn 2× replicated network block storage needed (Raft IS the replication!).
- Expose a standard **Headless Service** (`clusterIP: None`) for initial seed discovery & direct Pod-to-Pod Raft + client routing, plus a normal ClusterIP Service for bootstrap `GetTopology` and Web Console UI.
- **Rolling Upgrade Procedure**:
  1. K8s sends `SIGTERM` to Pod-2 (Follower or Leader).
  2. If Pod-2 leads any shard, it gracefully transfers Raft leadership (`transfer_leadership`) to an up-to-date follower (< 200 ms), drains active streams, flushes WAL, and exits cleanly.
  3. Pod-2 restarts with new binary, replays local WAL (< 1s), catches up via Raft `AppendEntries`, and marks `/readyz = 200`.
  4. Zero manual `EndpointSlice` patching, zero file-lock contention, zero cluster downtime!

### Local timer implementation

Phase 1 uses Tokio's shared timer wheel for exact waiter deadlines in place of a second timer heap. Each waiter subscribes to one blocking pool and its lease lifetime. No periodic sweep runs. A per-pool ordered map permits immediate removal of cancelled waiters, including those in the middle of the queue.

### Phase 2a static membership

Use one static voter map and one explicitly designated bootstrap node.
There is no metadata group in this phase. Only a fresh designated node
may initialize the group. Every member must have its own persistent volume.
The elected term and leader availability determine the topology epoch.
OpenRaft applies its initial blank before the actor recovers older leases
in batches of at most 64. This bound preserves the core transaction limit.
The internal endpoint multiplexes typed RPC methods by cluster and shard.
Deny non-loopback plaintext peers. Use a dedicated mutual TLS trust root
for replication, separate from public client credentials.

### Phase 2b implementation rules

A missing shard count or a count of one preserves static HA. Larger counts
start a separate metadata group and data groups on the same listener. Only
the metadata leader proposes topology changes. The committed protobuf bytes
are an opaque, bounded value in shard zero and participate in snapshot undo.
The epoch advances per committed change. Leader hints are advisory and may
lag elections. Bootstrap ownership rotates over sorted voters starting at
the configured bootstrap node. Membership changes use OpenRaft learners
and joint consensus. Bootstrap descriptors must be kept for cold starts.

Hash the exact UTF-8 routing key with unseeded XXH3-64. For HRW use the
node ID as the unsigned 64-bit XXH3 seed and prefer the smaller node ID
on ties. Publish the pool placement in the topology so SDKs need no
privileged configuration access. Exclude unavailable and draining nodes.
Explicitly different affinity groups cannot form one compound request.
Reservations remain volatile. Private peer RPCs bind owner leases to
the dispatch token and deadline. Closing or fencing a stream releases them.

Distinct pools in a compound request require the same explicit nonempty
affinity group. A placement collision cannot guarantee co-location after
membership changes. Only declared resource owners and owners of pools
that support acquisition on charge need a dispatch reservation. The shard
owner processes ordered machine events while waiting and discards a plan
if its base has advanced. Removal requires a healthy majority of each
resulting voter set, including the metadata group.

### Runtime ownership and shutdown

Actor isolation means a single task owns the shard on the shared Tokio runtime.
Only the disk writers need blocking threads. While awaiting quorum or resource
owners, the task continues to apply state machine events to avoid a circular
wait. A changed prefix invalidates a pending reservation plan. Raft metrics
changes and the quorum lease deadline drive role changes. Metrics text is
encoded on demand from published counters, so idle replicas do no formatting.
The last external engine handle initiates cancellation. Explicit shutdown also
waits for tracked tasks and disk threads, including on partial startup failure.
The internal listener stays available during leadership transfer and worker
drain. At final cancellation the node stops accepting peers, signals HTTP/2
graceful shutdown and awaits the accepted connections. After one second it
aborts any remaining sockets, including stalled snapshot streams. A peer can
then reconnect to the same address after an in-process restart.
