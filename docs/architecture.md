# How Takt commits work

A Monitor owns recurring state and its next window. A Job represents a one-off invocation with independent retention. Workers pull by advertising kinds and credits. The engine chooses eligible work, commits its lease, then dispatches it. An attempt may be delivered again after failure. Use idempotency or an external fence for side effects.

| Boundary | Responsibility |
| --- | --- |
| [Core](rfc/0002-core-state-machine.md) | Deterministic clock inputs, cadence transitions, retention, receipts, quotas and admission. A transaction validates against a sparse overlay and produces a delta. Wheels, fair queues and the active lease index avoid whole-state scheduling scans. |
| [Durability](rfc/0003-storage-wal-snapshot.md) | Local group commit syncs CRC32C-framed segments. A cut preserves pre-change values while compressed snapshots stream to disk. Recovery verifies the snapshot and replays the durable suffix. |
| [Replication](rfc/0004-distributed-consensus-and-governor.md) | A single Tokio task owns each shard and applies committed state. Raft persists votes and logs per voter. A new leader applies its initial marker, recovers the indexed active set and fences obsolete attempts before dispatch. |
| [Clients](rfc/0005-protocol-sdks-ui-observability.md) | Local Rust handlers use channels. Remote workers maintain direct bidirectional sessions. Control reads use ReadIndex by default or local eventual state on request. |

## Placement and consistency

Standalone and static HA use data shard 1. Multi-Raft hosts metadata group 0 and groups 1 through N on each voter. Placement hashes the UTF-8 shard key or canonical ID with XXH3. Fix the group count at creation. Use a common key for atomic fan-out, exclusive admission and related quota state. The metadata leader publishes membership and assigns pools by rendezvous hashing. A compound resource request needs a common affinity group and owner. Permits and circuit state are transient. Durable charges and job state live in the data shard.

## Runtime ownership

The [actor mailbox](../crates/takt-cluster/src/runtime.rs) serializes commands. A local commit awaits the WAL owner. A replicated commit polls its own proposal and incoming state machine events together. Reservations follow the same rule and discard a stale plan if the applied prefix moves. A new leader must apply its initial blank before accepting membership changes.

Each Raft WAL has a bounded queue of 64 requests. An append reserves capacity asynchronously. Until admission, cancelling the append fails its callback. After admission, the writer owns completion through sync. The [state machine](../crates/takt-storage/src/raft/machine.rs) derives its shard and directory from the locked log store. Snapshot builders keep the volume alive through final publication, even when the calling future is cancelled.

The [node supervisor](../crates/takt-cluster/src/scope.rs) tracks replicas, discovery streams, the internal listener, resource expiration and disk thread joins. Only external handles keep the node alive. Dropping the final handle requests cancellation. Draining ends topology watches, rejects new registrations and closes worker streams after their last acknowledgement is queued. Await shutdown before reopening a directory to wait for file locks and listener release.

The [governor](../crates/takt-governor/src/lib.rs) indexes deadlines by time and sequence number. A timer drives expiration, and synchronous callers reap overdue leases on access. Capacity release wakes the queue head. A changed blocking reason can move a request from an event wait to a rate deadline. A failed half-open probe also rearms the circuit timer. If a compound acquisition must wait on a second pool, the first pool can wake its next waiter. Remote close requests have a concurrency bound of 128 per shard. If a close cannot be sent, the remote owner releases the lease at expiry.

## Management plane

The [HTTP layer](../crates/takt-cluster/src/admin.rs) projects metadata on the owning task. Summary work is bounded by 65 kind buckets, 18 display states and at most 64 quota windows and admission groups. A cursor visits at most 2,048 slots and returns at most 200 rows. Cluster-wide worker and pool queries gather projected state from peers with a 60 ms timeout. Missing observations are explicit. A dashboard refresh is an observation across replicas, without a distributed transaction.

The health handler needs no scheduler state. Readiness reads atomics. Static metric families reuse handles. A Multi-Raft scrape merges families on the blocking pool and caches the result for 250 ms. Idle nodes do no text encoding. Worker IDs, entity IDs, request fields, checkpoints and failure details are excluded from metric labels. See the [design overview](rfc/0001-takt-architecture.md), [wire contract](../crates/takt-proto/proto/takt/v1/takt.proto) and [verification plan](rfc/0006-dst-verification-and-migration.md).
