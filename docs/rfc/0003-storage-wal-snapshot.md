# RFC-0003: `takt-storage` — Pure-Rust Segmented Binary WAL, Async Zstd Snapshots, and OpenRaft Store

- **Status**: Draft-Authoritative
- **Crate**: `crates/takt-storage`
- **Dependencies**: `takt-core`, `tokio`, `bytes`, `crc32fast` (or `crc32c`), `postcard`, `zstd`, `sha2`, `serde`, `thiserror`, `openraft` (behind `raft` feature, enabled by default).
- **Zero C++**: No RocksDB, no `libclang`, no native C storage engine.

---

## 1. Design Goals & Quantitative Targets

1. **Unified engine for Standalone AND Multi-Raft**: One log format and one snapshot pipeline implements both standalone durability and `openraft::storage::{RaftLogStorage, RaftStateMachine}`.
2. **Single `fdatasync` per pipelined batch**: Eliminates the predecessor's double-fsync (`RocksDB + ack-floor`) and the non-atomic in-place `ack-floor` overwrite bug.
3. **Zero stop-the-world GC pauses**: Snapshot creation and old WAL segment deletion execute asynchronously off the actor thread.
4. **Crash-safe and verifiable**: Survives `SIGKILL`, power loss, torn tail frames, partial snapshots, and `ENOSPC` with strict prefix preservation (tested under `takt-sim` and real ENOSPC disk images).
5. **Performance targets (333k monitors, 120 QPS baseline)**:
   - Logical write rate: **<= 3 GiB/day** (vs ~90 GiB/day in v0.2)
   - Restart recovery (333k monitors + 10k WAL tail): **< 1.0 second** (vs 26–82s in v0.2)
   - Compaction / Snapshot pause on dispatch path: **0 ms** (vs 25–143s in v0.2)

---

## 2. On-Disk Directory Layout

```text
<data_dir>/
├── node.lock                         # Advisory exclusive flock + 16-byte immutable node_id
└── shards/
    └── shard-<id:08x>/               # e.g. shard-00000000 (Shard 0 metadata), shard-00000001
        ├── shard.meta                # Atomic-renamed immutable identity + Raft vote/purge state
        ├── wal/
        │   ├── 0000000000000001.seg  # Fixed-cap (64 MiB) append-only WAL segment; name = first_index
        │   └── 0000000000048192.seg
        └── snapshots/
            ├── manifest.bin          # Atomic-renamed pointer to latest verified snapshot
            ├── snap-<term:016x>-<idx:016x>.zst      # Immutable Zstd-compressed binary snapshot
            └── snap-<term:016x>-<idx:016x>.pending  # Unreferenced temp file (cleaned on boot)
```

### Directory Durability Invariant

Every newly created file or atomic rename MUST follow the strict POSIX durability sequence:
1. Write full file content -> `file.sync_data()` (on macOS: `fcntl(F_FULLFSYNC)` via `file.sync_all()`, matching Rust std guarantees).
2. `fs::rename(pending_path, final_path)`.
3. `File::open(parent_dir)?.sync_all()` to persist the directory entry.

`node.lock` is held for the entire lifetime of the node process; opening a directory already locked by another live process fails immediately with `StorageError::Locked`.

---

## 3. Binary WAL Segment Format

Each segment file starts with a **32-byte Segment Header**, followed by back-to-back **Log Frames**.

### 3.1 Segment Header (32 bytes, little-endian)

| Offset | Size | Field | Description |
| --- | --- | --- | --- |
| 0 | 4 | `magic` | `b"TKSG"` (`0x544B5347`) |
| 4 | 2 | `format_version` | `1` (unknown versions fail closed) |
| 6 | 2 | `flags` | Reserved `0` |
| 8 | 4 | `shard_id` | `u32` |
| 12 | 4 | `header_crc` | `CRC32C` over bytes `0..12` + `16..32` |
| 16 | 8 | `first_index` | Expected `log_index` of the first frame in this segment |
| 24 | 8 | `created_at_ms` | Diagnostic creation timestamp (never affects determinism) |

### 3.2 Log Frame Format (24-byte Header + Payload, little-endian)

| Offset | Size | Field | Description |
| --- | --- | --- | --- |
| 0 | 4 | `magic` | `b"TKFR"` (`0x544B4652`) |
| 4 | 4 | `payload_len` | `u32`, strictly `<= 4 MiB` (`MAX_FRAME_BYTES`) |
| 8 | 8 | `log_index` | Strictly consecutive `u64` (`prev + 1`, starts at 1) |
| 16 | 4 | `header_crc` | `CRC32C` over bytes `0..16` |
| 20 | 4 | `payload_crc` | `CRC32C` over `payload[0..payload_len]` |
| 24 | `N` | `payload` | `postcard`-encoded `LogEntry` (`term`, `entry_kind`: `Normal(CommittedBatch)` / `Membership` / `Blank`) |

### 3.3 Torn-Tail Recovery Rules (Strict Safety)

On shard open, `WalReader` scans segments in strictly ascending `first_index` order:
1. **Middle segment corruption = HARD ERROR (`StorageError::Corrupted`)**: Any bad magic, header CRC mismatch, payload CRC mismatch, or truncated frame in a **non-final** segment MUST fail startup. Never silently skip middle corruption.
2. **Final segment tail tolerance**:
   - In the **last** segment only, if remaining bytes `< 24` OR header/payload is incomplete/CRC-invalid at the exact tail (representing an unacknowledged write interrupted by `SIGKILL`/power loss), AND there are **zero valid frames after it**, truncate the file cleanly at the exact offset of the last valid frame and `sync_data()`.
   - A torn tail can span multiple frames from one unsynced write. Ignore
     unverified header lengths and search the entire suspect suffix for a
     later valid frame before truncating. Bound the search by the larger of
     the group or single payload limit plus one frame header. A valid later
     frame makes this middle corruption, even in the final segment.
   - **Safety proof**: In Raft mode, committed entries are replicated on a quorum; in standalone mode, an acknowledgment is NEVER returned to the caller until **after** `fdatasync` completes, so any truncated tail frame was never acknowledged.
   - Any gap (`log_index != expected_prev + 1`) anywhere in the active range `[purged_index + 1 ..= last_index]` is a **HARD ERROR**.
3. **Segment Rollover**: When `active_segment.len() + frame_len > segment_size_bytes` (default `64 MiB`), open a new segment named `<next_index:016>.seg`, write and sync its 32-byte header, sync the `wal/` directory, and switch the active writer handle.

---

## 4. `WalIo` Abstraction & Adaptive Pipelined Group Commit

To keep `takt-storage` testable under DST (`takt-sim`) and future-proof for optional `io_uring`, physical file I/O is abstracted behind a narrow synchronous trait:

```rust
pub trait WalIo: Send + 'static {
    type File: WalFile;
    fn open_or_create(&self, path: &Path) -> io::Result<Self::File>;
    fn rename(&self, from: &Path, to: &Path) -> io::Result<()>;
    fn remove(&self, path: &Path) -> io::Result<()>;
    fn sync_dir(&self, path: &Path) -> io::Result<()>;
    fn list_dir(&self, path: &Path) -> io::Result<Vec<String>>;
}

pub trait WalFile: Send + 'static {
    fn write_vectored_all(&mut self, bufs: &[IoSlice<'_>]) -> io::Result<()>;
    fn sync_data(&mut self) -> io::Result<()>;
    fn truncate(&mut self, len: u64) -> io::Result<()>;
    fn read_at(&self, offset: u64, buf: &mut [u8]) -> io::Result<usize>;
    fn len(&self) -> io::Result<u64>;
}
```

### Dedicated Writer Thread + Adaptive Pipelining (Zero Artificial Sleep!)

Each shard (or shared I/O worker pool for multi-shard nodes with many shards) runs a **dedicated OS thread** (`std::thread::Builder::new().name("takt-wal-...")`) receiving `WriteRequest` batches over a bounded channel (`crossbeam_channel` or `std::sync::mpsc`):

```text
Loop on dedicated WAL writer thread:
  1. Blocking recv() for first WriteRequest -> push into batch
  2. Non-blocking drain (try_recv()) of ALL already-queued WriteRequests
     up to max_batch_entries (128) or max_batch_bytes (2 MiB)
  3. Encode frames once into reusable scratch buffer (zero per-request Vec churn)
  4. Single write_vectored_all() + single sync_data() (F_FULLFSYNC on macOS)
  5. Complete all oneshot callbacks in the batch with Ok(()) or Err(StorageError)
```

**Why this destroys fixed-timer batching (2ms / 55ms)**:
- When idle (1 request arrives): **0 ms artificial delay** — immediately writes and syncs.
- Under heavy load (1,000+ QPS): while the disk takes 0.5–1.5 ms for `fdatasync`, all requests arriving during that window automatically accumulate in the channel and get flushed together in **1 single `fdatasync`** on the very next loop iteration!
- **Never touches Tokio `spawn_blocking` threads** and **never holds a `std::sync::Mutex` on a Tokio worker thread**.

### Raft Log Truncation (Conflict Resolution)

When `openraft` detects a log conflict on a Follower (`truncate(from_index)`):
- Locate the segment containing `from_index`.
- Delete all newer segments (`first_index > segment.first_index`).
- Truncate that segment at the exact byte offset of `from_index` (tracked in an in-memory sparse `SegmentIndex`: every 256th entry offset + segment boundaries) and `sync_data()`.

---

## 5. Zero-Stall Asynchronous Zstd Snapshot Pipeline

### 5.1 Binary Snapshot Format (`snap-<term>-<idx>.zst`)

No JSON! Snapshots use a **streaming versioned binary format compressed with Zstd (level 3)**:

```text
Snapshot File (uncompressed stream inside Zstd frame):
  [SnapshotHeader]
    magic: [u8; 4] = b"TKSN"
    format_version: u16 = 1
    shard_id: u32
    last_included_term: u64
    last_included_index: u64
    membership_bytes: Vec<u8>    # OpenRaft StoredMembership (empty in standalone)
  [StringTablesSection]          # Interned kinds, classes, policies, execution specs
  [PoliciesSection]              # SchedulePolicy definitions
  [QuotasSection]                # Active QuotaWindows
  [MonitorsSection]              # Count + compact binary MonitorSlot records
  [JobsSection]                  # Count + compact binary JobSlot records
  [RequestsSection]              # Count + retained RequestReceipts
  [SnapshotTrailer]
    sha256: [u8; 32]             # SHA-256 over entire uncompressed stream prior to trailer
```

`manifest.bin` (small fixed binary + CRC32C) atomically points to the latest committed `(term, index, file_len, compressed_sha256, uncompressed_sha256)`.

### 5.2 How Zero-Stall Async Snapshotting Works

To avoid BOTH cloning 333k objects synchronously AND blocking the shard actor during compression/disk write:

1. **Snapshot Trigger**: Triggered asynchronously when uncompacted WAL bytes exceed `snapshot_threshold_bytes` (default `256 MiB`, configurable) OR when `openraft` requests snapshot installation.
2. **Fast CoW / Epoch Chunked Capture (< 5–10 ms total pause or chunked micro-slices)**:
   - Because `MonitorSlot.payload` (`Bytes`) and `ExecutionSpec` (`Arc`) are reference-counted, capturing a snapshot view does NOT deep-copy payloads or policies.
   - **Chunked Cooperative Capture**: The shard actor copies monitors/jobs into an immutable `SnapshotChunk` channel in bounded slices (e.g., 4,096 monitors per actor turn, taking `< 0.5 ms` per slice!).
   - **Handling concurrent mutations across slices (Consistent Cut via Copy-on-Write Undo Buffer `SnapshotCut`)**:
       - At cut start `(cut_term, cut_index)`, the actor activates a tiny `cut_old_values: FxHashMap<EntityKey, OldValue>` capture buffer!
       - Any entity mutated *after* `cut_index` that has not yet been emitted by the background cursor saves its **pre-cut value** into `cut_old_values` (a few hundred entries during a 2-second snapshot!).
       - Each cooperative slice reads `cut_old_values.remove(&key).unwrap_or_else(|| live_value.clone_shallow())` and sends it to the background Zstd encoder thread!
       - Once all slices finish, `cut_old_values` is dropped (empty!).
   - **Result**:
     - **Exact point-in-time linearizable snapshot at `(cut_term, cut_index)`**!
     - **Peak extra RAM**: Only the ~0.1% of entities modified during the ~1-second snapshot window (< 2 MiB instead of 900 MiB of 3× clones)!
     - **Max single actor turn latency**: **< 1 ms** (effectively **0 ms GC pause**)!
3. **Background Compression & Atomic Publish**:
   - Dedicated background thread streams chunks into `zstd::Encoder` + `Sha256` into `snap-<term>-<idx>.pending` -> `sync_data()` -> `rename` -> `sync_dir` -> update `manifest.bin` atomically -> delete superseded WAL segments whose `last_index <= safe_purge_index` (in Raft mode, `safe_purge_index` respects `openraft`'s `purge(log_id)` so slow followers can still replicate or receive `InstallSnapshot`!).

---

## 6. OpenRaft Storage Integration

`takt-storage` provides two clean adapters implementing `openraft` v0.9/v0.10 traits:

- **`TaktLogStore`**: Implements `RaftLogStorage` backed directly by the shard's segmented WAL + `shard.meta` (persisting `Vote` and `last_purged_log_id` atomically via `rename + sync_dir`).
- **`TaktStateMachine`**: Implements `RaftStateMachine`:
  - `apply(entries)` -> feeds `CommittedBatch` entries into `ShardState::apply_batch(...)` and resolves caller `oneshot` receipts on the Leader.
  - `begin_receiving_snapshot()` / `install_snapshot()` -> streams Zstd snapshot bytes directly to disk, verifies `SnapshotTrailer` SHA-256, atomically swaps `manifest.bin`, and atomically replaces in-memory `ShardState`.
  - `get_snapshot_builder()` -> invokes the `SnapshotCut` zero-stall async builder above.

**Standalone mode** uses the exact same `WalWriter` and `SnapshotStore` without Raft network overhead — a standalone shard is structurally identical on disk to a 1-node Raft shard, making single-node -> 3-node cluster migration a pure metadata/snapshot operation!

---

## 7. Storage Budget & Backpressure (Completion Reserve)

To prevent a full disk from deadlocking in-flight completions:
- `soft_bytes` (default `50%` of `max_wal_bytes`): triggers background async snapshot & segment purge.
- At the admission limit (default 75% of `max_wal_bytes`), reject new work
  (`SubmitJob`, `UpsertMonitor`, `EmitBatch`) with `StoragePressure` if the
  projected size exceeds the limit. Count all buffered frames including the
  incoming frame and any rollover header. The reserve remains available for
  `Complete`, `Cancel`, `Acknowledge` and `Reclaim`.
- `hard_bytes` (100%): rejects all writes cleanly before filling the filesystem.
- Admission checks read an atomic `AtomicU64` (`used_wal_bytes`) updated by the WAL writer — **zero mutex lock, zero double serialization**!

### Phase 0 implementation clarifications

Use the pure Rust `zstd-native` streaming codec at level 3 to avoid native
bindings. The standalone snapshot records the admission configuration and
logical clock with the string tables, and frames bounded section records with
lengths for incremental decoding. A cut is pumped cooperatively by the caller
until publication completes. Only sealed segments covered by a published
manifest may be deleted. The active segment can contain a covered prefix.
OpenRaft adapters and conflict truncation belong to RFC-0006 Phase 2a.

### Phase 2a storage binding

OpenRaft 0.10 uses index zero for the bootstrap membership. Reserve that
index exclusively in HA mode so subsequent log indices, fencing tokens and
snapshot positions agree without translation. Use single-term-leader mode
so the committed leader ID is exactly the term. The TKSG/TKFR envelopes and
normal postcard delta stay identical. Membership and blank entries advance
the applied position without a domain mutation. A proposal that lost its
predicted term or index is a deterministic no-op on every replica, and its
caller receives no success. This prevents an ambiguous write from being
applied against a different prefix.

HA owns its own shard directory and lock identity. Store cluster identity,
vote, committed and purged positions in an atomic checksummed shard.meta.
Do not open a standalone directory as a new cluster. The snapshot header
binds the OpenRaft snapshot metadata (including membership) to the state
digest. Use the last replicated clock in the cut header because scheduler
wakeups are local. A verified snapshot is published before notifying Raft
that it may purge. Only the log store may truncate or purge replicated WAL.

### Phase 2a snapshot lifecycle

OpenRaft 0.10.2 removed the public snapshot ID from SnapshotMeta. Its serde
compatibility slot always serializes an empty string. Takt therefore owns
the nonempty build ID in ImageMeta alongside the checksums, persists it in
the manifest and sends it in the private InstallSnapshot header. The ID
includes the log position and a random build suffix. Legacy images retain
their position-based filename and original metadata binding on recovery.

An ordered cut belongs to exactly one builder. Dropping the builder or its
build future queues generation-checked cleanup on the shard owner. Stale
capture or abort events must never touch a later cut. A receiver stages
chunks in a named pending file in the destination snapshot directory and
publishes that file by rename after verification.

### Multi-Raft storage

Each replica has its own shard directory, segment headers and identity.
Both snapshot receivers and builders resolve the local shard path with
`std::path::absolute` before checking the pending file parent.

In Multi-Raft mode the independent per-shard journals share an additional
node-local commit-position log. Replacing and syncing a separate metadata
file for every committed index serialized writes on a shared device.
The node writer now combines pending position records under one durable
barrier. Each record identifies the shard storage identity, term and index
and carries CRC32C. Recovery merges the latest position with shard.meta
before validating the WAL. Vote and purge writes still synchronously
checkpoint shard.meta. This coalesces flushes only and creates no
cross-shard transaction or shared volume between nodes.

### Raft write completion

The WAL owner may coalesce consecutive append requests up to a bounded batch.
A read, vote, truncation, purge or commit marker is a FIFO barrier. Returning
from append means queued. Only IOFlushed after sync acknowledges durability.
Failure fences the writer and fails outstanding callbacks.

### Portable import and replica compatibility

A v1 seed represents keyed collections. First reserve the symbol prefix of
the configured admission plan. Then, before allocating any further IDs,
visit policies by name, rules by (outcome tag, variant), quota pools by name,
Monitors and Jobs by canonical UUID, and receipts by Job UUID. Order each
execution specification's distinct demands by resource name. Duplicate keys
remain invalid. A replicated delta can reuse a kind, class, policy or execution
specification by numeric ID alone. Replicas must agree on all these bindings
before serving. The single-shard Raft storage identity orders voters by node ID,
as at daemon startup.

Imported reclaimable Jobs must precede live completions in the FIFO even
after a snapshot rebuild. If source reclamation positions are tied or exceed
the import index, rank them at the import index by source position, breaking
ties by Job UUID. Preserve already compatible positions. This translation
leaves the accepted positions in Job and request history unchanged.

The offline import and verification digest uses the `takt-state-v2` domain.
It covers the ordered intern tables (including unused entries), raw references,
admission budget and replicated state. Runtime queues and the local clock are
excluded. Snapshot and WAL encodings are unchanged. Recompute every member's
digest with the same tool version before comparing existing images. If they
disagree, do not start the cluster from those images. Reimport the same seed
into fresh directories for all members.

A retained request receipt without a Job must carry a terminal summary so
the original request can still be resolved. Attached receipts must agree
with the Job's request key, accepted term and index. Only terminal Jobs have
summaries, and their outcome, failure count and last attempt must match.
Reject invalid seeds before writing any shard files.

Portable monitor rows may include `"round":"suspended"` for an unfinished
serial attempt with no live lease. A suspended round requires a positive
last attempt and, while enabled, a continuation deadline. Deleted or
parallel monitors cannot carry suspended rounds. A parallel monitor has
no shared checkpoint. Missing `round` defaults to `idle` for legacy seeds.
A converter must explicitly identify unfinished work because neither a
checkpoint nor a deadline alone identifies a suspended round.
