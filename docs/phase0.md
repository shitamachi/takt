# Phase 0 verification

The scope and thresholds come from [RFC-0006 §3](rfc/0006-dst-verification-and-migration.md#3-phased-delivery-plan--quantitative-acceptance-gates).
This record covers one local standalone shard on 2026-12-28. Rust 1.100.0 ran on an Apple M4 with macOS 27.3.1.

See the [review rerun](#phase-0-review-rerun) for results after the correctness fixes.

## Reproduce

Run from the repository root. The [benchmark](../crates/takt-storage/src/bin/phase0.rs) uses a disposable directory on the system temporary volume. It needs a POSIX `ps` reporting RSS in KiB and a filesystem supporting durable directory barriers. Timing depends on storage latency and host scheduling.

```sh
cargo fmt --all --check
cargo clippy --workspace --all-targets --all-features --locked -- -D warnings
cargo test --workspace --all-features --locked
PROPTEST_CASES=1024 cargo test --workspace --all-features --locked
export CARGO_TARGET_DIR="$(mktemp -d)"
cargo build --workspace --release --all-features --locked
"$CARGO_TARGET_DIR/release/phase0"
```

The build took 9.27 seconds with a fresh target directory and cached crate downloads. The release graph uses the Rust `zstd-native` encoder and decoder. No C++ dependencies, native database engines or libclang are required.

## Initial results (29996c9)

| Gate | Observed | Threshold |
| --- | ---: | ---: |
| 333,673 indexed live monitors | 96.89 MiB RSS | ≤ 140 MiB |
| 120 QPS logical WAL | 115.00 B/round, 1.1104 GiB/day | ≤ 3 GiB/day |
| Snapshot plus 10,000 tail frames | 0.2365 s | < 1 s |
| Commit p99 during snapshots at 2,000 QPS | 9.392 ms | < 15 ms |
| Dropped rounds and snapshot turns ≥ 1 ms at 2,000 QPS | 0 and 0 | 0 and 0 |

| Target QPS | Achieved QPS | Rounds | Monitors per batch | Snapshots | Concurrent commits | Concurrent p99 | Longest snapshot turn |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 120 | 120.31 | 360 | 2 | 0 | 0 | — | — |
| 2,000 | 2,004.56 | 6,016 | 32 | 8 | 279 | 9.392 ms | 0.133 ms |
| 5,000 | 5,007.09 | 15,040 | 64 | 7 | 326 | 8.134 ms | 0.078 ms |

### Measurement boundaries

- All monitors use distinct UUIDs, independent 32-byte payloads, a shared execution spec and a phase-aligned policy. The arena reserves the target count. Before the live RSS sample, the benchmark walks the due index, checks each ID lookup and reads each payload. RSS samples include the process and its indexes. They are point measurements subject to OS paging and compression.
- Each run offers roughly three seconds of scheduled batches against a due backlog. One round includes dispatch and completion with separate durable ACKs. The benchmark reads the WAL byte counter before and after the 120 QPS interval. Daily logical volume is bytes per round × 120 × 86,400 / 2³⁰. The estimate excludes snapshot traffic, initial seeding and device write amplification.
- The high-rate runs start successive snapshots during the first two seconds and continue dispatch through publication. The commit timer starts before planning and ends after the writer ACK and in-memory apply. The concurrent distribution counts commits begun during a cut, using nearest-rank p99. Each snapshot start or cooperative pump is a timed turn. A turn of at least 1 ms counts as stalled. The runner also counts batch starts over 15 ms late and fails on missing rounds, delayed starts or throughput below 99% of the requested rate.
- The final published snapshot is followed by exactly 10,000 normal WAL frames. The benchmark closes storage, drops the shard and starts a new process. The timer surrounds opening the data directory, checksum verification, decompression, index reconstruction and WAL replay. The OS page cache remains available. After timing, the child verifies the log position, monitor count, absence of active leases and SHA-256 of all serialized monitor fields against the pre-close state.

The 120 QPS run uses pairs to accommodate the latency of two full disk barriers per batch on this host. An earlier single-monitor run measured 153 B per round (1.4774 GiB/day at 120 QPS), but a repeat only sustained 115.33 QPS. The table reports the paired run. The higher loads also use explicit core batches. The separate group commit test exercises the writer queue.

### Captured release output

```text
monitors=333673 slot_bytes=160 payload_bytes=32 seed_s=27.70 live_rss_mib=96.89
target_qps=120 batch=2 rounds=360 elapsed_s=2.992 achieved_qps=120.31 commit_p99_ms=5.076 rss_mib=62.73 late_starts_gt15ms=0
wal_bytes_per_round=115.00 logical_gib_day=1.1104
target_qps=2000 batch=32 rounds=6016 elapsed_s=3.001 achieved_qps=2004.56 commit_p99_ms=9.074 rss_mib=99.39 late_starts_gt15ms=0
snapshots=8 concurrent_commits=279 snapshot_commit_p99_ms=9.392 max_capture_turn_ms=0.133 stalled_turns_ge1ms=0 dropped=0
target_qps=5000 batch=64 rounds=15040 elapsed_s=3.004 achieved_qps=5007.09 commit_p99_ms=8.120 rss_mib=99.61 late_starts_gt15ms=0
snapshots=7 concurrent_commits=326 snapshot_commit_p99_ms=8.134 max_capture_turn_ms=0.078 stalled_turns_ge1ms=0 dropped=0
cold_process_recovery_s=0.2365 monitors=333673 tail_frames=10000 index=16227 rss_mib=115.86
```

## Correctness and integration

- [Core tests](../crates/takt-core/tests/core.rs) compare incremental metrics with full scans after random commands. They cover atomic page rollback, held failures, reservations, fencing, progress protection, parallel windows, weighted cancellation, overflow, and reuse of deleted slots during a cut.
- [Storage tests](../crates/takt-storage/tests/storage.rs) exercise the same reader, writer and snapshot pipeline with local files and `SimDisk`. The latter injects torn writes, data and namespace loss, sync failures and ENOSPC. The [writer test](../crates/takt-storage/src/wal.rs) prequeues 129 entries and checks two barriers. Fault injection uses simulated power loss and capacity limits. No host disk was filled.
- Keep a single owner for each shard. Open storage off the worker runtime. Plan up to 64 commands per overlay, submit the resulting batch to the bounded writer, then apply it in order after ACK. A lost ACK or fenced writer requires reopening and reconciling the durable prefix. Use a higher incarnation term and stage recovery of old leases before resuming dispatch.
- Drive `Storage::pump` between actor turns to service thresholds and active cuts. Each turn captures at most 128 slots. A full channel yields with one retained chunk. The long-lived encoder checks the cut count and publishes the verified file before replacing the manifest and pruning covered sealed segments. Snapshot and WAL threads join on shutdown.

## Phase 0 review rerun

On 2026-12-28 the same commands and workload were run after the Phase 0 review fixes.
The two test runs each passed 40 tests. The crash property now honors
`PROPTEST_CASES=1024` along with the core properties. The clean release build took
6.34 seconds.

| Review item | Regression coverage |
| --- | --- |
| WAL tail repair | A zeroed length with a bad header CRC and a torn two-frame group truncate to the durable prefix. Middle damage, a later valid frame or an index gap still prevent recovery. |
| Exclusive replacement | A direct submit can replace a held failure. Rejected quota charges preserve the hold. Unfinished owners still block direct submissions and cause page skips. |
| Monitor edits | Same-variant edits preserve Cooling, Backoff, Parked and retry state. Pause, resume, reset and variant changes have separate assertions. |
| Completion reserve | A single admission crossing 75% is rejected without consuming a log index. Cancellation still succeeds. |
| Protected checkpoints | Job and Monitor yields, page emission, skipped completion and rebuildable replacements exercise rejection and lease reuse. |
| Parallel and policy deadlines | Out-of-order failure and deferral leave the parallel cursor armed. All four policy time calculations reject overflow without partial state changes. |
| Quota and storage integrity | Tests cover invalid quota bounds, multiple lanes and rollover, one file-length of snapshot reads, compressed digest mismatch, and durable pending-file removal. |

Captured release output with the same process restart and OS page cache conditions as the initial run.

```text
monitors=333673 slot_bytes=160 payload_bytes=32 seed_s=20.22 live_rss_mib=105.00
target_qps=120 batch=2 rounds=360 elapsed_s=2.993 achieved_qps=120.29 commit_p99_ms=5.917 rss_mib=105.16 late_starts_gt15ms=0
wal_bytes_per_round=115.00 logical_gib_day=1.1104
target_qps=2000 batch=32 rounds=6016 elapsed_s=3.002 achieved_qps=2004.24 commit_p99_ms=8.504 rss_mib=114.02 late_starts_gt15ms=0
snapshots=8 concurrent_commits=269 snapshot_commit_p99_ms=8.529 max_capture_turn_ms=0.051 stalled_turns_ge1ms=0 dropped=0
target_qps=5000 batch=64 rounds=15040 elapsed_s=3.004 achieved_qps=5007.38 commit_p99_ms=8.047 rss_mib=113.33 late_starts_gt15ms=0
snapshots=7 concurrent_commits=328 snapshot_commit_p99_ms=8.047 max_capture_turn_ms=0.080 stalled_turns_ge1ms=0 dropped=0
cold_process_recovery_s=0.2294 monitors=333673 tail_frames=10000 index=16235 rss_mib=115.89
```
