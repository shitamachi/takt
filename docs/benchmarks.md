# Benchmarks and scope

All figures here are local observations on an Apple M4 running macOS arm64. Tests use fresh data directories. Voters have independent directories on one physical volume. Loopback traffic, one machine, the filesystem cache and host scheduling affect results. The Phase 0 rerun was isolated from builds, cluster processes and test suites. Cold recovery starts a fresh process with the existing filesystem cache.

| Workload | Observation | Evidence |
| --- | --- | --- |
| Phase 0, 333,673 policy-driven monitors | 117.98 MiB live RSS, 122.58 MiB highest reported load sample. 115 logical WAL bytes per round at 120 QPS, or 1.1104 GiB/day. Cold recovery with 10,000 tail frames took 0.2042 s. | [Latest raw output](phase3.md#storage-and-readiness) |
| Phase 0, snapshots | At 2,007.50 and 5,016.71 achieved QPS the concurrent commit p99 was 3.125 and 3.951 ms. Longest capture turns were 0.049 and 0.075 ms. Both had zero drops and zero turns at least 1 ms. | [Original methodology](phase0.md) |
| Phase 1, readiness | Zero predicate allocations. The full route had the same allocation count as empty. Full loopback p99 was 79.250 µs, maximum 167.750 µs. | [Latest raw output](phase3.md#storage-and-readiness) |
| Phase 2a, leader loss | Go race suite observed a new-term dispatch 896.260 ms after SIGKILL. All four stale completions were rejected. | [Failure scenario](phase2a.md) |
| Phase 2b, admission | Phase 3 rerun measured 101.52 to 423.03 jobs/s, 4.167× from 1 to 16 data shards, 16 submitters. | [Original scaling report](phase2b.md) |
| Phase 3, admin | 333,673 monitors across 16 data shards. Slowest summary among 16 requests took 0.165 ms. A 200-row page took 0.652 ms. Longest sampled API call took 7.028 ms. | [Endpoint results](phase3.md) |

The WAL projection uses 115 × 120 × 86,400 / 2³⁰. It excludes filesystem amplification, snapshots and replication traffic. The RSS measurement describes the local storage benchmark. Do not multiply it into a cluster capacity promise. API results measure one traversal on loopback with a connected worker and an active resource grant. They describe individual requests. Estimating tail latency needs repeated samples.

The three-store snapshot regression replicated 333,673 monitors in 39.529 seconds. The lagging voter installed index 5,563 in 315.158 ms. All digests matched. This extra recovery check overlapped the simulation suite. The 16-shard scaling rerun was isolated.

## Reproduce

Build first. Run each measurement separately on an otherwise idle host. Keep the temporary directory on the intended storage device.

```sh
make release
export TMPDIR="$PWD/target"
export TAKTD_BIN="$PWD/target/release/taktd"
cargo run --release --locked --bin phase0
cargo run --release --locked -p takt-cluster --example phase1
cargo test --release --locked -p takt-cluster --lib phase2a_snapshot -- --ignored --nocapture
(cd sdks/go && go test -race -count=1 -run '^TestLeaderKill$' -v)
(cd sdks/go && TAKT_SCALE=1 go test -race -count=1 -run '^TestShardScaling$' -v)
(cd sdks/go && TAKT_CONSOLE="$TMPDIR/scrapes" go test -timeout 10m -count=1 -run '^TestConsole$' -v)
python3 observability/verify.py target/scrapes/*.prom
```

The [console harness](../sdks/go/phase3_test.go) launches a test-only [fixture](../crates/takt-cluster/src/ha/tests.rs) using the real cluster settings and normal Raft proposals. It waits for all replicas to apply 333,672 monitor definitions in batches of up to 56, shuts them down, boots three release daemons on those volumes and creates the final monitor through gRPC. It sums the 16 data-shard summaries before timing the other operations. Set `TAKT_UI_WAIT=2m` for interactive inspection before drain. The optional slower `TAKT_GRPC_SEED=1` mode creates every row over gRPC. Increase the Go timeout for that mode. The measured gate uses the batched fixture.
