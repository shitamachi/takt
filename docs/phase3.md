# Phase 3 review report

Base revision `cc06f92`. Scope covers the management plane, offline console, telemetry and release material. Pending reviewer acceptance.

## Acceptance entry points

- [Quickstart and three-voter demo](quickstart.md), [console source](../ui/src), [admin handlers](../crates/takt-cluster/src/admin.rs), [benchmark harness](../sdks/go/phase3_test.go)
- [Prometheus and Grafana](../observability/README.md), [Kubernetes](../deploy/kubernetes/README.md), [benchmark guide](benchmarks.md)
- [Admin routing rationale](rfc/0005-protocol-sdks-ui-observability.md#admin-read-and-routing-semantics) and [verification criteria](rfc/0006-dst-verification-and-migration.md)

Test host was one Apple M4 on macOS arm64. Rust 1.100.0, Go 1.27.4, Node 24.14.0 and pnpm 12.5.1. Each voter had a separate temporary directory on the same workspace volume. The loopback client ports used plaintext. Peer traffic used ephemeral mTLS identities.

## Reproduce

Run from the repository root. Use a compatible official promtool on PATH. Build dependencies are needed only at build time. Keep the benchmark runs separate.

```sh
mkdir -p target
export TMPDIR="$PWD/target"
export TAKTD_BIN="$TMPDIR/release/taktd"
cargo build --release --locked -p taktd --no-default-features
make ui-check
cargo build --release --all-features --locked -p taktd
cargo build --release --locked -p takt-cli
cargo fmt --all --check
cargo clippy --workspace --all-targets --all-features --locked -- -D warnings
PROPTEST_CASES=1024 cargo test --workspace --all-features --locked
(cd sdks/go && go vet ./... && go test -race -count=1 -v ./...)
cargo run --release --locked --bin phase0
cargo run --release --locked -p takt-cluster --example phase1
cargo test --release --locked -p takt-cluster --lib phase2a_snapshot -- --ignored --nocapture
(cd sdks/go && TAKT_SCALE=1 go test -race -count=1 -run '^TestShardScaling$' -v)
(cd sdks/go && TAKT_CONSOLE="$TMPDIR/scrapes" go test -timeout 10m -count=1 -run '^TestConsole$' -v)
(cd sdks/go && TAKT_CONSOLE="$TMPDIR/race-scrapes" go test -race -timeout 10m -count=1 -run '^TestConsole$' -v)
promtool check rules observability/prometheus/*-rules.yaml
promtool test rules observability/prometheus/rules-test.yaml
python3 observability/verify.py target/scrapes/*.prom
kubeconform -strict -summary deploy/kubernetes/takt.yaml
kubeconform -strict -summary -schema-location 'https://raw.githubusercontent.com/datreeio/CRDs-catalog/main/{{.Group}}/{{.ResourceKind}}_{{.ResourceAPIVersion}}.json' deploy/kubernetes/monitor.yaml
```

## Live console

The fixture applied 333,672 PolicyDriven monitors to every replica of their respective groups via ordinary Raft proposals. All three voters shut down before three release daemons opened the volumes. A final SDK upsert brought the total to 333,673. Shard 0 held metadata and 16 data leaders split 6 / 4 / 6 after cold restart. The test verified the exact count using the 16 summaries. It kept a job executing with a live grant, completed another and cancelled a queued job with a receipt.

The first attempt to populate the entire dataset one RPC at a time encountered Unavailable during concurrent build and disk activity. The cause was not established. A slower retry was stopped in favor of a reproducible batched fixture. The fixture exposed a race during concurrent intentional shutdown. A Raft stop notification could close the actor before it acknowledged its stop message. The observer now distinguishes requested shutdown from an unexpected failure. Three full fixture runs subsequently passed, including one with the Go race detector. There is no production bulk-load endpoint.

Each timing includes reading the full HTTP response. The harness rejects any measured API response taking at least 100 ms, missing replica observations, forbidden JSON fields, the synthetic private marker or the generated control credential. It checks oversize pages, exclusive continuation, leader redirects, absent and invalid credentials, actual monitor status after both changes and terminal job state. A separate Rust test verifies 403 on every mutation without a configured credential, including malformed IDs. Snapshot 202 measures admission. The subsequent scrape observed snapshot index 381 on shard 14 and one completed total-duration sample.

### Final process run

Raw endpoint lines follow with the test file prefix removed. Fixture IDs and the cursor are synthetic.

```text
initial leaders map[1:6 2:4 3:6]
prepared 333672 via replicated batches and 1 via gRPC in 15.121465625s
admin http://127.0.0.1:57593 shard 14
GET /api/v1/cluster 200 1.128042ms
GET /api/v1/shards/1/summary 200 165.208µs
GET /api/v1/shards/2/summary 200 137.333µs
GET /api/v1/shards/3/summary 200 111.042µs
GET /api/v1/shards/4/summary 200 84.167µs
GET /api/v1/shards/5/summary 200 79.041µs
GET /api/v1/shards/6/summary 200 75.459µs
GET /api/v1/shards/7/summary 200 85.292µs
GET /api/v1/shards/8/summary 200 70.417µs
GET /api/v1/shards/9/summary 200 90.542µs
GET /api/v1/shards/10/summary 200 69.75µs
GET /api/v1/shards/11/summary 200 73.708µs
GET /api/v1/shards/12/summary 200 66.208µs
GET /api/v1/shards/13/summary 200 74.209µs
GET /api/v1/shards/14/summary 200 71.5µs
GET /api/v1/shards/15/summary 200 68.208µs
GET /api/v1/shards/16/summary 200 73.417µs
GET /api/v1/shards/14/monitors?limit=200 200 651.5µs
GET /api/v1/shards/14/monitors?limit=1&after=d9785bcecf450077aac26989cb1d88e6aa712595c8fa3e770b0650596b65bd58.200 200 122.542µs
GET /api/v1/shards/14/monitors?kind=absent 200 141.625µs
GET /api/v1/shards/14/jobs?kind=queued&phase=scheduled 200 93µs
GET /api/v1/shards/14/requests 200 74.208µs
GET /api/v1/shards/14/requests/00000000-0000-4000-8000-000000333676 200 71.833µs
GET /api/v1/workers 200 331.875µs
GET /api/v1/governor/pools 200 162.792µs
GET /api/v1/shards/14/monitors?limit=201 400 57.791µs
POST /api/v1/shards/14/dispatch 401 68.541µs
POST /api/v1/shards/14/snapshot 401 59.417µs
POST /api/v1/shards/14/dispatch 409 584.375µs
POST /api/v1/shards/14/dispatch 200 78.417µs
POST /api/v1/shards/14/dispatch 200 69.5µs
POST /api/v1/shards/14/monitors/00000000-0000-0000-0000-00000000000d/pause 200 5.386542ms
GET /api/v1/shards/14/monitors?limit=1 200 121µs
POST /api/v1/shards/14/monitors/00000000-0000-0000-0000-00000000000d/resume 200 7.027625ms
GET /api/v1/shards/14/monitors?limit=1 200 207.875µs
POST /api/v1/shards/14/jobs/00000000-0000-4000-8000-000000333676/cancel 200 6.205167ms
GET /api/v1/shards/14/jobs?kind=queued&phase=cancelled 200 153.417µs
POST /api/v1/shards/14/snapshot 202 70.167µs
POST /api/v1/nodes/2/drain 204 5.945875ms
--- PASS: TestConsole (15.87s)
PASS
ok  	github.com/shitamachi/takt/sdks/go	16.309s
```

### Browser and assets

Vite 7.3.8 generated 0.36 kB of HTML, 9.80 kB of CSS and 242.24 kB of JavaScript. TypeScript, Biome and six Vitest unit and component tests passed. The daemon test fetched the HTML, both hashed assets and all four deep links, checked MIME, CSP, immutable caching and API and asset 404s. A browser visit to all five screens loaded only same-origin resources. Desktop and 390 px viewport checks covered the matrix and monitor table. The roster showed 16 live streams and the governor showed five pools. A throwaway entry in the unlock dialog left local and session storage at zero entries and the cookie string empty. Reload returned to read-only mode. The key is checked on every mutation. The UI never sends it to another node automatically.

### Telemetry and deployment

Official Prometheus 3.3.0 scraped all three live nodes. Grafana 11.6.0 provisioned all three dashboards against that Prometheus instance. Browser checks showed the replica distribution, approximately 111 thousand monitors per kind and one active grant at 50 percent utilization. For live query validation, set `TAKT_UI_WAIT=2m` during the console run, scrape the printed HTTP addresses under job `takt`, and set `PROM_URL` to the local Prometheus address before running the verification script. Metrics exported only after a completion or acquisition require the loaded fixture.

```text
promtool check rules
  alerting-rules.yaml     SUCCESS: 9 rules found
  recording-rules.yaml    SUCCESS: 5 rules found
promtool test rules rules-test.yaml
  SUCCESS
promtool check rules panels.yaml
  SUCCESS: 28 rules found
3 dashboards, 28 targets, 29 panel metrics verified
kubeconform -strict -summary
  7 resources found in 1 file - Valid: 7, Invalid: 0, Errors: 0, Skipped: 0
  1 resource found in 1 file - Valid: 1, Invalid: 0, Errors: 0, Skipped: 0
```

Kubernetes validation covered schemas including the ServiceMonitor CRD. No live Kubernetes deployment was performed. Supply the Linux image, storage class, network controls and PKI before deployment. The reported WAL limit is the configured per-shard budget. The local store enforces its reserve. Raft log reclamation still follows snapshot and purge policy.

## Storage and readiness

The standalone benchmark ran alone after build and cluster checks stopped. Readiness predicate allocations were zero with both datasets. The Axum route itself used 12 allocations per invocation in each case. The 1,000-request loopback maximum stayed below 1 ms.

```text
monitors=333673 slot_bytes=160 payload_bytes=32 seed_s=7.55 live_rss_mib=117.98
target_qps=120 batch=2 rounds=360 elapsed_s=2.989 achieved_qps=120.43 commit_p99_ms=1.829 rss_mib=118.08 late_starts_gt15ms=0
wal_bytes_per_round=115.00 logical_gib_day=1.1104
target_qps=2000 batch=32 rounds=6016 elapsed_s=2.997 achieved_qps=2007.50 commit_p99_ms=3.125 rss_mib=122.33 late_starts_gt15ms=0
snapshots=12 concurrent_commits=270 snapshot_commit_p99_ms=3.125 max_capture_turn_ms=0.049 stalled_turns_ge1ms=0 dropped=0
target_qps=5000 batch=64 rounds=15040 elapsed_s=2.998 achieved_qps=5016.71 commit_p99_ms=3.940 rss_mib=122.58 late_starts_gt15ms=0
snapshots=12 concurrent_commits=339 snapshot_commit_p99_ms=3.951 max_capture_turn_ms=0.075 stalled_turns_ge1ms=0 dropped=0
cold_process_recovery_s=0.2042 monitors=333673 tail_frames=10000 index=16263 rss_mib=120.52
full=false samples=10000 predicate_allocs=0 route_allocs=120000 route_bytes=14430000 p99_ns=1417 max_ns=43958
full=true samples=10000 predicate_allocs=0 route_allocs=120000 route_bytes=14430000 p99_ns=584 max_ns=834
loopback_samples=1000 p99_ns=79250 max_ns=167750
```

## Regression evidence

Both daemon builds, formatting, strict Clippy and Go vet passed. The Go race suite used the UI-enabled release binary. Its normal run skips the opt-in scale and console benchmarks. Both ignored Rust fixture tests were invoked separately. The large snapshot test overlapped the deterministic suite. The [loopback demo](loopback.py) ran with 1 and 16 data groups, CLI status and inspection succeeded, and the [Go example](go-sdk.md) reached Succeeded.

```text
replicated 333673 monitors in 39.528555042s
InstallSnapshot index=5563 315.158083ms
all replicas sha256=4a2b8866f4c22befe6ee1bb6505149740158c9e76c98b86b1bd20112ae19a92b
    ha_test.go:191: SIGKILL to first new-term dispatch 896.260458ms
ok  	github.com/shitamachi/takt/sdks/go	19.589s
    multi_test.go:197: shards=1 jobs=1600 elapsed=15.760902584s jobs/s=101.52
    multi_test.go:197: shards=16 jobs=1600 elapsed=3.782205834s jobs/s=423.03
    multi_test.go:202: speedup=4.167
--- PASS: TestShardScaling (21.65s)
test admin::pages::tests::selective_pages_bound_scans_and_bind_scope ... ok
test admin::tests::all_changes_fail_closed_before_parsing ... ok
test ha::packet_trace ... ok
test ha::multi_node_faults ... ok
test single_node_seeds ... ok
test routed_workers_and_rolling_voters ... ok
TestConsole -race: PASS (16.49s)
workspace totals: 91 passed, 0 failed, 2 ignored
DST: 1,000 single-node seeds, 2,000 three-node seeds and packet trace in 120.68s
```

The workspace lint configuration continues to forbid unsafe code and deny unchecked indexing, unwrap, expect, panic, todo and unimplemented in production. The dependency lock and tracked-source review found no new native storage engine, C++ or libclang dependency, private registry, downstream vocabulary, private address or live credential. The new internal observation RPC uses generated bindings from `make generate`. The Go module dependency files did not change.
