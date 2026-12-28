# Takt Engineering Contract (Implementation & Acceptance)

This repository is an **open-source, business-agnostic** high-density Rust scheduling engine.
Never introduce any business-specific domain types, service names, cluster domains, or credentials anywhere in this repository.

## Source of Truth

Before writing or modifying code, read the relevant RFCs in `docs/rfc/`:

1. `docs/rfc/0001-takt-architecture.md` — System invariants, workspace topology, ADRs
2. `docs/rfc/0002-core-state-machine.md` — `takt-core` domain types, memory layout, `TxOverlay` & `Delta`, indexes
3. `docs/rfc/0003-storage-wal-snapshot.md` — `takt-storage` segmented WAL, async Zstd snapshots, `openraft` store
4. `docs/rfc/0004-distributed-consensus-and-governor.md` — `takt-cluster` Multi-Raft & `takt-governor` distributed resource governance
5. `docs/rfc/0005-protocol-sdks-ui-observability.md` — `proto/takt/v1/takt.proto`, Rust SDK, Go SDK, Web Console UI, Grafana
6. `docs/rfc/0006-dst-verification-and-migration.md` — DST (`takt-sim`), phased delivery milestones, hard acceptance gates

If an implementation discovers an ambiguity or conflict in an RFC, **update the RFC first and record the rationale** — never silently diverge from the specification.

## Non-Negotiable Rust Engineering Rules

Every PR / milestone submitted for acceptance MUST satisfy ALL of the following:

1. **Zero `unsafe` in workspace crates**: `[workspace.lints.rust] unsafe_code = "forbid"`.
2. **Zero production panics**: No `.unwrap()`, `.expect()`, `panic!()`, `todo!()`, `unimplemented!()`, or unchecked indexing in non-test code. Compile-time constants may use `const { NonZeroU64::new(N).unwrap() }`.
3. **Pure deterministic `takt-core`**: Zero I/O, zero wall-clock reads (`SystemTime::now()` / `Instant::now()`), zero randomness, zero `tokio`/`reqwest`/`tonic` dependencies. All time and entropy enter as explicit inputs.
4. **No full-state cloning for batch planning**: Never clone the shard state to plan a batch. Never introduce `imbl` or persistent trees to mask cloning. Validate once against a `TxOverlay`, emit a `CommittedDelta`, and apply infallibly after durability ACK.
5. **No blocking locks on Tokio worker threads**: Never acquire a `std::sync::Mutex` or `RwLock` that is held across disk I/O, `.await`, or expensive scans. Use dedicated OS I/O threads, message passing, and lock-free `ArcSwap`/`watch` snapshots for reads and telemetry.
6. **Zero O(N) hot-path scans**: No linear scan over monitors or jobs in dispatch, cancel, reclaim, readiness probes (`/readyz`), or metrics scrapes (`/metrics`). Maintain O(1) incremental counters and indexed queues/wheels.
7. **Zero C++ / native C storage engines**: Do not add RocksDB, SQLite C bindings, or `libclang` build dependencies. Keep the entire workspace pure Rust.
8. **Make illegal states unrepresentable**: Prefer algebraic `enum`s and typestates over boolean flags and raw strings. Wire contracts (`proto/takt/v1/takt.proto`) must use Protobuf `enum` and `oneof`, never stringly-typed discriminators.
9. **Typed, redacted errors**: Use `thiserror` with explicit retryability/fencing semantics. Never echo caller payloads, secrets, or tokens in errors, logs, or Prometheus labels.
10. **Strict quality gates**:
    - `cargo fmt --all --check`
    - `cargo clippy --workspace --all-targets --all-features --locked -- -D warnings`
    - `cargo test --workspace --all-features --locked`
    - Go SDK: `go test -race ./...` and `go vet ./...` in `sdks/go`
    - UI: typecheck + lint + production build cleanly embedded when enabled
    - Milestone-specific quantitative benchmarks and DST seed suites from `RFC-0006`

## Milestone Workflow (Implementer -> Reviewer)

Work strictly in the phase order defined in `docs/rfc/0006-dst-verification-and-migration.md`:
- **Phase 0**: Workspace scaffold + `takt-core` + `takt-storage` + 333k-monitor benchmark proof
- **Phase 1**: Single-node complete engine (`takt-governor`, `takt-proto`, `takt` embedded SDK, `taktd`, `takt-cli`, `sdks/go`, `takt-sim` single-node DST)
- **Phase 2a**: Single-shard 3-node Raft HA (`takt-cluster` via `openraft`, smart routing, stream failover, multi-node DST)
- **Phase 2b**: Multi-Raft horizontal sharding (Shard 0 metadata + Data Shards `1..N` + Rendezvous distributed `Governor`)
- **Phase 3**: Rewritten Web Console UI (`ui/`) + Grafana dashboards & Prometheus rules (`observability/`) + open-source docs & release polish

Each phase must be accepted against its RFC-0006 checklist before proceeding to the next.
