//! Incremental metrics maintained independently of scrape frequency.
mod actor;
mod http;
mod node;

use crate::WorkerSessionHub;
pub(crate) use actor::ActorGauges;
use axum::{
    Router,
    extract::State,
    http::{StatusCode, header},
    routing::get,
};
use prometheus_client::{
    encoding::text::encode,
    metrics::{
        counter::Counter,
        family::Family,
        gauge::Gauge,
        histogram::{Histogram, exponential_buckets},
    },
    registry::Registry,
};
use std::{
    collections::{HashMap, HashSet},
    sync::{
        Arc, OnceLock,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};
use takt_core::{JobPhase, ShardState};
use takt_governor::{CircuitState, Governor};
use takt_storage::{LocalDisk, Storage};
type Labels = Vec<(&'static str, String)>;
type Gauges = Family<Labels, Gauge>;
type Histograms = Family<Labels, Histogram>;
fn seconds() -> Histogram {
    Histogram::new(exponential_buckets(0.00001, 2.0, 22))
}

fn series(r: &mut Registry, name: &str) -> Histograms {
    let f = Histograms::new_with_constructor(seconds);
    r.register(name, name, f.clone());
    f
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Scope {
    Single,
    Shard(u32),
    Node,
}

impl Scope {
    fn shard(self) -> Option<u32> {
        match self {
            Self::Single => Some(1),
            Self::Shard(id) => Some(id),
            Self::Node => None,
        }
    }
}

struct Metrics {
    scope: Scope,
    ready: AtomicBool,
    joined: AtomicBool,
    cache: arc_swap::ArcSwapOption<(Instant, String)>,
    groups: OnceLock<Vec<Probes>>,
    readiness_changed: OnceLock<Arc<tokio::sync::Notify>>,
    registry: Registry,
    gauges: HashMap<&'static str, Gauges>,
    gov: Governor,
    pools: HashSet<String>,
    pub(crate) requested: AtomicBool,
    completions: std::sync::atomic::AtomicU64,
    written: Counter,
    fsync: Histogram,
    batch: Histogram,
    snapshot: Histograms,
    rpc: Family<Labels, Counter>,
    duration: Histograms,
    acquire: Histograms,
    completed: Family<Labels, Counter>,
}

#[derive(Clone)]
pub struct Probes(Arc<Metrics>);
impl Probes {
    fn labels(&self) -> Labels {
        let id = self
            .0
            .scope
            .shard()
            .map_or_else(|| "node".into(), |id| id.to_string());
        vec![("shard", id)]
    }
}

fn add(mut labels: Labels, k: &'static str, v: impl Into<String>) -> Labels {
    labels.push((k, v.into()));
    labels
}

struct WalMetrics {
    batch: Histogram,
    used: Gauge,
    written: Counter,
    fsync: Histogram,
}

impl takt_storage::raft::WalObserver for WalMetrics {
    fn batch_size(&self, n: usize) {
        self.batch.observe(n as f64);
    }

    fn usage(&self, bytes: u64) {
        self.used.set(bytes.min(i64::MAX as u64) as i64);
    }

    fn flushed(&self, frame_bytes: u64, elapsed: Duration) {
        self.written.inc_by(frame_bytes);
        self.fsync.observe(elapsed.as_secs_f64());
    }
}

impl Probes {
    pub(crate) fn configure(&self, limit: u64) {
        self.set("takt_wal_bytes_limit", self.labels(), limit);
        for name in [
            "takt_wal_bytes_used",
            "takt_snapshot_in_progress",
            "takt_snapshot_failures",
            "takt_raft_snapshot_index",
        ] {
            self.set(name, self.labels(), 0);
        }
        drop(
            self.0
                .snapshot
                .get_or_create(&add(self.labels(), "stage", "total")),
        );
        self.set("takt_shard_role", add(self.labels(), "role", "leader"), 0);
    }

    pub(crate) fn value(&self, name: &str) -> u64 {
        self.gauge(name, self.labels()).get().max(0) as u64
    }

    pub(crate) fn completions(&self) -> u64 {
        self.0.completions.load(Ordering::Relaxed)
    }

    pub(crate) fn pending(&self) -> &AtomicBool {
        &self.0.requested
    }

    pub(crate) fn snapshot_running(&self, on: bool) {
        self.set("takt_snapshot_in_progress", self.labels(), u64::from(on));
    }

    pub(crate) fn snapshot_error(&self) {
        self.gauge("takt_snapshot_failures", self.labels()).inc();
    }

    pub(crate) fn wal_observer(&self) -> Arc<dyn takt_storage::raft::WalObserver> {
        Arc::new(WalMetrics {
            batch: self.0.batch.clone(),
            used: self.gauge("takt_wal_bytes_used", self.labels()),
            written: self.0.written.clone(),
            fsync: self.0.fsync.clone(),
        })
    }

    pub(crate) fn new(gov: &Governor, ha: bool) -> Self {
        Self::registry(gov, ha, Scope::Single)
    }

    pub(crate) fn group(gov: &Governor, id: u32) -> Self {
        Self::registry(gov, true, Scope::Shard(id))
    }

    fn registry(gov: &Governor, ha: bool, scope: Scope) -> Self {
        let mut registry = Registry::default();
        let mut gauges = HashMap::new();
        for name in [
            "takt_build_info",
            "takt_shard_role",
            "takt_raft_term",
            "takt_raft_snapshot_installs",
            "takt_raft_snapshot_index",
            "takt_raft_purged_index",
            "takt_raft_commit_index",
            "takt_raft_applied_index",
            "takt_wal_bytes_used",
            "takt_wal_bytes_limit",
            "takt_process_resident_memory_bytes",
            "takt_snapshot_in_progress",
            "takt_snapshot_failures",
            "takt_monitors_total",
            "takt_monitors_due",
            "takt_monitors_immediate",
            "takt_monitors_overdue",
            "takt_monitors_oldest_overdue_seconds",
            "takt_jobs_total",
            "takt_jobs_held_total",
            "takt_admission_budget_unfinished",
            "takt_admission_budget_limit",
            "takt_worker_sessions_active",
            "takt_worker_credits_used",
            "takt_worker_credits_total",
            "takt_governor_pool_used",
            "takt_governor_pool_limit",
            "takt_governor_waiters",
            "takt_governor_circuit_state",
        ] {
            let node = matches!(
                name,
                "takt_build_info" | "takt_process_resident_memory_bytes"
            ) || name.starts_with("takt_governor_");
            if scope != Scope::Single && node != (scope == Scope::Node) {
                continue;
            }
            let f = Gauges::default();
            registry.register(name, name, f.clone());
            gauges.insert(name, f);
        }
        let rpc = Family::default();
        registry.register("takt_rpc_requests", "RPC requests", rpc.clone());
        let completed = Family::default();
        registry.register(
            "takt_dispatch_outcomes",
            "Committed completions",
            completed.clone(),
        );
        let duration = series(&mut registry, "takt_rpc_duration_seconds");
        let acquire = series(&mut registry, "takt_governor_acquire_duration_seconds");
        let snapshot = series(&mut registry, "takt_snapshot_duration_seconds");
        let written = Counter::default();
        let fsync = seconds();
        let batch = Histogram::new(exponential_buckets(1., 2., 9));
        if let Some(id) = scope.shard() {
            let r = registry.sub_registry_with_label(("shard".into(), id.to_string().into()));
            r.register("takt_wal_written_bytes", "WAL frame bytes", written.clone());
            r.register("takt_wal_fsync_duration_seconds", "WAL sync", fsync.clone());
            r.register("takt_wal_batch_entries", "WAL group size", batch.clone());
        }
        let probes = Self(Arc::new(Metrics {
            scope,
            ready: AtomicBool::new(false),
            joined: AtomicBool::new(!ha),
            cache: Default::default(),
            groups: OnceLock::new(),
            readiness_changed: OnceLock::new(),
            registry,
            gauges,
            gov: gov.clone(),
            pools: gov.policies().into_iter().map(|(k, _)| k).collect(),
            requested: AtomicBool::new(false),
            completions: Default::default(),
            written,
            fsync,
            batch,
            snapshot,
            rpc,
            duration,
            acquire,
            completed,
        }));
        probes.set(
            "takt_build_info",
            vec![
                ("version", env!("CARGO_PKG_VERSION").into()),
                ("mode", if ha { "raft" } else { "standalone" }.into()),
            ],
            1,
        );
        probes.set(
            "takt_shard_role",
            add(probes.labels(), "role", "standalone"),
            1,
        );
        probes
    }

    fn set(&self, name: &str, l: Labels, v: u64) {
        if let Some(f) = self.0.gauges.get(name) {
            f.get_or_create(&l).set(v.min(i64::MAX as u64) as i64);
        }
    }

    pub fn is_ready(&self) -> bool {
        self.0.ready.load(Ordering::Acquire)
    }

    pub(crate) fn ready(&self, v: bool) {
        self.update(&self.0.ready, v);
    }

    fn update(&self, flag: &AtomicBool, value: bool) {
        if flag.swap(value, Ordering::AcqRel) != value
            && let Some(signal) = self.0.readiness_changed.get()
        {
            signal.notify_one();
        }
    }

    pub fn readiness(&self) -> StatusCode {
        if self.is_ready() && self.0.joined.load(Ordering::Acquire) {
            StatusCode::OK
        } else {
            StatusCode::SERVICE_UNAVAILABLE
        }
    }

    fn collect_metrics(&self) -> String {
        if !matches!(self.0.scope, Scope::Shard(_)) {
            if let Some(mem) = memory_stats::memory_stats() {
                self.set(
                    "takt_process_resident_memory_bytes",
                    vec![],
                    mem.physical_mem as u64,
                );
            }
            for u in self.0.gov.usage() {
                let l = vec![("pool", u.name)];
                self.set("takt_governor_pool_used", l.clone(), u.used.into());
                self.set("takt_governor_pool_limit", l.clone(), u.limit.into());
                for (cause, n) in ["capacity", "rate", "circuit"].into_iter().zip(u.waiting) {
                    self.set(
                        "takt_governor_waiters",
                        add(l.clone(), "cause", cause),
                        n.into(),
                    );
                }
                for (state, v) in [
                    ("closed", CircuitState::Closed),
                    ("open", CircuitState::Open),
                    ("half_open", CircuitState::HalfOpen),
                ] {
                    self.set(
                        "takt_governor_circuit_state",
                        add(l.clone(), "state", state),
                        u64::from(u.state == v),
                    );
                }
            }
        }
        let mut out = String::new();
        let _ = encode(&mut out, &self.0.registry);
        out
    }

    pub(crate) fn committed(&self, s: &ShardState, store: &Storage<LocalDisk>) {
        self.set(
            "takt_raft_snapshot_index",
            self.labels(),
            store.snapshot_index(),
        );
        self.set("takt_raft_term", self.labels(), s.term());
        self.set("takt_raft_applied_index", self.labels(), s.index());
        self.set(
            "takt_raft_commit_index",
            self.labels(),
            store.durable_index(),
        );
        self.set("takt_wal_bytes_used", self.labels(), store.used_wal_bytes());
        let (ns, n, written) = store.writer_stats();
        if written > self.0.written.get() {
            self.0.written.inc_by(written - self.0.written.get());
            self.0.fsync.observe(ns as f64 / 1e9);
            self.0.batch.observe(n as f64);
        }
    }

    fn gauge(&self, name: &str, labels: Labels) -> Gauge {
        self.0
            .gauges
            .get(name)
            .map(|f| f.get_or_create(&labels).clone())
            .unwrap_or_default()
    }

    pub(crate) fn completed(&self, kind: &str, outcome: &str) {
        self.0.completions.fetch_add(1, Ordering::Relaxed);
        self.0
            .completed
            .get_or_create(&add(add(self.labels(), "kind", kind), "outcome", outcome))
            .inc();
    }

    pub(crate) fn snapshot(&self, stage: &str, d: Duration) {
        self.0
            .snapshot
            .get_or_create(&add(self.labels(), "stage", stage))
            .observe(d.as_secs_f64());
    }

    pub(crate) fn acquire(&self, p: &str, d: Duration, ok: bool) {
        if self.0.pools.contains(p) {
            self.0
                .acquire
                .get_or_create(&vec![
                    ("pool", p.into()),
                    ("outcome", if ok { "granted" } else { "denied" }.into()),
                ])
                .observe(d.as_secs_f64());
        }
    }

    pub(crate) fn rpc(
        &self,
        service: &str,
        method: &str,
        start: Instant,
        e: Option<&tonic::Status>,
    ) {
        let mut l = vec![
            ("service", service.into()),
            ("method", method.into()),
            (
                "code",
                format!("{:?}", e.map_or(tonic::Code::Ok, tonic::Status::code)),
            ),
        ];
        if self.0.scope != Scope::Single {
            l.extend(self.labels());
        }
        self.0.rpc.get_or_create(&l).inc();
        self.0
            .duration
            .get_or_create(&l)
            .observe(start.elapsed().as_secs_f64());
    }
}

impl Probes {
    pub(crate) fn raft(&self, m: &openraft::RaftMetrics<takt_storage::raft::Types>, installs: u64) {
        self.update(
            &self.0.joined,
            m.last_applied.is_some() && m.current_leader.is_some(),
        );
        let role = match m.state {
            openraft::ServerState::Leader => "leader",
            openraft::ServerState::Candidate => "candidate",
            openraft::ServerState::Follower => "follower",
            _ => "learner",
        };
        for name in ["standalone", "leader", "follower", "candidate", "learner"] {
            self.set(
                "takt_shard_role",
                add(self.labels(), "role", name),
                u64::from(name == role),
            );
        }
        self.set("takt_raft_term", self.labels(), m.current_term);
        self.set(
            "takt_raft_commit_index",
            self.labels(),
            m.local_committed.map_or(0, |i| i.index),
        );
        self.set(
            "takt_raft_applied_index",
            self.labels(),
            m.last_applied.map_or(0, |i| i.index),
        );
        self.set("takt_raft_snapshot_installs", self.labels(), installs);
        self.set(
            "takt_raft_snapshot_index",
            self.labels(),
            m.snapshot.map_or(0, |i| i.index),
        );
        self.set(
            "takt_raft_purged_index",
            self.labels(),
            m.purged.map_or(0, |i| i.index),
        );
    }
}

#[cfg(test)]
mod tests;
