//! Cache gauge handles on the shard actor. Each tick only writes changed values.
use super::*;

pub(crate) struct ActorGauges {
    sessions: Gauge,
    credits: [Gauge; 2],
    kinds: HashMap<String, [Gauge; 2]>,
    monitors: HashMap<String, MonitorGauges>,
    jobs: [(JobPhase, Gauge); 7],
    held: [Gauge; 2],
    budgets: Vec<[Gauge; 2]>,
}

const MIN_SECONDS: [u64; 4] = [60, 300, 900, 1800];

struct MonitorGauges {
    immediate: Gauge,
    overdue: [Gauge; MIN_SECONDS.len()],
    due: Gauge,
    oldest: Gauge,
    conditions: [Gauge; 16],
}

fn update(gauge: &Gauge, n: u64) {
    let value = n.min(i64::MAX as u64) as i64;
    if gauge.get() != value {
        gauge.set(value);
    }
}

fn credits(probes: &Probes, kind: &str) -> [Gauge; 2] {
    ["takt_worker_credits_used", "takt_worker_credits_total"]
        .map(|name| probes.gauge(name, add(probes.labels(), "kind", kind)))
}

impl ActorGauges {
    pub(crate) fn new(probes: &Probes, budget_names: &[String]) -> Self {
        use JobPhase::*;
        Self {
            sessions: probes.gauge("takt_worker_sessions_active", probes.labels()),
            credits: credits(probes, "<all>"),
            kinds: HashMap::new(),
            monitors: HashMap::new(),
            jobs: [
                Scheduled, Running, Cancelling, Succeeded, Skipped, Failed, Cancelled,
            ]
            .map(|phase| {
                (
                    phase,
                    probes.gauge(
                        "takt_jobs_total",
                        add(
                            probes.labels(),
                            "phase",
                            format!("{phase:?}").to_lowercase(),
                        ),
                    ),
                )
            }),
            held: ["failure", "terminal"]
                .map(|h| probes.gauge("takt_jobs_held_total", add(probes.labels(), "hold", h))),
            budgets: std::iter::once("all".to_owned())
                .chain(budget_names.iter().cloned())
                .map(|i| {
                    [
                        "takt_admission_budget_unfinished",
                        "takt_admission_budget_limit",
                    ]
                    .map(|name| probes.gauge(name, add(probes.labels(), "budget", i.to_string())))
                })
                .collect(),
        }
    }

    pub(crate) fn tick(&mut self, probes: &Probes, state: &ShardState, hub: &WorkerSessionHub) {
        let (sessions, used, total) = hub.stats();
        update(&self.sessions, sessions as u64);
        let [u, t] = &self.credits;
        update(u, used as u64);
        update(t, total);
        for kind in state.metric_kinds() {
            if !self.kinds.contains_key(kind) {
                self.kinds.insert(kind.to_owned(), credits(probes, kind));
            }
            if let Some([u, t]) = self.kinds.get(kind) {
                let (n, limit) = hub.slots(kind);
                update(u, n);
                update(t, limit);
            }
        }
        for backlog in state.monitor_backlogs() {
            let kind = backlog.kind;
            if !self.monitors.contains_key(kind) {
                let l = add(probes.labels(), "kind", kind);
                self.monitors.insert(
                    kind.to_owned(),
                    MonitorGauges {
                        immediate: probes.gauge("takt_monitors_immediate", l.clone()),
                        overdue: MIN_SECONDS.map(|seconds| {
                            probes.gauge(
                                "takt_monitors_overdue",
                                add(l.clone(), "min_seconds", seconds.to_string()),
                            )
                        }),
                        due: probes.gauge("takt_monitors_due", l.clone()),
                        oldest: probes.gauge("takt_monitors_oldest_overdue_seconds", l.clone()),
                        conditions: std::array::from_fn(|i| {
                            probes.gauge(
                                "takt_monitors_total",
                                add(l.clone(), "condition", i.to_string()),
                            )
                        }),
                    },
                );
            }
            if let Some(gauge) = self.monitors.get(kind) {
                update(&gauge.due, backlog.due as u64);
                update(&gauge.immediate, backlog.immediate() as u64);
                for (bucket, seconds) in gauge.overdue.iter().zip(MIN_SECONDS) {
                    update(bucket, backlog.overdue_by(seconds * 1000) as u64);
                }
                update(
                    &gauge.oldest,
                    backlog
                        .oldest_timed
                        .map_or(0, |t| state.now().0.saturating_sub(t.0) / 1000),
                );
                for (gauge, n) in gauge.conditions.iter().zip(backlog.conditions) {
                    update(gauge, n as u64);
                }
            }
        }
        let metrics = state.metrics().load();
        for (phase, gauge) in &self.jobs {
            update(
                gauge,
                metrics
                    .jobs_by_phase
                    .get(phase)
                    .copied()
                    .unwrap_or_default() as u64,
            );
        }
        let [failures, terminals] = &self.held;
        update(failures, metrics.held_failures as u64);
        update(terminals, metrics.held_terminals as u64);
        if let Some([used, limit]) = self.budgets.first() {
            update(used, metrics.unfinished as u64);
            update(limit, state.budget().capacity as u64);
        }
        for (([used, limit], gauge), n) in self
            .budgets
            .iter()
            .skip(1)
            .zip(&state.budget().groups)
            .zip(metrics.budget_occupancy)
        {
            update(used, n as u64);
            update(limit, gauge.max_unfinished as u64);
        }
    }
}
