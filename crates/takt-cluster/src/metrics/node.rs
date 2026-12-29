//! Merge node and shard metric families and track membership readiness.
use super::*;

impl Probes {
    // Merge the encoded families on the blocking pool. The node registry
    // owns ingress and pools. Each shard owns only its replica samples.
    pub(super) fn merged(&self, groups: &[Probes]) -> String {
        #[derive(Default)]
        struct FamilyText {
            help: String,
            kind: String,
            samples: String,
        }
        let mut families = std::collections::BTreeMap::<String, FamilyText>::new();
        for source in std::iter::once(self.collect_metrics()).chain(groups.iter().map(Self::render))
        {
            let mut current = None;
            for line in source.lines() {
                if let Some(help) = line.strip_prefix("# HELP ") {
                    current = help
                        .split_whitespace()
                        .next()
                        .map(|name| families.entry(name.to_owned()).or_default());
                }
                let Some(family) = current.as_deref_mut() else {
                    continue;
                };
                let target = if line.starts_with("# HELP ") {
                    &mut family.help
                } else if line.starts_with("# TYPE ") {
                    &mut family.kind
                } else if line == "# EOF" || line.is_empty() {
                    continue;
                } else {
                    family.samples.push_str(line);
                    family.samples.push('\n');
                    continue;
                };
                if target.is_empty() {
                    target.push_str(line);
                    target.push('\n');
                }
            }
        }
        let mut text = String::new();
        for family in families.into_values() {
            text.push_str(&family.help);
            text.push_str(&family.kind);
            text.push_str(&family.samples);
        }
        text.push_str("# EOF\n");
        text
    }

    pub(crate) fn aggregate(
        eligible: impl Fn() -> bool + Send + 'static,
        gov: &Governor,
        groups: Vec<Probes>,
        scope: &crate::scope::Scope,
        mut membership: tokio::sync::watch::Receiver<u64>,
    ) -> Self {
        let output = Self::registry(gov, true, Scope::Node);
        let signal = Arc::new(tokio::sync::Notify::new());
        for group in &groups {
            let _ = group.0.readiness_changed.set(signal.clone());
        }
        let _ = output.0.groups.set(groups.clone());
        let probes = output.clone();
        let stop = scope.cancel.clone();
        scope.tasks.spawn(async move {
            loop {
                probes.0.joined.store(
                    eligible() && groups.iter().all(|group| group.readiness().is_success()),
                    Ordering::Release,
                );
                probes.ready(true);
                tokio::select! {
                    _ = stop.cancelled() => break,
                    _ = signal.notified() => {}
                    changed = membership.changed() => if changed.is_err() { break; },
                }
            }
            probes.ready(false);
        });
        output
    }
}
