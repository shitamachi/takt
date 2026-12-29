use super::*;
use axum::extract::Query;
use sha2::{Digest, Sha256};
use takt_core::{self as c, ShardState};

fn label(i: usize) -> String {
    match i {
        0 => "Active",
        1 => "Cooling",
        2 => "Backoff",
        3 => "Parked",
        16 => "Paused",
        17 => "Deleted",
        _ => return format!("Custom{i}"),
    }
    .into()
}
fn summary(s: &ShardState, names: &[String]) -> Value {
    let m = s.metrics().load();
    let counts: BTreeMap<_, _> = s
        .monitor_distribution()
        .map(|(kind, b)| {
            let values: BTreeMap<_, _> = b
                .into_iter()
                .enumerate()
                .filter(|(_, n)| *n != 0)
                .map(|(i, n)| (label(i), n))
                .collect();
            (kind, values)
        })
        .collect();
    let mut due = 0;
    let mut overdue = 0;
    let kinds: Vec<_> = s
        .monitor_totals()
        .map(|(kind, _, n, oldest)| {
            let age = oldest.map_or(0, |v| s.now().0.saturating_sub(v.0));
            overdue = overdue.max(age);
            due += n;
            json!({"kind":kind,"counts":counts.get(kind),"due":n,"overdue_ms":age})
        })
        .collect();
    let jobs: BTreeMap<_, _> = m
        .jobs_by_phase
        .iter()
        .map(|(p, n)| (format!("{p:?}"), n))
        .collect();
    let budgets: Vec<_> = s
        .budget()
        .groups
        .iter()
        .zip(m.budget_occupancy)
        .zip(names)
        .map(|((g, n),name)| json!({"name":name,"used":n,"limit":g.max_unfinished,"reserved":g.reserved_slots}))
        .collect();
    let quotas: Vec<_> = s
        .quota_windows()
        .take(64)
        .map(
            |(name, w)| json!({"pool":name,"window":w.window,"used":w.total,"lanes":w.lanes.len()}),
        )
        .collect();
    json!({"index":s.index(),"monitors":s.monitors().len(),"kinds":kinds,"due":due,"oldest_overdue_ms":overdue,
        "jobs":jobs,"held":{"failure":m.held_failures,"terminal":m.held_terminals},
        "budget":{"capacity":s.budget().capacity,"unfinished":m.unfinished,"groups":budgets},"quota_count":s.quota_count(),"quotas":quotas})
}
pub(super) async fn stats(State(a): State<Admin>, Path(id): Path<u32>) -> Reply {
    Ok(Json(
        a.group(id)?
            .call(|actor| Ok(summary(&actor.port.state, &actor.budget_names)))
            .await?,
    ))
}
#[derive(Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
pub(super) struct Filter {
    kind: String,
    condition: String,
    phase: String,
    hold: String,
    after: Option<String>,
    limit: Option<usize>,
}
#[derive(Clone, Copy, Debug)]
pub(super) enum List {
    Monitors,
    Jobs,
    Requests,
}
struct Cursor {
    start: usize,
    limit: usize,
    scope: String,
}
impl Cursor {
    fn new(node: u64, id: u32, list: List, q: &Filter) -> Result<Self, Failure> {
        let limit = q.limit.unwrap_or(50);
        if !(1..=200).contains(&limit)
            || q.kind.len() > 256
            || q.condition.len() > 32
            || q.phase.len() > 32
            || !matches!(q.hold.as_str(), "" | "failure" | "terminal")
        {
            return Err(Failure::Invalid);
        }
        let scope = format!(
            "{:x}",
            Sha256::digest(format!(
                "{node}/{id}/{list:?}/{:?}",
                (&q.kind, &q.condition, &q.phase, &q.hold)
            ))
        );
        let start = match &q.after {
            None => 0,
            Some(c) => c
                .strip_prefix(&scope)
                .and_then(|v| v.strip_prefix('.'))
                .and_then(|v| v.parse().ok())
                .filter(|v| *v > 0)
                .ok_or(Failure::Invalid)?,
        };
        Ok(Self {
            start,
            limit,
            scope,
        })
    }
    fn page<T>(
        &self,
        entries: impl ExactSizeIterator<Item = T>,
        row: impl Fn(T) -> Option<Value>,
    ) -> Value {
        let remaining = entries.len();
        let mut items = Vec::new();
        let mut scanned = 0;
        for v in entries.take(2048) {
            scanned += 1;
            if let Some(v) = row(v) {
                items.push(v);
            }
            if items.len() == self.limit {
                break;
            }
        }
        let after =
            (scanned < remaining).then(|| format!("{}.{}", self.scope, self.start + scanned));
        json!({"items":items,"after":after})
    }
}
fn receipt(id: c::JobId, r: &c::RequestReceipt) -> Value {
    use c::TerminalOutcome::*;
    let phase = r
        .terminal_summary
        .as_ref()
        .map_or("Pending", |v| match v.outcome {
            Succeeded => "Succeeded",
            Failed { .. } => "Failed",
            Cancelled => "Cancelled",
            Skipped => "Skipped",
        });
    json!({
        "id": id.0.to_string(),
        "submitted_ms": r.submitted_at.0,
        "accepted_index": r.accepted_at_index,
        "phase": phase
    })
}
fn matches(filter: &str, value: &str) -> bool {
    filter.is_empty() || filter.eq_ignore_ascii_case(value)
}
fn page(s: &ShardState, l: List, q: Filter, cursor: Cursor) -> Value {
    match l {
        List::Monitors => cursor.page(s.monitor_slots(cursor.start), |m| {
            let kind = s.kind_name(m.kind)?;
            if !matches(&q.kind, kind) {
                return None;
            }
            let condition = label(match m.status {
                c::MonitorStatus::Paused => 16,
                c::MonitorStatus::Deleted => 17,
                _ => m.condition as usize,
            });
            if !matches(&q.condition, &condition) {
                return None;
            }
            let cadence = match m.cadence {
                c::Cadence::PolicyDriven { .. } => "PolicyDriven",
                c::Cadence::CompletionDriven { .. } => "CompletionDriven",
                _ => "FixedInterval",
            };
            Some(json!({
                "id": m.id.0.to_string(),
                "revision": m.revision.0,
                "kind": kind,
                "condition": condition,
                "cadence": cadence,
                "next_due_ms": m.next_due.map(|t|t.0),
                "failures": m.failures,
                "active": m.leases()
            }))
        }),
        List::Jobs => cursor.page(s.job_slots(cursor.start), |j| {
            let j = j?;
            let kind = s.kind_name(j.work.kind)?;
            let phase = format!("{:?}", j.phase());
            let hold = if j.held_failure() {
                "failure"
            } else if matches!(
                j.state,
                c::JobState::Terminal {
                    hold: c::RetentionHold::UntilTerminalAck,
                    ..
                }
            ) {
                "terminal"
            } else {
                ""
            };
            if !matches(&q.kind, kind) || !matches(&q.phase, &phase) || !matches(&q.hold, hold) {
                return None;
            }
            Some(json!({
                "id": j.id.0.to_string(),
                "kind": kind,
                "phase": phase,
                "hold": hold,
                "failures": j.failures,
                "accepted_index": j.accepted_at_index,
                "unfinished": j.unfinished()
            }))
        }),
        List::Requests => cursor.page(s.receipt_slots(cursor.start), |r| {
            let (id, r) = r?;
            Some(receipt(id, r))
        }),
    }
}
pub(super) async fn list(
    State(a): State<Admin>,
    Path(id): Path<u32>,
    axum::Extension(l): axum::Extension<List>,
    q: Result<Query<Filter>, axum::extract::rejection::QueryRejection>,
) -> Reply {
    let Query(q) = q.map_err(|_| Failure::Invalid)?;
    let cursor = Cursor::new(a.node(), id, l, &q)?;
    Ok(Json(
        a.group(id)?
            .call(move |actor| Ok(page(&actor.port.state, l, q, cursor)))
            .await?,
    ))
}
pub(super) async fn request(State(a): State<Admin>, Path((id, key)): Path<(u32, String)>) -> Reply {
    let key = c::JobId(takt_proto::decode::uuid(&key).map_err(|_| Failure::Invalid)?);
    Ok(Json(
        a.group(id)?
            .call(move |actor| {
                let r = actor.port.state.receipt(key).ok_or(c::CoreError::Missing)?;
                Ok(receipt(key, r))
            })
            .await?,
    ))
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;
    #[test]
    fn selective_pages_bound_scans_and_bind_scope() {
        let mut q = Filter::default();
        let cursor = Cursor::new(1, 2, List::Monitors, &q).unwrap();
        let p = cursor.page(0..10000, |_| None);
        q.after = Some(p.get("after").unwrap().as_str().unwrap().to_owned());
        assert_eq!(Cursor::new(1, 2, List::Monitors, &q).unwrap().start, 2048);
        assert!(Cursor::new(2, 2, List::Monitors, &q).is_err());
        assert!(Cursor::new(1, 1, List::Monitors, &q).is_err());
        assert!(Cursor::new(1, 2, List::Jobs, &q).is_err());
        q.kind = "other".into();
        assert!(Cursor::new(1, 2, List::Monitors, &q).is_err());
    }
}
