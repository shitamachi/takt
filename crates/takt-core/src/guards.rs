use crate::*;
use rustc_hash::FxHashMap as Map;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct QuotaWindow {
    pub window: u64,
    pub total: u64,
    pub lanes: BTreeMap<String, u64>,
}
#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct QuotaDebit {
    pub window: u64,
    pub total: u64,
    pub lane: String,
    pub used: u64,
}
impl QuotaDebit {
    pub fn plan(c: &QuotaCharge, previous: u64, total: u64, lane: u64) -> Result<Self, CoreError> {
        symbol(&c.pool)?;
        symbol(&c.lane)?;
        valid(c.units > 0 && c.window > 0 && c.pool_limit > 0 && c.lane_limit <= c.pool_limit)?;
        if c.window < previous {
            return Err(CoreError::QuotaExhausted);
        }
        let charge = |n: u64, limit| {
            let before = if c.window > previous { 0 } else { n };
            before
                .checked_add(c.units)
                .filter(|v| *v <= limit)
                .ok_or(CoreError::QuotaExhausted)
        };
        Ok(Self {
            window: c.window,
            total: charge(total, c.pool_limit)?,
            lane: c.lane.clone(),
            used: charge(lane, c.lane_limit)?,
        })
    }
    pub fn apply(&self, w: &mut QuotaWindow) {
        if self.window != w.window {
            w.lanes.clear();
            w.window = self.window;
        }
        w.total = self.total;
        w.lanes.insert(self.lane.clone(), self.used);
    }
}
impl QuotaWindow {
    pub fn charge(&mut self, c: &QuotaCharge) -> Result<(), CoreError> {
        let lane = self.lanes.get(&c.lane).copied().unwrap_or_default();
        QuotaDebit::plan(c, self.window, self.total, lane)?.apply(self);
        Ok(())
    }
}
pub type QuotaLedger = Map<String, QuotaWindow>;
pub type ExclusiveGuard = Map<String, JobId>;
pub type PolicyTable = Map<PolicyId, std::sync::Arc<SchedulePolicy>>;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AdmissionGroup {
    pub kinds: Vec<KindId>,
    pub classes: Option<Vec<ClassId>>,
    pub max_unfinished: usize,
    pub reserved_slots: usize,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BudgetConfig {
    pub capacity: usize,
    pub groups: Vec<AdmissionGroup>,
}
impl Default for BudgetConfig {
    fn default() -> Self {
        Self {
            capacity: usize::MAX,
            groups: Vec::new(),
        }
    }
}

#[derive(Clone)]
pub(crate) struct Usage {
    pub counts: [usize; 64],
    pub total: usize,
}
impl Default for Usage {
    fn default() -> Self {
        Self {
            counts: [0; 64],
            total: 0,
        }
    }
}

pub struct AdmissionBudget {
    pub(crate) config: BudgetConfig,
    kinds: Map<KindId, u64>,
    classes: Map<ClassId, u64>,
    any_class: u64,
    pub(crate) usage: Usage,
}
impl AdmissionBudget {
    pub fn new(config: BudgetConfig) -> Result<Self, CoreError> {
        valid(config.groups.len() <= 64)?;
        let mut kinds = Map::default();
        let mut classes = Map::default();
        let mut any_class = 0;
        let mut reserved = 0usize;
        for (i, g) in config.groups.iter().enumerate() {
            valid(!g.kinds.is_empty() && g.reserved_slots <= g.max_unfinished)?;
            reserved = reserved
                .checked_add(g.reserved_slots)
                .ok_or(CoreError::Invalid)?;
            let bit = 1u64 << i;
            for k in &g.kinds {
                *kinds.entry(*k).or_default() |= bit;
            }
            if let Some(list) = &g.classes {
                valid(!list.is_empty())?;
                for c in list {
                    *classes.entry(*c).or_default() |= bit;
                }
            } else {
                any_class |= bit;
            }
        }
        valid(reserved <= config.capacity)?;
        Ok(Self {
            config,
            kinds,
            classes,
            any_class,
            usage: Usage::default(),
        })
    }
    pub fn mask(&self, k: KindId, c: ClassId) -> u64 {
        self.kinds.get(&k).copied().unwrap_or(0)
            & (self.any_class | self.classes.get(&c).copied().unwrap_or(0))
    }
    pub(crate) fn check(&self, u: &Usage) -> Result<(), CoreError> {
        let mut remaining = self
            .config
            .capacity
            .checked_sub(u.total)
            .ok_or(CoreError::Capacity)?;
        for (g, n) in self.config.groups.iter().zip(u.counts) {
            if n > g.max_unfinished {
                return Err(CoreError::Capacity);
            }
            remaining = remaining
                .checked_sub(g.reserved_slots.saturating_sub(n))
                .ok_or(CoreError::Capacity)?;
        }
        Ok(())
    }
}
impl Usage {
    pub fn adjust(&mut self, mut mask: u64, by: isize) {
        self.total = self.total.saturating_add_signed(by);
        while mask != 0 {
            if let Some(n) = self.counts.get_mut(mask.trailing_zeros() as usize) {
                *n = n.saturating_add_signed(by);
            }
            mask &= mask - 1;
        }
    }
}
impl Job {
    pub fn unfinished(&self) -> bool {
        !matches!(self.state, JobState::Terminal { .. })
    }
    pub fn held_failure(&self) -> bool {
        matches!(
            self.state,
            JobState::Terminal {
                hold: RetentionHold::UntilFailureAck,
                outcome: TerminalOutcome::Failed { .. }
            }
        )
    }
    pub fn owns_key(&self) -> bool {
        self.unfinished() || self.held_failure()
    }
    pub fn phase(&self) -> JobPhase {
        match &self.state {
            JobState::Scheduled { .. } => JobPhase::Scheduled,
            JobState::Running { .. } => JobPhase::Running,
            JobState::Cancelling { .. } => JobPhase::Cancelling,
            JobState::Terminal { outcome, .. } => match outcome {
                TerminalOutcome::Succeeded => JobPhase::Succeeded,
                TerminalOutcome::Skipped => JobPhase::Skipped,
                TerminalOutcome::Failed { .. } => JobPhase::Failed,
                TerminalOutcome::Cancelled => JobPhase::Cancelled,
            },
        }
    }
}
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub enum JobPhase {
    Scheduled,
    Running,
    Cancelling,
    Succeeded,
    Skipped,
    Failed,
    Cancelled,
}
