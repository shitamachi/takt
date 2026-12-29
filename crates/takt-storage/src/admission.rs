//! Admission selectors are deployment inputs. Allocate a canonical prefix
//! before any log entry can refer to a kind or class by its numeric ID.
use crate::{Result, StorageError};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use takt_core::{
    AdmissionBudget, AdmissionGroup, BudgetConfig, ClassId, KindId, SeedBuilder, ShardState,
    validate_symbol,
};

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct AdmissionRule {
    pub kinds: BTreeSet<String>,
    pub classes: Option<BTreeSet<String>>,
    pub max_unfinished: usize,
    #[serde(default)]
    pub reserved_slots: usize,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(transparent)]
pub struct AdmissionPlan(pub BTreeMap<String, AdmissionRule>);

impl AdmissionPlan {
    fn kinds(&self) -> BTreeSet<&str> {
        self.0
            .values()
            .flat_map(|g| &g.kinds)
            .map(String::as_str)
            .collect()
    }

    fn classes(&self) -> BTreeSet<&str> {
        self.0
            .values()
            .flat_map(|g| g.classes.iter().flatten())
            .map(String::as_str)
            .filter(|name| !name.is_empty())
            .collect()
    }

    /// Resolve declarations independently of input order. ID 0 is always
    /// the default class. Numeric and named group definitions are exclusive.
    pub fn compile(&self, mut budget: BudgetConfig) -> Result<BudgetConfig> {
        if self.0.is_empty() {
            return Ok(budget);
        }
        if self.0.len() > 64 || !budget.groups.is_empty() {
            return Err(StorageError::Invalid);
        }
        let mut reserved: Vec<&AdmissionRule> = Vec::new();
        for rule in self.0.values().filter(|rule| rule.reserved_slots != 0) {
            if reserved.iter().any(|other| {
                !rule.kinds.is_disjoint(&other.kinds)
                    && match (&rule.classes, &other.classes) {
                        (Some(a), Some(b)) => !a.is_disjoint(b),
                        _ => true,
                    }
            }) {
                return Err(StorageError::Invalid);
            }
            reserved.push(rule);
        }
        let kinds = self.kinds();
        let classes = self.classes();
        if kinds.len() > 65535 || classes.len() >= 65535 || self.0.contains_key("all") {
            return Err(StorageError::Invalid);
        }
        for name in self
            .0
            .keys()
            .map(String::as_str)
            .chain(kinds.iter().chain(&classes).copied())
        {
            validate_symbol(name).map_err(|_| StorageError::Invalid)?;
        }
        let kinds: BTreeMap<_, _> = kinds
            .into_iter()
            .zip(0u16..)
            .map(|(k, i)| (k, KindId(i)))
            .collect();
        let classes: BTreeMap<_, _> = std::iter::once("")
            .chain(classes)
            .zip(0u16..)
            .map(|(k, i)| (k, ClassId(i)))
            .collect();
        for rule in self.0.values() {
            budget.groups.push(AdmissionGroup {
                kinds: resolve(&rule.kinds, &kinds)?,
                classes: rule
                    .classes
                    .as_ref()
                    .map(|v| resolve(v, &classes))
                    .transpose()?,
                max_unfinished: rule.max_unfinished,
                reserved_slots: rule.reserved_slots,
            });
        }
        AdmissionBudget::new(budget.clone()).map_err(|_| StorageError::Invalid)?;
        Ok(budget)
    }

    pub(crate) fn seed(&self, builder: &mut SeedBuilder) -> Result<()> {
        for name in self.kinds() {
            builder
                .intern_kind(name.into())
                .map_err(|_| StorageError::Invalid)?;
        }
        for name in self.classes() {
            builder
                .intern_class(name.into())
                .map_err(|_| StorageError::Invalid)?;
        }
        Ok(())
    }

    /// Initialize a pristine replica or check a recovered dictionary before
    /// replaying the numeric suffix. Never fill gaps in a recovered shard.
    pub fn prepare(&self, state: ShardState) -> Result<ShardState> {
        if self.0.is_empty() {
            return Ok(state);
        }
        let kinds = self.kinds();
        let classes = self.classes();
        if state.index() == 0 {
            return ShardState::with_symbols(state.shard(), state.budget().clone(), kinds, classes)
                .map_err(|_| StorageError::Invalid);
        }
        if !state.kind_names().take(kinds.len()).eq(kinds)
            || !state.class_names().skip(1).take(classes.len()).eq(classes)
        {
            return Err(StorageError::Identity);
        }
        Ok(state)
    }

    /// Include the selector names even if the compiled IDs happen to agree.
    pub fn identity(&self, mut bytes: Vec<u8>) -> Result<Vec<u8>> {
        if !self.0.is_empty() {
            let encoded =
                postcard::to_stdvec(&("admission-v1", self)).map_err(|_| StorageError::Invalid)?;
            bytes.extend(Sha256::digest(encoded));
        }
        Ok(bytes)
    }

    pub(crate) fn shard_meta(
        &self,
        node_id: [u8; 16],
        shard: takt_core::ShardId,
        capacity: usize,
    ) -> Result<Vec<u8>> {
        let mut meta = b"TKMT\x01\x00".to_vec();
        meta.extend(node_id);
        meta.extend(shard.0.to_le_bytes());
        if !self.0.is_empty() {
            meta.extend((capacity as u64).to_le_bytes());
            meta = self.identity(meta)?;
        }
        meta.extend(crc32c::crc32c(&meta).to_le_bytes());
        Ok(meta)
    }
}

fn resolve<T: Copy>(names: &BTreeSet<String>, ids: &BTreeMap<&str, T>) -> Result<Vec<T>> {
    names
        .iter()
        .map(|name| ids.get(name.as_str()).copied().ok_or(StorageError::Invalid))
        .collect()
}
