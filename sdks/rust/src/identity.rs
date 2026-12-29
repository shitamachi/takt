//! Typed selectors keep the original routing key with the entity it addresses.
use crate::{Error, JobSpec, MonitorSpec, Result, SchedulePolicy, wire};
use std::num::NonZeroU32;

/// A protocol data shard in 1..=128. Group zero is reserved for metadata.
/// A deployment can have fewer shards than the protocol maximum.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub struct DataShardId(NonZeroU32);

impl TryFrom<u32> for DataShardId {
    type Error = Error;

    fn try_from(value: u32) -> Result<Self> {
        NonZeroU32::new(value)
            .filter(|id| id.get() <= 128)
            .map(Self)
            .ok_or(Error::Invalid)
    }
}

impl DataShardId {
    /// Numeric shard selector for a wire request.
    pub const fn get(self) -> u32 {
        self.0.get()
    }

    /// Build a policy mutation for this data shard.
    pub fn policy_request(self, policy: SchedulePolicy) -> wire::PutPolicyRequest {
        wire::PutPolicyRequest {
            shard_id: self.get(),
            policy: Some(policy),
        }
    }
}

/// Job identity with the original routing key. An empty key selects ID hashing.
/// Capture it before moving the specification into a submission.
#[derive(Clone, PartialEq, Eq, Hash)]
pub struct JobRef {
    id: String,
    shard_key: String,
}

impl From<&JobSpec> for JobRef {
    fn from(spec: &JobSpec) -> Self {
        Self::new(&spec.id, &spec.shard_key)
    }
}

impl JobRef {
    /// Reconstruct a reference from persisted identifiers.
    pub fn new(id: impl Into<String>, shard_key: impl Into<String>) -> Self {
        Self {
            id: id.into(),
            shard_key: shard_key.into(),
        }
    }

    /// Create a strongly consistent read request.
    pub fn read(self) -> wire::GetJobRequest {
        wire::GetJobRequest {
            id: self.id,
            shard_key: self.shard_key,
            consistency: wire::Consistency::Linearizable as i32,
        }
    }

    /// Create a cancellation addressed to the original shard.
    pub fn cancel(self) -> wire::CancelJobRequest {
        wire::CancelJobRequest {
            id: self.id,
            shard_key: self.shard_key,
        }
    }

    /// Create an acknowledgement of either a failure or a terminal receipt.
    pub fn acknowledge(self) -> wire::AcknowledgeJobRequest {
        wire::AcknowledgeJobRequest {
            id: self.id,
            shard_key: self.shard_key,
        }
    }
}

/// Monitor identity with the original routing key. An empty key selects ID hashing.
#[derive(Clone, PartialEq, Eq, Hash)]
pub struct MonitorRef {
    id: String,
    shard_key: String,
}

impl From<&MonitorSpec> for MonitorRef {
    fn from(spec: &MonitorSpec) -> Self {
        Self::new(&spec.id, &spec.shard_key)
    }
}

impl MonitorRef {
    /// Reconstruct a reference from persisted identifiers.
    pub fn new(id: impl Into<String>, shard_key: impl Into<String>) -> Self {
        Self {
            id: id.into(),
            shard_key: shard_key.into(),
        }
    }

    /// Create a strongly consistent read request.
    pub fn read(self) -> wire::GetMonitorRequest {
        wire::GetMonitorRequest {
            id: self.id,
            shard_key: self.shard_key,
            consistency: wire::Consistency::Linearizable as i32,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use takt_proto::route::Route;

    #[test]
    fn data_shard_excludes_metadata_and_out_of_range_values() {
        for id in [0, 129, u32::MAX] {
            assert!(matches!(DataShardId::try_from(id), Err(Error::Invalid)));
        }
        for id in [1, 128] {
            assert_eq!(
                DataShardId::try_from(id).map(DataShardId::get).ok(),
                Some(id)
            );
        }
    }

    fn check_routes(
        id: String,
        shard_key: String,
        totals: impl IntoIterator<Item = u32>,
        golden: Option<u32>,
    ) {
        let job_spec = JobSpec {
            id: id.clone(),
            shard_key: shard_key.clone(),
            ..Default::default()
        };
        let monitor_spec = MonitorSpec {
            id,
            shard_key,
            ..Default::default()
        };
        let job = JobRef::from(&job_spec);
        let monitor = MonitorRef::from(&monitor_spec);
        let submit = wire::SubmitJobRequest {
            spec: Some(job_spec),
        };
        let upsert = wire::UpsertMonitorRequest {
            spec: Some(monitor_spec),
            ..Default::default()
        };
        let (read, cancel, ack) = (job.clone().read(), job.clone().cancel(), job.acknowledge());
        let monitor_read = monitor.read();
        for shards in totals {
            let expected = submit.target(shards);
            if let Some(fixed) = golden {
                assert_eq!(expected, fixed);
            }
            assert_eq!(read.target(shards), expected);
            assert_eq!(cancel.target(shards), expected);
            assert_eq!(ack.target(shards), expected);
            assert_eq!(upsert.target(shards), expected);
            assert_eq!(monitor_read.target(shards), expected);
        }
    }

    #[test]
    #[allow(clippy::unwrap_used)]
    fn shared_sdk_routing_vectors() {
        for row in include_str!("../tests/data/routing.tsv").lines() {
            let mut columns = row.split('\t');
            let id = columns.next().unwrap();
            let key = columns.next().unwrap();
            let total = columns.next().unwrap().parse().unwrap();
            let expected = columns.next().unwrap().parse().unwrap();
            assert_eq!(columns.next(), None);
            check_routes(id.into(), key.into(), [total], Some(expected));
        }
    }

    proptest::proptest! {
        #[test]
        fn every_operation_keeps_the_submission_route(
            id in proptest::array::uniform16(proptest::num::u8::ANY),
            shard_key in ".{0,32}"
        ) {
            let id = uuid::Builder::from_random_bytes(id).into_uuid().to_string();
            check_routes(id.clone(), String::new(), 1..=128, None);
            check_routes(id, shard_key, 1..=128, None);
        }
    }
}
