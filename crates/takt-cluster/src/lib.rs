//! The local shard is owned by one Tokio task. No async executor worker waits
//! for disk and no state lock is shared with RPC, metrics or readiness readers.
#![forbid(unsafe_code)]
mod admin;
mod control;
pub mod ha;
mod hub;
mod metrics;
mod rpc;
mod runtime;
mod scope;
pub use hub::WorkerSessionHub;
pub use metrics::Probes;
use prost::Message;
pub use rpc::Auth;
pub use runtime::{Config, ConsensusPort, Engine, LocalConsensus};
use takt_core::CoreError;
use takt_governor::Error as GovError;
use takt_proto::v1::*;
use takt_storage::StorageError;
use tonic::{Code, Status};
#[derive(Debug, Clone, Copy, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    #[error("cross-shard mutation rejected")]
    CrossShard,
    #[error(transparent)]
    Core(#[from] CoreError),
    #[error(transparent)]
    Storage(#[from] StorageError),
    #[error(transparent)]
    Governor(#[from] GovError),
    #[error("engine unavailable")]
    Closed,
}

pub type Result<T> = std::result::Result<T, Error>;
fn admission(c: AdmissionCause) -> Status {
    let mut e = Status::resource_exhausted("admission denied");
    e.metadata_mut().insert_bin(
        "takt-admission-bin",
        tonic::metadata::MetadataValue::from_bytes(
            &AdmissionHint { cause: c as i32 }.encode_to_vec(),
        ),
    );
    e
}

impl From<Error> for Status {
    fn from(e: Error) -> Status {
        let code = match e {
            Error::CrossShard => return cross_shard(),
            Error::Core(CoreError::Missing) => Code::NotFound,
            Error::Core(CoreError::Conflict) => Code::AlreadyExists,
            Error::Core(CoreError::RevisionConflict | CoreError::NotReady) => Code::Aborted,
            Error::Core(CoreError::AdmissionOccupied | CoreError::StaleLease)
            | Error::Governor(GovError::Fenced) => Code::FailedPrecondition,
            Error::Core(CoreError::QuotaExhausted) => return admission(AdmissionCause::Quota),
            Error::Core(CoreError::Capacity) => return admission(AdmissionCause::Capacity),
            Error::Storage(StorageError::StoragePressure) => {
                return admission(AdmissionCause::Storage);
            }
            Error::Governor(GovError::Deferred(c, retry_after_ms)) => {
                use takt_governor::Cause;
                let cause = match c {
                    Cause::Rate => ResourceWaitCause::Rate,
                    Cause::Capacity => ResourceWaitCause::Capacity,
                    Cause::Circuit => ResourceWaitCause::Circuit,
                };
                let mut status = Status::resource_exhausted("resource deferred");
                status.metadata_mut().insert_bin(
                    "takt-wait-hint-bin",
                    tonic::metadata::MetadataValue::from_bytes(
                        &ResourceWaitHint {
                            cause: cause as i32,
                            retry_after_ms,
                        }
                        .encode_to_vec(),
                    ),
                );
                return status;
            }
            Error::Storage(StorageError::TooLarge | StorageError::Invalid)
            | Error::Core(_)
            | Error::Governor(_) => Code::InvalidArgument,
            Error::Closed | Error::Storage(_) => Code::Unavailable,
        };
        Status::new(code, e.to_string())
    }
}

pub(crate) fn selector(shard: u32) -> Result<()> {
    if shard > 1 {
        Err(CoreError::Invalid.into())
    } else {
        Ok(())
    }
}

fn cross_shard() -> Status {
    Status::invalid_argument("cross-shard mutation rejected")
}
