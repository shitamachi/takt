//! Deterministic single-owner scheduling state. Plan against a borrowed shard
//! with [TxOverlay], persist its [CommittedDelta], then call [ShardState::apply_batch].
//! All timestamps, terms and identities come from the caller.
#![forbid(unsafe_code)]
mod cut;
mod deadlines;
mod guards;
mod indexes;
mod model;
mod overflow;
mod state;
mod tx;

pub use cut::*;
pub use guards::*;
pub use indexes::*;
pub use model::*;
pub use state::*;
pub use tx::*;
