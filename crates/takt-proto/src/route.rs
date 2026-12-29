//! The SDK and server use the same typed selectors. Zero is a default
//! selector on data RPCs and never addresses the metadata group.
use crate::v1::*;
pub fn shard(key: &str, id: &str, total: u32) -> u32 {
    let bytes = if key.is_empty() { id } else { key }.as_bytes();
    (xxhash_rust::xxh3::xxh3_64(bytes) % u64::from(total.max(1))) as u32 + 1
}
pub trait Route {
    fn target(&self, total: u32) -> u32;
}
macro_rules! numeric {
    ($($t:ident),*)=>{$(impl Route for $t {
        fn target(&self,_:u32)->u32 {self.shard_id.max(1)}
    })*}
}
numeric!(
    PutPolicyRequest,
    ListPoliciesRequest,
    GetMonitorsRequest,
    ListMonitorsRequest,
    ReclaimJobsRequest,
    ListJobsRequest,
    ListRequestsInput,
    GetQuotaUsageRequest,
    GetAdmissionBudgetsRequest,
    SetDispatchRequest,
    TriggerSnapshotRequest
);
macro_rules! keyed {
    ($($t:ident:$id:ident),*)=>{$(impl Route for $t{
        fn target(&self,total:u32)->u32 {shard(&self.shard_key,&self.$id,total)}
    })*}
}
keyed!(GetJobRequest:id,GetMonitorRequest:id,DeleteMonitorRequest:id,CancelJobRequest:id,AcknowledgeJobRequest:id,GetRequestInput:job_id);
impl Route for GetFailedExclusiveRequest {
    fn target(&self, total: u32) -> u32 {
        if self.shard_key.is_empty() {
            self.shard_id.max(1)
        } else {
            let id = shard(&self.shard_key, "", total);
            if self.shard_id != 0 && self.shard_id != id {
                0
            } else {
                id
            }
        }
    }
}
macro_rules! spec {
    ($($t:ident),*)=>{$(impl Route for $t{
        fn target(&self,total:u32)->u32 {self.spec.as_ref().map_or(1,|s|shard(&s.shard_key,&s.id,total))}
    })*}
}
spec!(UpsertMonitorRequest, SubmitJobRequest);
