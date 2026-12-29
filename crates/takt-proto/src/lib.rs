#![forbid(unsafe_code)]
pub mod v1 {
    tonic::include_proto!("takt.v1");
}
pub mod decode;
pub mod view;
pub const INPUT: usize = 512 * 1024;
pub const OUTPUT: usize = 8 * 1024 * 1024;

// Debug for parent messages delegates to these redacted leaves.
macro_rules! redact {
 ($($t:ident),*)=>{$(impl std::fmt::Debug for v1::$t{
 fn fmt(&self,f:&mut std::fmt::Formatter<'_>)->std::fmt::Result{f.write_str(concat!(stringify!($t),"([redacted])"))}
 })*}
}
redact!(
    RaftEnvelope,
    FencingToken,
    WorkPayload,
    EngineDispatch,
    OutcomeYield,
    OutcomeEmitBatch,
    OutcomeCompletionNext,
    JobView,
    RequestReceiptSpec,
    RequestView,
    AcquireGrant,
    ReportCallRequest,
    OutcomeRetryable,
    OutcomePermanentFailure,
    JobSummary
);
pub mod route;
