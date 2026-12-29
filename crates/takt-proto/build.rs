fn main() -> Result<(), Box<dyn std::error::Error>> {
    let path = "proto/takt/v1/takt.proto";
    println!("cargo:rerun-if-changed={path}");
    let descriptors = protox::compile([path], ["proto"])?;
    tonic_prost_build::configure()
        // Server *bindings* are part of the 0.1 public API. Generating them
        // does not require enabling Tonic's HTTP router or server transport.
        .build_server(true)
        .skip_debug([
            ".takt.v1.RaftEnvelope",
            ".takt.v1.FencingToken",
            ".takt.v1.WorkPayload",
            ".takt.v1.EngineDispatch",
            ".takt.v1.OutcomeYield",
            ".takt.v1.OutcomeEmitBatch",
            ".takt.v1.OutcomeCompletionNext",
            ".takt.v1.JobView",
            ".takt.v1.RequestReceiptSpec",
            ".takt.v1.RequestView",
            ".takt.v1.AcquireGrant",
            ".takt.v1.ReportCallRequest",
            ".takt.v1.OutcomeRetryable",
            ".takt.v1.OutcomePermanentFailure",
            ".takt.v1.JobSummary",
        ])
        .compile_fds(descriptors)?;
    Ok(())
}
